"""Reproducible M1-M6 benchmark suite (Python standard library only).

Examples:
  python3 scripts/benchmark.py --records 600 --runs 5 --out results

Exports:
  - results/raw_trials.csv
  - results/summary.json
  - results/benchmark_chart.svg

All numbers are actual measurements on the machine where this script executes.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import random
import statistics
import sys
import tempfile
import threading
from pathlib import Path
from time import perf_counter_ns

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mediadb.database import MediaDatabase
from mediadb.distributed import (
    ConsistentHashRing,
    HashPartitioner,
    Participant,
    RaftCluster,
    ShardedMediaCluster,
    TwoPhaseCommitCoordinator,
    VectorStore,
    moved_fraction,
)
from mediadb.indexes import BPlusTree, LSMTree
from mediadb.query import (
    Filter,
    Project,
    Scan,
    TPCHDataset,
    VectorFilter,
    VectorProject,
    VectorScan,
    collect,
    collect_batches,
    hash_join,
    nested_loop_join,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
    sort_merge_join,
)
from mediadb.storage import BufferPool, ColumnStore, PageFile, RecordID, RowStore
from mediadb.transactions import MVCCStore, REPEATABLE_READ, WALRecoveryEngine, WriteConflict

SEED = 302


def media(i: int) -> dict:
    return {
        "media_id": f"M{i:07d}",
        "title": f"Synthetic video asset {i}: sample metadata",
        "media_type": ["video", "image", "audio"][i % 3],
        "category": ["education", "science", "news", "art"][i % 4],
        "creator": f"Creator{i % 40:02d}",
        "size_bytes": 1000 + i * 31,
        "duration_seconds": float(i % 3600),
        "created_at": f"2026-11-{(i % 28) + 1:02d}",
    }


def timing_ms(fn) -> float:
    start = perf_counter_ns()
    fn()
    return (perf_counter_ns() - start) / 1e6


def benchmark(records: int, runs: int, out: Path) -> dict:
    if records < 100 or runs < 1:
        raise ValueError("minimum 100 records and 1 measured run")
    out.mkdir(parents=True, exist_ok=True)
    trials: list[dict] = []

    def record(label: str, trial: int, elapsed_ms: float, **extra) -> None:
        trials.append({"experiment": label, "run": trial, "elapsed_ms": round(elapsed_ms, 4), **extra})

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        data = [media(i) for i in range(records)]

        # --------------------------------------------------------------- M1
        rows_path = root / "bench_row.pages"
        cols_path = root / "bench_columns"
        rowstore = RowStore(rows_path, capacity=8)
        columns = ColumnStore(cols_path, list(data[0]), capacity=8)
        for row in data:
            rowstore.insert(row)
            columns.insert(row)
        rowstore.flush()
        columns.flush()

        def scan_row():
            return sum(1 for _, row in rowstore.scan() if row["media_type"] == "video")

        def scan_col():
            return sum(1 for row in columns.scan(["media_type"]) if row["media_type"] == "video")

        assert scan_row() == scan_col()
        for trial in range(runs):
            rowstore.buffer.reset_stats()
            record("m1_row_scan_media_type", trial + 1, timing_ms(scan_row), **rowstore.buffer.stats)
            columns.stores["media_type"].buffer.reset_stats()
            record("m1_column_scan_media_type", trial + 1, timing_ms(scan_col), **columns.stores["media_type"].buffer.stats)
        rowstore.close()
        columns.close()

        pagefile = PageFile(root / "policy.pages")
        for _ in range(50):
            pagefile.allocate()
        rng = random.Random(SEED)
        refs = [rng.choice(list(range(7)) if rng.random() < 0.85 else list(range(7, 50))) for _ in range(500)]
        for policy in ("FIFO", "LRU"):
            for trial in range(runs):
                cache = BufferPool(pagefile, capacity=5, policy=policy)
                record(f"m1_cache_{policy}", trial + 1, timing_ms(lambda: [cache.get(ref) for ref in refs]),
                       **cache.stats, hit_ratio=round(cache.hit_ratio, 5))
        pagefile.close()

        # --------------------------------------------------------------- M2
        with MediaDatabase(root / "db", cache_pages=8) as db:
            for row in data:
                db.insert(row)
            db.create_index("media_id", "bplus")
            rng = random.Random(SEED)
            targets = [f"M{i:07d}" for i in rng.sample(range(records), min(40, records))]
            indexed = lambda: [db.select("media_id", t) for t in targets]
            fullscan = lambda: [db.select("media_id", t, use_index=False) for t in targets]
            assert indexed() == fullscan()
            for trial in range(runs):
                db.rows.buffer.reset_stats()
                record("m2_index_equality_40q", trial + 1, timing_ms(indexed), **db.rows.buffer.stats)
                db.rows.buffer.reset_stats()
                record("m2_scan_equality_40q", trial + 1, timing_ms(fullscan), **db.rows.buffer.stats)

        ids = list(range(records))
        random.Random(SEED).shuffle(ids)
        for kind in ("bplus", "lsm"):
            for trial in range(runs):
                if kind == "bplus":
                    tree = BPlusTree(order=8)
                else:
                    ldir = root / f"lsm_{trial}"
                    if ldir.exists():
                        for p in ldir.glob("*"):
                            p.unlink()
                    tree = LSMTree(ldir, threshold=64, max_runs=4)
                elapsed = timing_ms(lambda: [tree.insert(i, RecordID(i, 0)) for i in ids])
                if kind == "lsm":
                    elapsed += timing_ms(tree.flush)
                record(f"m2_{kind}_build", trial + 1, elapsed,
                       index_bytes=(tree.disk_bytes if kind == "lsm" else 0),
                       node_count=(tree.node_count() if kind == "bplus" else 0))
                ltargets = [ids[i % len(ids)] for i in range(100)]
                assert all(tree.lookup(t) == [RecordID(t, 0)] for t in ltargets)
                record(f"m2_{kind}_lookup_100q", trial + 1, timing_ms(lambda: [tree.lookup(t) for t in ltargets]))

        # --------------------------------------------------------------- M3
        cols = {k: [r[k] for r in data] for k in data[0]}
        row_exec = lambda: collect(Project(Filter(Scan(data), lambda r: r["size_bytes"] >= 10000 and r["media_type"] == "video"), ["media_id", "size_bytes"]))
        vec_exec = lambda: collect_batches(VectorProject(VectorFilter(VectorScan(cols, batch_size=256), lambda b: [s >= 10000 and m == "video" for s, m in zip(b["size_bytes"], b["media_type"])]), ["media_id", "size_bytes"]))
        assert row_exec() == vec_exec()
        for trial in range(runs):
            record("m3_volcano_select", trial + 1, timing_ms(row_exec))
            record("m3_vectorized_select", trial + 1, timing_ms(vec_exec))

        rng = random.Random(SEED)
        left_j = [{"k": rng.randint(0, 80), "lv": i} for i in range(300)]
        right_j = [{"rk": rng.randint(0, 80), "rv": j} for j in range(300)]
        j_nlj = nested_loop_join(left_j, right_j, "k", "rk")
        j_hj = hash_join(left_j, right_j, "k", "rk")
        j_smj = sort_merge_join(left_j, right_j, "k", "rk")
        assert len(j_nlj) == len(j_hj) == len(j_smj)
        for trial in range(runs):
            record("m3_join_nested_loop", trial + 1, timing_ms(lambda: nested_loop_join(left_j, right_j, "k", "rk")), output_rows=len(j_hj))
            record("m3_join_hash", trial + 1, timing_ms(lambda: hash_join(left_j, right_j, "k", "rk")), output_rows=len(j_hj))
            record("m3_join_sort_merge", trial + 1, timing_ms(lambda: sort_merge_join(left_j, right_j, "k", "rk")), output_rows=len(j_hj))

        tpch = TPCHDataset.generate(n_orders=250, items_per_order=3, seed=SEED)
        # warm-up
        run_tpch_q1(tpch)
        run_tpch_q3(tpch)
        run_tpch_q6(tpch)
        for trial in range(runs):
            record("m3_tpch_q1", trial + 1, timing_ms(lambda: run_tpch_q1(tpch)))
            record("m3_tpch_q3_hash", trial + 1, timing_ms(lambda: run_tpch_q3(tpch, join_algo="hash")))
            record("m3_tpch_q6", trial + 1, timing_ms(lambda: run_tpch_q6(tpch)))

        # --------------------------------------------------------------- M4
        for trial in range(runs):
            store = MVCCStore({"a": 1000, "b": 1000})
            def run_conc():
                def worker():
                    for _ in range(25):
                        for _attempt in range(50):
                            tx = store.begin(REPEATABLE_READ)
                            try:
                                va, vb = store.read(tx, "a"), store.read(tx, "b")
                                store.write(tx, "a", va - 1)
                                store.write(tx, "b", vb + 1)
                                store.commit(tx)
                                break
                            except WriteConflict:
                                continue
                ts = [threading.Thread(target=worker) for _ in range(4)]
                for t in ts:
                    t.start()
                for t in ts:
                    t.join()
            ms = timing_ms(run_conc)
            assert store.committed_snapshot()["a"] + store.committed_snapshot()["b"] == 2000
            record("m4_mvcc_4thread_100tx", trial + 1, ms,
                   commits=store.stats["commits"], conflicts=store.stats["conflicts"],
                   tps=round(100.0 / (ms / 1000.0), 1) if ms > 0 else 0.0)

        for trial in range(runs):
            wal = WALRecoveryEngine({f"P{i}": i for i in range(50)})
            for i in range(30):
                tx = wal.begin("bench")
                wal.write(tx, f"P{i}", i + 100)
                if i % 3 != 0:
                    wal.commit(tx)
                else:
                    wal.flush_page(f"P{i}")
            wal.crash()
            rep = wal.recover()
            assert rep.complete
            record("m4_aries_recovery_30tx", trial + 1, rep.recovery_ms,
                   winners=len(rep.winners), losers=len(rep.losers), clrs=len(rep.clrs_written))

        # --------------------------------------------------------------- M5
        # Exact vector search baseline latency (16-d, records vectors, k=10)
        vrng = random.Random(SEED)
        vdim = 16
        vs = VectorStore(vdim)
        for i in range(records):
            vs.add(f"V{i:05d}", [vrng.gauss(0, 1) for _ in range(vdim)])
        queries = [[vrng.gauss(0, 1) for _ in range(vdim)] for _ in range(10)]
        for trial in range(runs):
            record("m5_vector_exact_cosine_10q", trial + 1,
                   timing_ms(lambda: [vs.search_exact(q, k=10, metric="cosine") for q in queries]),
                   dim=vdim, vectors=records)
            record("m5_vector_exact_euclidean_10q", trial + 1,
                   timing_ms(lambda: [vs.search_exact(q, k=10, metric="euclidean") for q in queries]),
                   dim=vdim, vectors=records)

        # Sharded cluster insert latency vs 1 / 3 shards
        for n_shards in (1, 3):
            for trial in range(runs):
                snames = [f"s{i}" for i in range(n_shards)]
                rf = min(2, n_shards)
                cdir = root / f"cluster_{n_shards}_{trial}"
                cluster = ShardedMediaCluster(cdir, shard_names=snames, replication_factor=rf, vector_dim=8, seed=SEED)
                subset = data[:60]
                ms = timing_ms(lambda: [cluster.insert(r) for r in subset])
                cluster.close()
                record(f"m5_cluster_{n_shards}shard_60ins", trial + 1, ms,
                       replication_factor=rf, tps=round(60.0 / (ms / 1000.0), 1) if ms > 0 else 0.0)

        # Consistent hashing vs naive mod-N key movement on +1 node
        keys = list(range(2000))
        ch_moved = moved_fraction(keys, ConsistentHashRing(["s0", "s1", "s2", "s3"]), ConsistentHashRing(["s0", "s1", "s2", "s3", "s4"]))
        mod_moved = moved_fraction(keys, HashPartitioner(["s0", "s1", "s2", "s3"]), HashPartitioner(["s0", "s1", "s2", "s3", "s4"]))

    # Aggregate statistics
    groups = sorted({t["experiment"] for t in trials})
    summary: dict[str, dict] = {}
    for g in groups:
        vals = [t["elapsed_ms"] for t in trials if t["experiment"] == g]
        ordered = sorted(vals)
        mean_ms = statistics.mean(vals)
        summary[g] = {
            "runs": len(vals),
            "mean_ms": round(mean_ms, 4),
            "median_ms": round(statistics.median(vals), 4),
            "p95_ms": round(ordered[max(0, math.ceil(0.95 * len(vals)) - 1)], 4),
            "min_ms": min(vals),
            "max_ms": max(vals),
            "stdev_ms": round(statistics.stdev(vals) if len(vals) > 1 else 0.0, 4),
        }

    info = {
        "machine": {
            "system": platform.system(),
            "release": platform.release(),
            "architecture": platform.machine(),
            "processor": platform.processor(),
            "python": platform.python_version(),
        },
        "configuration": {
            "seed": SEED,
            "records": records,
            "measured_runs": runs,
            "cache_pages": 8,
            "tpch_orders": 250,
            "tpch_lineitems": len(tpch.lineitem),
            "vector_dim": 16,
            "consistent_hash_moved_fraction": round(ch_moved, 4),
            "hash_mod_moved_fraction": round(mod_moved, 4),
        },
        "results": summary,
    }
    (out / "summary.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    keys_csv = sorted({k for t in trials for k in t})
    with (out / "raw_trials.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=keys_csv)
        w.writeheader()
        w.writerows(trials)

    # Clean labeled SVG chart (log-friendly horizontal bars using sqrt or capped linear scale)
    W, left, top, row_h = 1080, 290, 56, 26
    H = top + len(groups) * row_h + 40
    mx = max(s["mean_ms"] for s in summary.values()) or 1.0
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        '<text x="24" y="28" font-family="Arial, sans-serif" font-size="18" font-weight="bold" fill="#0f172a">MediaDB Engine M1-M6 Benchmark (Mean ms, 5 runs)</text>',
        '<text x="24" y="45" font-family="Arial, sans-serif" font-size="11" fill="#475569">Pure Python stdlib | deterministic seed=302 | actual measured timings</text>',
    ]
    colors = {"m1": "#1d4ed8", "m2": "#0f766e", "m3": "#7c3aed", "m4": "#b45309", "m5": "#be123c"}
    for idx, g in enumerate(groups):
        y = top + idx * row_h
        val = summary[g]["mean_ms"]
        bar_w = max(2.0, 620.0 * (val / mx))
        color = colors.get(g[:2], "#245b88")
        parts += [
            f'<text x="24" y="{y + 16}" font-family="monospace" font-size="11" fill="#1e293b">{g}</text>',
            f'<rect x="{left}" y="{y + 3}" width="{bar_w:.1f}" height="18" rx="2" fill="{color}"/>',
            f'<text x="{left + bar_w + 8:.1f}" y="{y + 16}" font-family="Arial, sans-serif" font-size="11" fill="#334155">{val:.3f} ms (p95={summary[g]["p95_ms"]:.3f})</text>',
        ]
    parts.append("</svg>")
    (out / "benchmark_chart.svg").write_text("\n".join(parts), encoding="utf-8")
    return info


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=600)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", type=Path, default=Path("results"))
    args = parser.parse_args()
    info = benchmark(args.records, args.runs, args.out)
    print(f"Wrote benchmark results to {args.out.resolve()}")
    print(json.dumps(info["results"], indent=2))
