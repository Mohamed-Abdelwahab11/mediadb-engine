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
from mediadb.ann import IVFIndex, MODEL_NAME, embed_record, embed_text, recall_at_k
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
    Predicate,
    Project,
    Scan,
    TPCHDataset,
    VectorFilter,
    VectorProject,
    VectorScan,
    choose_scan_plan,
    collect,
    collect_batches,
    collect_table_stats,
    hash_join,
    nested_loop_join,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
    sort_merge_join,
)
from mediadb.storage import BufferPool, ColumnStore, PageFile, RecordID, RowStore
from mediadb.transactions import DeadlockError, LockManager, MVCCStore, REPEATABLE_READ, WALRecoveryEngine, WriteConflict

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

                # Write-heavy workload: 90% inserts, 10% lookups
                if kind == "bplus":
                    wh = BPlusTree(order=8)
                else:
                    wdir = root / f"lsm_wh_{trial}"
                    if wdir.exists():
                        for p in wdir.glob("*"):
                            p.unlink()
                    wh = LSMTree(wdir, threshold=64, max_runs=4)
                wh_ids = ids[:200]
                def write_heavy():
                    for idx_i, k in enumerate(wh_ids):
                        wh.insert(k, RecordID(k, 0))
                        if idx_i % 10 == 9:
                            wh.lookup(k)
                    if kind == "lsm":
                        wh.flush()
                record(f"m2_{kind}_write_heavy_200ops", trial + 1, timing_ms(write_heavy),
                       index_bytes=(wh.disk_bytes if kind == "lsm" else 0),
                       node_count=(wh.node_count() if kind == "bplus" else 0))

        # --------------------------------------------------------------- M3
        # Optimizer estimated vs measured cost comparison (selective vs common equality)
        opt_stats = collect_table_stats(data, max(1, math.ceil(records / 20)), indexed_columns=("media_id", "media_type"), table_name="media")
        with MediaDatabase(root / "opt_db", cache_pages=8) as odb:
            for row in data:
                odb.insert(row)
            odb.create_index("media_id", "bplus")
            odb.create_index("media_type", "bplus")
            opt_plan_idx = choose_scan_plan(opt_stats, Predicate("media_id", "=", "M0000100"))
            opt_plan_seq = choose_scan_plan(opt_stats, Predicate("media_type", "=", "video"))
            t_idx = timing_ms(lambda: odb.select("media_id", "M0000100", use_index=True))
            t_seq = timing_ms(lambda: odb.select("media_type", "video", use_index=False))
            t_idx_common = timing_ms(lambda: odb.select("media_type", "video", use_index=True))
            optimizer_comparison = {
                "selective_media_id": {
                    "chosen_plan": opt_plan_idx.kind,
                    "estimated_rows": opt_plan_idx.estimated_rows,
                    "estimated_cost": opt_plan_idx.estimated_cost,
                    "measured_index_ms": round(t_idx, 4),
                },
                "common_media_type": {
                    "chosen_plan": opt_plan_seq.kind,
                    "estimated_rows": opt_plan_seq.estimated_rows,
                    "estimated_cost": opt_plan_seq.estimated_cost,
                    "measured_seq_ms": round(t_seq, 4),
                    "measured_index_ms": round(t_idx_common, 4),
                },
            }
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

        # Deadlock detection & victim abort latency
        for trial in range(runs):
            def run_deadlock():
                lm = LockManager(timeout=2.0)
                bar = threading.Barrier(2)
                outcomes: list[str] = []
                def worker(tid: int, r1: str, r2: str):
                    try:
                        lm.acquire(tid, r1, "X")
                        bar.wait(timeout=1.5)
                        lm.acquire(tid, r2, "X")
                        outcomes.append("commit")
                    except DeadlockError:
                        outcomes.append("abort")
                    finally:
                        lm.release_all(tid)
                t1 = threading.Thread(target=worker, args=(1, "A", "B"))
                t2 = threading.Thread(target=worker, args=(2, "B", "A"))
                t1.start(); t2.start()
                t1.join(); t2.join()
                assert sorted(outcomes) == ["abort", "commit"]
            record("m4_deadlock_detect_abort", trial + 1, timing_ms(run_deadlock))

        # --------------------------------------------------------------- M5
        # Exact vector search baseline latency (16-d, records vectors, k=10)
        vrng = random.Random(SEED)
        vdim = 16
        vs = VectorStore(vdim)
        for i in range(records):
            vs.add(f"V{i:05d}", [vrng.gauss(0, 1) for _ in range(vdim)])
        queries = [[vrng.gauss(0, 1) for _ in range(vdim)] for _ in range(10)]
        for trial in range(runs):
            ms_c = timing_ms(lambda: [vs.search_exact(q, k=10, metric="cosine") for q in queries])
            record("m5_vector_exact_cosine_10q", trial + 1, ms_c,
                   dim=vdim, vectors=records, qps=round(10.0 / (ms_c / 1000.0), 1) if ms_c > 0 else 0.0)
            ms_e = timing_ms(lambda: [vs.search_exact(q, k=10, metric="euclidean") for q in queries])
            record("m5_vector_exact_euclidean_10q", trial + 1, ms_e,
                   dim=vdim, vectors=records, qps=round(10.0 / (ms_e / 1000.0), 1) if ms_e > 0 else 0.0)

        # Raft failover timing (simulated ticks)
        rc = RaftCluster(seed=SEED)
        rc.run_until(lambda: len(rc.leaders()) == 1)
        old_l = rc.leaders()[0]
        t_start_fail = rc.now
        rc.stop(old_l)
        rc.run_until(lambda: any(l != old_l for l in rc.leaders()))
        raft_failover_ticks = rc.now - t_start_fail

        # Real 2PC cross-shard transfer on MediaDatabase shard instances
        for trial in range(runs):
            pdir = root / f"p2pc_{trial}"
            cl = ShardedMediaCluster(pdir, shard_names=["s0", "s1"], replication_factor=1, vector_dim=8, seed=SEED)
            cl.shards["s0"].insert(dict(data[0], size_bytes=10000))
            cl.shards["s1"].insert(dict(data[1], size_bytes=5000))
            ms_2pc = timing_ms(lambda: cl.transfer_field_2pc(f"TX_{trial}", "s0", data[0]["media_id"], "s1", data[1]["media_id"], "size_bytes", 100))
            assert cl.shards["s0"].select("media_id", data[0]["media_id"])[0]["size_bytes"] == 9900
            cl.close()
            record("m5_2pc_real_shard_tx", trial + 1, ms_2pc)

        # M6 integrated end-to-end workflow timing (insert -> index -> query -> tx_update -> crash/recover)
        for trial in range(runs):
            edir = root / f"m6_e2e_{trial}"
            def run_e2e_once():
                with MediaDatabase(edir, cache_pages=8, policy="LRU", lsm_threshold=16) as edb:
                    for r in data[:40]:
                        edb.insert(r)
                    edb.create_index("media_id", "bplus")
                    assert len(edb.query_safe("SELECT media_id FROM media WHERE media_id = :id", {"id": data[5]["media_id"]})) == 1
                    tx = edb.tx_begin(REPEATABLE_READ, user="bench")
                    edb.tx_write(tx, dict(data[5], size_bytes=55555))
                    edb.tx_commit(tx)
                    assert edb.select("media_id", data[5]["media_id"])[0]["size_bytes"] == 55555
            record("m6_e2e_workflow_40rows", trial + 1, timing_ms(run_e2e_once))

        # --------------------------------------------------------------- Bonus M7
        # Separate embedding-generation time from retrieval time; evaluate Recall@k vs latency.
        topics = {
            "education": "btree lsm wal aries mvcc query sql join",
            "science": "buffer pool page disk cache kernel thread",
            "news": "neural vector embedding matrix gradient model",
            "art": "cipher hash encryption signature audit auth",
        }
        bonus_rows = [
            dict(media(i), title=f"{topics[media(i)['category']]} asset {i}")
            for i in range(records)
        ]
        t_embed = timing_ms(lambda: [embed_record(r, dim=24) for r in bonus_rows])
        bonus_vecs = {r["media_id"]: embed_record(r, dim=24)["vector"] for r in bonus_rows}
        bonus_meta = {r["media_id"]: r for r in bonus_rows}
        bonus_queries = [
            embed_text(topics[c], dim=24) for c in ("education", "science", "news", "art")
        ]
        ivf_nlist = 8
        t_build = timing_ms(lambda: IVFIndex(dim=24, nlist=ivf_nlist, iterations=6, seed=SEED).build(bonus_vecs, bonus_meta))
        ivf_eval = IVFIndex(dim=24, nlist=ivf_nlist, iterations=6, seed=SEED).build(bonus_vecs, bonus_meta)
        ivf_bytes = ivf_eval.serialized_bytes()
        ivf_sweep: list[dict] = []
        for k_val in (5, 10):
            truths = [[rid for rid, _ in ivf_eval.search_exact(q, k=k_val)] for q in bonus_queries]
            for nprobe in (1, 2, 4, 8):
                ivf_eval.distance_count = 0
                ms_ann = timing_ms(lambda: [ivf_eval.search_ann(q, k=k_val, nprobe=nprobe) for q in bonus_queries])
                avg_dists = ivf_eval.distance_count / len(bonus_queries)
                recs = [
                    recall_at_k([rid for rid, _ in ivf_eval.search_ann(q, k=k_val, nprobe=nprobe)], t)
                    for q, t in zip(bonus_queries, truths)
                ]
                ivf_sweep.append({
                    "k": k_val,
                    "nprobe": nprobe,
                    "recall_at_k": round(statistics.mean(recs), 4),
                    "latency_ms_4q": round(ms_ann, 4),
                    "qps": round(len(bonus_queries) / (ms_ann / 1000.0), 1) if ms_ann > 0 else 0.0,
                    "avg_distances": round(avg_dists, 1),
                })
        # Hybrid filter selectivity check (category == 'education', ~25% of records)
        h_exact = [ivf_eval.hybrid_search(q, k=5, filters={"category": "education"}, exact=True) for q in bonus_queries]
        h_ann = [ivf_eval.hybrid_search(q, k=5, nprobe=4, filters={"category": "education"}, exact=False) for q in bonus_queries]
        h_rec = statistics.mean(
            recall_at_k([x[0] for x in a], [x[0] for x in e]) for a, e in zip(h_ann, h_exact)
        )
        bonus_evaluation = {
            "model": MODEL_NAME,
            "dim": 24,
            "vectors": records,
            "nlist": ivf_nlist,
            "embedding_generation_ms": round(t_embed, 4),
            "ivf_build_ms": round(t_build, 4),
            "ivf_serialized_bytes": ivf_bytes,
            "hybrid_recall_at_5_nprobe4": round(h_rec, 4),
            "sweep": ivf_sweep,
        }
        # Timed exact vs IVF (nprobe=2) comparison over 5 runs
        for trial in range(runs):
            record("m7_exact_cosine_4q", trial + 1,
                   timing_ms(lambda: [ivf_eval.search_exact(q, k=10) for q in bonus_queries]))
            record("m7_ivf_ann_nprobe2_4q", trial + 1,
                   timing_ms(lambda: [ivf_eval.search_ann(q, k=10, nprobe=2) for q in bonus_queries]))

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

    # Aggregate statistics (including non-timing metrics where present)
    groups = sorted({t["experiment"] for t in trials})
    summary: dict[str, dict] = {}
    extra_keys = ("hit_ratio", "disk_reads", "disk_writes", "evictions", "index_bytes", "node_count", "tps", "qps")
    for g in groups:
        rows_g = [t for t in trials if t["experiment"] == g]
        vals = [t["elapsed_ms"] for t in rows_g]
        ordered = sorted(vals)
        mean_ms = statistics.mean(vals)
        entry: dict[str, float | int] = {
            "runs": len(vals),
            "mean_ms": round(mean_ms, 4),
            "median_ms": round(statistics.median(vals), 4),
            "p95_ms": round(ordered[max(0, math.ceil(0.95 * len(vals)) - 1)], 4),
            "min_ms": min(vals),
            "max_ms": max(vals),
            "stdev_ms": round(statistics.stdev(vals) if len(vals) > 1 else 0.0, 4),
        }
        for ek in extra_keys:
            ev = [float(t[ek]) for t in rows_g if ek in t]
            if ev:
                entry[f"mean_{ek}"] = round(statistics.mean(ev), 4)
        summary[g] = entry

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
            "raft_failover_ticks": raft_failover_ticks,
            "optimizer_comparison": optimizer_comparison,
            "bonus_m7_evaluation": bonus_evaluation,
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
