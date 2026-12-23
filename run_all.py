"""Single-command runner for MediaDB Engine (CSAI 302 M1-M6).

Usage:
    python run_all.py
    python3 run_all.py

Runs:
  1. All automated unit, concurrency, recovery, distributed, and E2E tests.
  2. Reproducible M1-M6 benchmarks (exports results/summary.json, raw_trials.csv, benchmark_chart.svg).
  3. Integrated M1-M6 live demonstration output (query plans, TPC-H, ARIES, Raft, 2PC, vectors).
"""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from mediadb import (
    ConsistentHashRing,
    MediaAsset,
    MediaDatabase,
    Participant,
    RaftCluster,
    ShardedMediaCluster,
    TPCHDataset,
    TwoPhaseCommitCoordinator,
    WALRecoveryEngine,
    format_plan,
    hash_join,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
)
from mediadb.query import TableStats, choose_join_plan
from mediadb.transactions import LockManager, MVCCStore, REPEATABLE_READ, WriteConflict
from scripts.benchmark import benchmark


def _make_media(i: int) -> dict:
    return {
        "media_id": f"M{i:04d}",
        "title": f"Lecture Video {i}",
        "media_type": "video" if i % 2 == 0 else "audio",
        "category": ["databases", "systems", "ai", "security"][i % 4],
        "creator": f"Prof{i % 5}",
        "size_bytes": 1000 + i * 120,
        "duration_seconds": float(30 + i * 5),
        "created_at": "2026-12-15",
    }


def run_demo() -> None:
    print("\n" + "=" * 72)
    print("MEDIADB ENGINE - INTEGRATED M1-M6 DEMONSTRATION")
    print("=" * 72)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # M1 + M2
        with MediaDatabase(root / "demo_db", cache_pages=8, policy="LRU", lsm_threshold=8) as db:
            for i in range(160):
                db.insert(_make_media(i))
            b_kind = db.create_index("media_id", "auto", read_fraction=0.9)
            l_kind = db.create_index("category", "auto", read_fraction=0.2)
            key = db.objects.put(b"sample-video-poster-bytes")
            assert db.objects.get(key) == b"sample-video-poster-bytes"
            print(f"\n[M1+M2] Stored 160 rows in {db.rows.page_file.page_count} x 4KiB pages; indexes: media_id={b_kind}, category={l_kind}")
            print(f"        ObjectStore SHA-256 key: {key[:16]}... | Row buffer hit ratio: {db.rows.buffer.hit_ratio:.2%}")

            # M3
            orm_rows = db.session("viewer").query(MediaAsset, MediaAsset.col("media_id") == "M0042")
            inj_rows = db.query_safe("SELECT media_id FROM media WHERE media_id = :id", {"id": "' OR 1=1 --"})
            vec_rows = db.query_safe("SELECT media_id, size_bytes FROM media WHERE size_bytes >= :s", {"s": 19000}, vectorized=True)
            print(f"\n[M3] ORM lookup M0042 -> {orm_rows[0]['title']} | Injection test rows -> {len(inj_rows)} | Vectorized matches -> {len(vec_rows)}")
            print("[M3] Cost-based scan plan:")
            for line in db.explain_select("media_id", "=", "M0042").splitlines():
                print("     " + line)
            jplan = choose_join_plan(TableStats(160, 12, {}, table_name="media"), TableStats(5, 1, {}, table_name="creators"), "creator", "creator")
            print("[M3] Cost-based join plan:")
            for line in format_plan(jplan).splitlines():
                print("     " + line)

            # TPC-H subset
            tpch = TPCHDataset.generate(n_orders=120, items_per_order=3, seed=302)
            print(f"[M3] TPC-H ({tpch.scale_label}): Q1 groups={len(run_tpch_q1(tpch))}, Q3 top={run_tpch_q3(tpch)[0]}, Q6 rev={run_tpch_q6(tpch)}")

            # M4
            mvcc = MVCCStore({"balance": 100})
            t1, t2 = mvcc.begin(REPEATABLE_READ), mvcc.begin(REPEATABLE_READ)
            mvcc.write(t1, "balance", 80)
            mvcc.write(t2, "balance", 50)
            mvcc.commit(t1)
            conflict = False
            try:
                mvcc.commit(t2)
            except WriteConflict:
                conflict = True
            wal = WALRecoveryEngine({"A": 100, "B": 200, "C": 300}, directory=root / "wal_demo")
            w1, w2 = wal.begin("alice"), wal.begin("bob")
            wal.write(w1, "A", 80)
            wal.write(w2, "B", 250)
            wal.flush_page("B")
            wal.write(w1, "C", 320)
            wal.commit(w1)
            wal.crash()
            rep = wal.recover()
            print(f"\n[M4] MVCC first-committer-wins conflict caught={conflict} | Final balance={mvcc.committed_snapshot()['balance']}")
            print(f"[M4] ARIES recovery: complete={rep.complete}, losers={rep.losers}, CLRs={rep.clrs_written}, values={wal.current_values()}, audit_ok={wal.audit.verify() is None}")

        # M5
        ring = ConsistentHashRing(["shard_0", "shard_1", "shard_2"], vnodes=64)
        print(f"\n[M5] Replication preference list for M0042: {ring.preference_list('M0042', 2)}")
        raft = RaftCluster(seed=9)
        raft.run_until(lambda: len(raft.leaders()) == 1)
        leader = raft.leaders()[0]
        idx = raft.write(leader, "cfg", "v1")
        term = raft.nodes[leader].current_term
        raft.run_until(lambda: raft.is_committed(leader, idx, term))
        print(f"[M5] Raft leader={leader} committed index={idx} (election_safety={raft.election_safety()})")

        s1, s2 = Participant("s1", {"alice": 100}), Participant("s2", {"carol": 50})
        coord = TwoPhaseCommitCoordinator({"s1": s1, "s2": s2})
        outcome = coord.run("TX1", {"s1": {"alice": -25}, "s2": {"carol": 25}})
        print(f"[M5] 2PC transfer outcome={outcome}, s1={s1.data}, s2={s2.data}")

        cluster = ShardedMediaCluster(root / "cluster_demo", replication_factor=2, vector_dim=4, seed=302)
        try:
            for i in range(10):
                cluster.insert(_make_media(i), vector=[float(i + 1), 1.0, 0.5, 0.0])
            cluster.fail_node("shard_0")
            hit = cluster.get("M0005")
            top = cluster.search_vectors_exact([10.0, 1.0, 0.5, 0.0], k=3, metric="cosine")
            print(f"[M5] Sharded failover read M0005={hit['media_id']} | Exact top-3 vectors={[x[0] for x in top]}")
        finally:
            cluster.close()


def main() -> int:
    print("STEP 1/3: Running full automated test suite...")
    suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"), pattern="test_*.py")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful():
        print("\nFAILED: Fix test failures before proceeding.")
        return 1

    print("\nSTEP 2/3: Running real reproducible benchmarks (M1-M6)...")
    info = benchmark(records=600, runs=5, out=ROOT / "results")
    print("Saved results/summary.json, results/raw_trials.csv, results/benchmark_chart.svg")
    for name, stats in info["results"].items():
        print(f"  {name:<34} mean={stats['mean_ms']:8.3f} ms  median={stats['median_ms']:8.3f}  p95={stats['p95_ms']:8.3f}")

    print("\nSTEP 3/3: Running integrated end-to-end demo...")
    run_demo()
    print("\nALL CHECKS PASSED SUCCESSFULLY.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
