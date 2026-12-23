"""Interactive terminal demo for MediaDB Engine (CSAI 302 M1-M6 + Bonus M7).

Usage:
    python3 demo.py                 # interactive menu
    python3 demo.py --choice 7      # run a single option directly
    python3 demo.py --choice all    # run every demo section (1..7)
"""
from __future__ import annotations

import argparse
import random
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from mediadb import (
    BufferPool,
    ColumnStore,
    ConsistentHashRing,
    HashPartitioner,
    IVFIndex,
    MODEL_NAME,
    MediaAsset,
    MediaDatabase,
    PageFile,
    RaftCluster,
    RangePartitioner,
    RowStore,
    ShardedMediaCluster,
    TPCHDataset,
    VectorStore,
    embed_record,
    embed_text,
    format_plan,
    hash_join,
    nested_loop_join,
    recall_at_k,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
    sort_merge_join,
)
from mediadb.query import TableStats, choose_join_plan
from mediadb.transactions import (
    DeadlockError,
    LockManager,
    MVCCStore,
    READ_COMMITTED,
    REPEATABLE_READ,
    SERIALIZABLE,
    WriteConflict,
)

TOPICS = {
    "databases": "btree lsm wal aries mvcc query sql join",
    "systems": "buffer pool page disk cache kernel thread",
    "ai": "neural vector embedding matrix gradient model",
    "security": "cipher hash encryption signature audit auth",
}


def _row(i: int, size: int | None = None, cat: str | None = None, title: str | None = None) -> dict:
    cats = ["databases", "systems", "ai", "security"]
    c = cat or cats[i % len(cats)]
    return {
        "media_id": f"M{i:04d}",
        "title": title or f"{TOPICS.get(c, c)} lecture {i}",
        "media_type": "video" if i % 2 == 0 else "audio",
        "category": c,
        "creator": f"Prof{i % 5}",
        "size_bytes": size if size is not None else 1000 + i * 120,
        "duration_seconds": float(30 + i * 5),
        "created_at": "2026-12-23",
    }


def _banner(title: str, subtitle: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print(f"  {subtitle}")
    print("=" * 72)


def demo_m1() -> None:
    _banner("M1 — Storage Engine Foundation", "4 KiB MDP1 pages, RowStore, ColumnStore, FIFO vs LRU BufferPool")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        rows = RowStore(root / "rows.pages", capacity=4, policy="LRU")
        cols = ColumnStore(root / "cols", list(_row(0)), capacity=4, policy="LRU")
        rids = []
        for i in range(60):
            r = _row(i)
            rids.append(rows.insert(r))
            cols.insert(r)
        rows.close()
        cols.close()

        reopened = RowStore(root / "rows.pages", capacity=4, policy="LRU")
        print(f"Persistent pages created: {reopened.page_file.page_count} x 4096 bytes")
        print(f"After restart, RID {rids[25]} -> {reopened.get(rids[25])['title']}")
        reopened.close()

        pf = PageFile(root / "buf.pages")
        for _ in range(20):
            pf.allocate()
        rng = random.Random(302)
        refs = [rng.choice(list(range(5)) if rng.random() < 0.85 else list(range(5, 20))) for _ in range(200)]
        for pol in ("FIFO", "LRU"):
            bp = BufferPool(pf, capacity=4, policy=pol)
            for ref in refs:
                bp.get(ref)
            print(f"  Policy {pol:<4}: hits={bp.stats['hits']:3d}  misses={bp.stats['misses']:3d}  evictions={bp.stats['evictions']:3d}  hit_ratio={bp.hit_ratio:.2%}")
        pf.close()
    print("\nWhy it matters: Custom pages survive restarts, and LRU keeps hot pages in cache better than FIFO.")


def demo_m2() -> None:
    _banner("M2 — Advanced Indexing & Object Storage", "B+ Tree, LSM Tree, Workload Rule, SHA-256 ObjectStore + Codec Hook")
    with tempfile.TemporaryDirectory() as tmp:
        with MediaDatabase(tmp, cache_pages=4, lsm_threshold=8) as db:
            for i in range(80):
                db.insert(_row(i))
            b_kind = db.create_index("media_id", "auto", read_fraction=0.9)
            l_kind = db.create_index("category", "auto", read_fraction=0.2)
            print(f"Auto-selected indexes -> media_id (read=0.9): {b_kind} | category (read=0.2): {l_kind}")

            t0 = time.perf_counter_ns()
            hit_idx = db.select("media_id", "M0042", use_index=True)
            t_idx = (time.perf_counter_ns() - t0) / 1e3
            t0 = time.perf_counter_ns()
            hit_scan = db.select("media_id", "M0042", use_index=False)
            t_scan = (time.perf_counter_ns() - t0) / 1e3
            assert hit_idx == hit_scan
            print(f"Equality lookup M0042 -> B+ Tree: {t_idx:.1f} us vs Full Scan: {t_scan:.1f} us")
            print(f"Range query M0010..M0014 -> {len(db.select_range('media_id', 'M0010', 'M0014'))} rows")
            print(f"LSM disk size (category SSTables): {db.indexes['category'].disk_bytes} bytes")

            key = db.objects.put(b"sample-video-poster-bytes")
            assert db.objects.get(key) == b"sample-video-poster-bytes"
            print(f"ObjectStore SHA-256 digest: {key[:24]}... (integrity verified)")
    print("\nWhy it matters: B+ Tree excels at reads/ranges; LSM batches writes to sorted SSTable runs.")


def demo_m3() -> None:
    _banner("M3 — Query Processing Engine", "ORM, Injection Safety, Vectorized SELECT, 3 Joins, Optimizer & TPC-H")
    with tempfile.TemporaryDirectory() as tmp:
        with MediaDatabase(tmp, cache_pages=8) as db:
            for i in range(160):
                db.insert(_row(i))
            db.create_index("media_id", "bplus")

            sess = db.session("viewer")
            orm_res = sess.query(MediaAsset, MediaAsset.col("media_id") == "M0042")
            inj_res = db.query_safe("SELECT media_id FROM media WHERE media_id = :id", {"id": "' OR 1=1 --"})
            vec_res = db.query_safe("SELECT media_id, size_bytes FROM media WHERE size_bytes >= :s", {"s": 19000}, vectorized=True)
            print(f"ORM lookup M0042: {orm_res[0]['media_id']} | Injection payload rows returned: {len(inj_res)}")
            print(f"Vectorized SELECT (size_bytes >= 19000): {len(vec_res)} rows")

            left = [{"k": i % 20, "lv": i} for i in range(100)]
            right = [{"rk": i % 20, "rv": i} for i in range(100)]
            n1 = len(nested_loop_join(left, right, "k", "rk"))
            n2 = len(hash_join(left, right, "k", "rk"))
            n3 = len(sort_merge_join(left, right, "k", "rk"))
            print(f"Join agreement (100x100 w/ duplicates): NLJ={n1}, Hash={n2}, SortMerge={n3}")

            print("\nCost-based scan plan (selective media_id):")
            print(db.explain_select("media_id", "=", "M0042"))
            print("\nCost-based join plan:")
            print(format_plan(choose_join_plan(TableStats(160, 12, {}, table_name="media"), TableStats(5, 1, {}, table_name="creators"), "creator", "creator")))

            ds = TPCHDataset.generate(n_orders=120, items_per_order=3, seed=302)
            print(f"\nTPC-H ({ds.scale_label}):")
            print(f"  Q1 groups: {len(run_tpch_q1(ds))} | Q3 top order: {run_tpch_q3(ds)[0]} | Q6 revenue: {run_tpch_q6(ds)}")
    print("\nWhy it matters: Parameterized queries stop injection, Hash Join beats NLJ, optimizer picks cheap plans.")


def demo_m4() -> None:
    _banner("M4 — Transactions, Locks & ARIES Recovery", "MVCC Isolation, Deadlock Detection, Persistent WAL + Restart Verification")
    # 1. MVCC isolation demo
    m = MVCCStore({"acct": 100})
    t1, t2 = m.begin(REPEATABLE_READ), m.begin(REPEATABLE_READ)
    m.write(t1, "acct", 80)
    m.write(t2, "acct", 50)
    m.commit(t1)
    try:
        m.commit(t2)
        conflict_msg = "no conflict"
    except WriteConflict as e:
        conflict_msg = f"WriteConflict caught ({e})"
    print(f"MVCC first-committer-wins: {conflict_msg} | final={m.committed_snapshot()}")

    # 2. Deadlock detection demo
    lm = LockManager(timeout=2.0)
    bar = threading.Barrier(2)
    dl_out: list[str] = []
    def worker(tid: int, r1: str, r2: str):
        try:
            lm.acquire(tid, r1, "X")
            bar.wait(timeout=1.5)
            lm.acquire(tid, r2, "X")
            dl_out.append(f"T{tid}:COMMITTED")
        except DeadlockError:
            dl_out.append(f"T{tid}:DEADLOCK_ABORTED")
        finally:
            lm.release_all(tid)
    a = threading.Thread(target=worker, args=(1, "R1", "R2"))
    b = threading.Thread(target=worker, args=(2, "R2", "R1"))
    a.start(); b.start(); a.join(); b.join()
    print(f"LockManager wait-for-graph deadlock resolution: {sorted(dl_out)}")

    # 3. Integrated WAL + ARIES + real storage/index restart
    with tempfile.TemporaryDirectory() as tmp:
        with MediaDatabase(tmp, lsm_threshold=4) as db:
            for i in range(6):
                db.insert(_row(i))
            db.create_index("media_id", "bplus")
            db.create_index("category", "lsm")
            tx = db.tx_begin(REPEATABLE_READ, user="alice")
            db.tx_write(tx, _row(1, size=9999, cat="updated"))
            db.tx_commit(tx)

            _, _, wal = db.open_tx_layer()
            loser = db.tx_begin(REPEATABLE_READ, user="ghost")
            db.tx_write(loser, _row(4, size=88888, cat="lost"))
            wal.flush_page("M0004")  # steal uncommitted page!
            db.tx_crash()
            rep = db.tx_recover()
            print(f"ARIES recovery: complete={rep.complete}, losers={rep.losers}, CLRs={rep.clrs_written}, audit_ok={wal.audit.verify() is None}")

        with MediaDatabase(tmp, lsm_threshold=4) as reopened:
            print(f"After FULL RESTART -> SQL M0001 size_bytes={reopened.sql('SELECT * FROM media WHERE media_id = M0001')[0]['size_bytes']} (committed survived)")
            print(f"After FULL RESTART -> B+  M0004 size_bytes={reopened.select('media_id', 'M0004')[0]['size_bytes']} (stolen uncommitted undone)")
    print("\nWhy it matters: ACID durability holds across crashes and restarts through normal SQL and indexes.")


def demo_m5() -> None:
    _banner("M5 — Distributed Layer & Exact Vector Search", "Consistent Hashing, Raft, Real Shard 2PC, Failover & Exact Top-k")
    ring = ConsistentHashRing(["shard_0", "shard_1", "shard_2"], vnodes=64)
    print(f"ConsistentHash preference list for M0042 (RF=2): {ring.preference_list('M0042', 2)}")

    raft = RaftCluster(seed=9)
    raft.run_until(lambda: len(raft.leaders()) == 1)
    leader = raft.leaders()[0]
    idx = raft.write(leader, "config", "v2")
    term = raft.nodes[leader].current_term
    raft.run_until(lambda: raft.is_committed(leader, idx, term))
    raft.stop(leader)
    raft.run_until(lambda: any(l != leader for l in raft.leaders()))
    new_leader = [l for l in raft.leaders() if l != leader][0]
    print(f"Raft: leader {leader} committed index {idx}; after failure, new leader={new_leader} (election_safety={raft.election_safety()})")

    with tempfile.TemporaryDirectory() as tmp:
        cluster = ShardedMediaCluster(tmp, replication_factor=2, vector_dim=4, seed=302)
        try:
            for i in range(8):
                cluster.insert(_row(i), vector=[float(i + 1), 1.0, 0.5, 0.0])
            cluster.shards["shard_0"].insert(_row(900, size=1000))
            cluster.shards["shard_2"].insert(_row(901, size=500))
            out = cluster.transfer_field_2pc("TX_DEMO", "shard_0", "M0900", "shard_2", "M0901", "size_bytes", 250)
            print(f"Real shard 2PC transfer: outcome={out} -> shard_0.M0900={cluster.shards['shard_0'].select('media_id', 'M0900')[0]['size_bytes']}, shard_2.M0901={cluster.shards['shard_2'].select('media_id', 'M0901')[0]['size_bytes']}")
            cluster.fail_node("shard_0")
            print(f"Failover read after shard_0 down -> M0005={cluster.get('M0005')['media_id']}")
            print(f"Exact top-3 cosine vectors -> {cluster.search_vectors_exact([8.0, 1.0, 0.5, 0.0], k=3, metric='cosine')}")
        finally:
            cluster.close()
    print("\nWhy it matters: Data stays available after node failure, and cross-shard updates commit atomically.")


def demo_m6() -> None:
    _banner("M6 — Full System Integration Summary", "One MediaDatabase engine uniting M1-M5 + reproducible artifacts")
    summary_path = ROOT / "results" / "summary.json"
    print(f"Project path: {ROOT}")
    print(f"Single-command verification: python3 run_all.py")
    print(f"Formal report: {ROOT / 'docs' / 'FINAL_REPORT.md'}")
    print(f"Egyptian Arabic discussion guide: {ROOT / 'docs' / 'DISCUSSION_GUIDE_AR.md'}")
    print(f"Benchmark summary exists: {summary_path.exists()} | Chart exists: {(ROOT / 'results' / 'benchmark_chart.svg').exists()}")
    print("Run option 8 to execute all 38 tests, benchmarks, and the full end-to-end demo.")


def demo_bonus() -> None:
    _banner("Bonus (M7) — Embeddings, IVF ANN Index & Hybrid Search", f"Model: {MODEL_NAME} (pure stdlib, offline, disclosed baseline)")
    with tempfile.TemporaryDirectory() as tmp:
        with MediaDatabase(tmp) as db:
            for i in range(120):
                db.insert(_row(i))
            t0 = time.perf_counter_ns()
            ivf = db.build_ivf_index(dim=24, nlist=8, seed=302)
            build_total_ms = (time.perf_counter_ns() - t0) / 1e6
            t0 = time.perf_counter_ns()
            qvec = embed_text("wal aries recovery btree sql", dim=24)
            embed_ms = (time.perf_counter_ns() - t0) / 1e6

            t0 = time.perf_counter_ns()
            truth = ivf.search_exact(qvec, k=5)
            exact_ms = (time.perf_counter_ns() - t0) / 1e6

            for nprobe in (1, 2, 4, 8):
                ivf.distance_count = 0
                t0 = time.perf_counter_ns()
                approx = ivf.search_ann(qvec, k=5, nprobe=nprobe)
                ann_ms = (time.perf_counter_ns() - t0) / 1e6
                rec = recall_at_k([x[0] for x in approx], [x[0] for x in truth])
                print(f"  nprobe={nprobe} | Recall@5={rec:.2f} | latency={ann_ms:.3f} ms | avg_dists={ivf.distance_count} (exact={len(ivf.ids)})")

            print(f"\nSeparate timings -> Query embedding: {embed_ms:.3f} ms | Build+embed (120 rows): {build_total_ms:.2f} ms | Exact top-5: {exact_ms:.3f} ms")
            print(f"IVF serialized size: {ivf.serialized_bytes()} bytes (saved at ivf_index.json)")

            hybrid = db.hybrid_search("neural matrix embedding", k=3, nprobe=4, filters={"category": "ai"}, min_size_bytes=5000)
            print("\nHybrid Search (category='ai' AND size_bytes>=5000, ranked by cosine similarity):")
            for item in hybrid:
                print(f"  score={item['score']:.4f} | {item['record']['media_id']} | size={item['record']['size_bytes']} | {item['record']['title']}")
    print("\nWhy it matters: IVF trades a small tunable Recall@k for fewer distance computations, and hybrid search joins SQL filters with similarity ranking.")


def demo_run_all() -> None:
    subprocess.run([sys.executable, str(ROOT / "run_all.py")], check=False)


MENU = {
    "1": ("M1 — Storage Engine & Buffer Pool", demo_m1),
    "2": ("M2 — B+ Tree, LSM Tree & Object Store", demo_m2),
    "3": ("M3 — ORM, Safe SQL, Vectorized, Joins, Optimizer & TPC-H", demo_m3),
    "4": ("M4 — MVCC, Deadlocks & WAL/ARIES Recovery (w/ Restart)", demo_m4),
    "5": ("M5 — Sharding, Raft, Real Shard 2PC & Exact Vectors", demo_m5),
    "6": ("M6 — Full System Integration Summary", demo_m6),
    "7": ("Bonus (M7) — Embeddings, IVF ANN & Hybrid Search", demo_bonus),
    "8": ("Run All (python3 run_all.py)", demo_run_all),
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Interactive MediaDB Engine Demo")
    parser.add_argument("--choice", help="run option directly (1-8 or 'all')")
    args = parser.parse_args()

    if args.choice:
        c = args.choice.strip().lower()
        if c == "all":
            for k in ("1", "2", "3", "4", "5", "6", "7"):
                MENU[k][1]()
            return 0
        if c in MENU:
            MENU[c][1]()
            return 0
        print(f"Invalid choice: {args.choice}")
        return 1

    while True:
        print("\n" + "-" * 60)
        print("  MediaDB Engine — CSAI 302 Interactive Demo")
        print("-" * 60)
        for key, (label, _) in MENU.items():
            print(f"  [{key}] {label}")
        print("  [0] Exit")
        choice = input("\nSelect option: ").strip()
        if choice == "0":
            print("Goodbye!")
            return 0
        if choice in MENU:
            MENU[choice][1]()
        else:
            print("Please enter a number from 0 to 8.")


if __name__ == "__main__":
    raise SystemExit(main())
