# MediaDB Engine

**A custom database management system built with Python's standard library (zero external dependencies) covering CSAI 302 Milestones M1 through M6.**

MediaDB stores synthetic media-asset metadata on custom 4 KiB pages and incrementally integrates indexing, vectorized query processing, cost-based optimization, MVCC transactions, Strict 2PL deadlock detection, persistent WAL/ARIES crash recovery, sharding/replication, Raft consensus, Two-Phase Commit (2PC), and an exact top-k vector-search baseline. It does **not** use PostgreSQL, SQLite, MySQL, MongoDB, or any other ready-made DBMS underneath.

## Single-Command Verification (`run_all.py`)

Requires Python 3.10+. From the repository root:

```bash
python run_all.py        # or: python3 run_all.py
```

This runs:
1. All **38 automated tests** (M1–M6 mandatory + Bonus M7 unit, concurrency, recovery, distributed, ANN, hybrid search, and end-to-end integration tests).
2. Full **reproducible benchmarks** (5 runs per experiment, seed `302`), exporting `results/summary.json`, `results/raw_trials.csv`, and `results/benchmark_chart.svg` (including Bonus M7 Recall@k vs latency sweep).
3. The **integrated M1–M6 demonstration**.

For the **interactive live demonstration menu** (M1, M2, M3, M4, M5, M6, Bonus, Run All):

```bash
python3 demo.py                  # interactive menu
python3 demo.py --choice all     # run every section sequentially
```

See also: **[Egyptian Arabic Discussion Guide](docs/DISCUSSION_GUIDE_AR.md)** and **[Final Technical Report](docs/FINAL_REPORT.md)**.

## Features by Milestone

| Milestone | Module | What's Implemented |
| --- | --- | --- |
| **M1 — Storage Engine** | `mediadb/storage.py` | Fixed 4 KiB `MDP1` page files, `RecordID(page, slot)`, FIFO/LRU `BufferPool` with write-back & counters, `RowStore`, `ColumnStore` |
| **M2 — Indexing & Objects** | `mediadb/indexes.py`, `mediadb/objects.py` | `BPlusTree` (equality + range, splits, linked leaves), `LSMTree` (memtable, durable SST runs, compaction), `choose_index(read_fraction >= 0.60)`, SHA-256 `ObjectStore` + pluggable `Codec` hook |
| **M3 — Query Processing** | `mediadb/query.py` | `MediaAsset` ORM + role-based `MediaSession`, injection-safe parameterized SQL parser, Volcano & vectorized batch operators, `nested_loop` / `hash` / `sort_merge` joins, Lab 6 cost-based optimizer (MCV selectivity), ASCII plan visualization, TPC-H subset (`Q1`, `Q3`, `Q6`) |
| **M4 — Transactions & Recovery** | `mediadb/transactions.py` | Thread-safe `MVCCStore` (`READ_COMMITTED`, `REPEATABLE_READ` w/ first-committer-wins, `SERIALIZABLE` w/ read-set validation), `LockManager` (S/X locks + DFS wait-for cycle detection & victim abort), persistent `WALRecoveryEngine` (`wal.jsonl`, fuzzy checkpoints, steal/no-force ARIES + CLRs + SHA-256 `AuditLog`) |
| **M5 — Distributed Layer** | `mediadb/distributed.py` | `RangePartitioner`, `HashPartitioner`, `ConsistentHashRing` (vnodes + replica preference lists), `RaftCluster` (election, AppendEntries, majority commit, leases, partition/heal), `TwoPhaseCommitCoordinator` (presumed abort + crash recovery), persistent exact top-k `VectorStore` (`cosine` & `euclidean`), `ShardedMediaCluster` |
| **M6 — Integration** | `mediadb/database.py`, `run_all.py`, `demo.py`, `docs/FINAL_REPORT.md` | Unified `MediaDatabase` integration hooks, interactive menu, E2E test (`tests/test_e2e.py`), reproducible benchmarks, formal technical report |
| **Bonus (M7) — Advanced Vector Search** | `mediadb/ann.py`, `tests/test_ann_bonus.py` | Disclosed local embedding pipeline (`mediadb-hash-ngram-v1`), persistent `IVFIndex` (spherical k-means ANN), `db.hybrid_search()` (structured filters + cosine ranking), Recall@k vs latency/QPS evaluation |

## Architecture

```text
MediaDB CLI / run_all.py / MediaDatabase API
 ├── M3 Query: ORM, safe SQL, Volcano/Vectorized, Joins (NLJ/Hash/SMJ), Optimizer, TPC-H
 ├── M4 Txns:  MVCC (RC/RR/SER), 2PL LockManager (WFG), WAL + ARIES + SHA-256 AuditLog
 ├── M2 Index: B+ Tree, LSM Tree, auto workload rule, ObjectStore + Codec hook
 ├── M1 Store: RowStore, ColumnStore, FIFO/LRU BufferPool, 4 KiB MDP1 page files
 └── M5 Dist:  ConsistentHashRing, RaftCluster, 2PC, exact VectorStore, ShardedMediaCluster
```

## Individual Commands

```bash
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py --records 600 --runs 5 --out results
python3 -m mediadb --db demo_database demo
python3 -m mediadb --db demo_database query "SELECT * FROM media WHERE media_id = M002"
python3 -m mediadb --db demo_database stats
```

## Benchmark Highlights (measured, 600 records, 5 runs)

![MediaDB M1-M6 benchmark comparison](results/benchmark_chart.svg)

Full measurements, methodology, trade-offs, rubric coverage matrix, and references are in the **[Final Technical Report](docs/FINAL_REPORT.md)**.

## Repository Layout

```text
mediadb/               Core DBMS modules (storage, indexes, objects, query, transactions, distributed, database, __main__)
tests/                 33 automated tests covering M1-M6 (storage, indexes, integration, query, transactions, distributed, e2e)
scripts/benchmark.py   Reproducible M1-M6 benchmark runner
run_all.py             Single-command test + benchmark + demo runner
docs/FINAL_REPORT.md   Formal CSAI 302 final technical report & rubric coverage matrix
results/               Actual measured outputs (summary.json, raw_trials.csv, benchmark_chart.svg)
```
