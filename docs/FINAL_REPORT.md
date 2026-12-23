# MediaDB Engine — Final Technical Project Report

**Course:** CSAI 302 — Advanced Database Systems (Fall 2026)  
**Project:** Custom Integrated DBMS (Milestones M1–M6, Mandatory Base Scope — 100 Marks)  
**Runtime:** Python 3.14.7 (compatible with Python ≥ 3.10), **zero external dependencies** (standard library only)  
**Single-Command Reproduction:** `python3 run_all.py` (or `python run_all.py`)

---

## 1. Abstract, Objectives & Scope

**MediaDB Engine** is a custom database management system built incrementally across all six mandatory CSAI 302 milestones on a synthetic media-asset metadata workload (`media_id`, `title`, `media_type`, `category`, `creator`, `size_bytes`, `duration_seconds`, `created_at`). It does **not** wrap SQLite, PostgreSQL, MySQL, MongoDB, or any other ready-made database engine.

### Integrated End-to-End Flow
- **M1 Storage & M2 Indexing:** Custom 4 KiB persistent page format (`MDP1`), FIFO/LRU buffer pool, row/column physical layouts, B+ Tree, LSM Tree, workload selection rule, and content-addressed object store with pluggable codec hook.
- **M3 Query Processing:** Safe parameterized SQL-like parser and ORM API with role-based permissions, Volcano and vectorized batch operators, three inner equijoin algorithms (`nested_loop`, `hash`, `sort_merge`), cost-based optimizer (Lab 6 MCV/residual selectivity model), ASCII plan visualization, and a deterministic TPC-H subset (`Q1`, `Q3`, `Q6`) verified against independent reference oracles.
- **M4 Transactions & Recovery (Fully Integrated with M1/M2):** `MediaDatabase.tx_begin()` / `tx_read()` / `tx_write()` / `tx_delete()` / `tx_commit()` / `tx_abort()` / `tx_crash()` / `tx_recover()` connect `MVCCStore`, optional Strict 2PL `LockManager` (with DFS wait-for-graph deadlock detection and youngest-victim abort), and durable `WALRecoveryEngine` (`wal.jsonl` + SHA-256 `AuditLog`). On commit or ARIES recovery, `_materialize_records()` atomically updates `RowStore`, `ColumnStore`, and all registered `BPlusTree`/`LSMTree` indexes so committed and recovered updates are immediately visible via `select()`, `sql()`, `query_safe()`, and `columns.scan()` **even after full close and reopen**.
- **M5 Distributed Layer (Real Shard Storage + Honest Simulation Boundaries):** `RangePartitioner`, `HashPartitioner`, and `ConsistentHashRing` (with virtual nodes and replica preference lists); deterministic **Raft** consensus; **Two-Phase Commit (2PC)** integrated directly with real on-disk `MediaDatabase` shards via `MediaDBShardParticipant`; persistent fixed-dimensional **exact top-k vector-search baseline** (`cosine` and `euclidean`); and `ShardedMediaCluster` uniting them.
- **M6 Integration:** `tests/test_e2e.py`, `run_all.py`, reproducible 5-run benchmarks (`results/`), and this formal report.
- **Optional Bonus M7 (up to +2 marks):** Disclosed local deterministic embedding pipeline (`mediadb-hash-ngram-v1`), persistent `IVFIndex` approximate nearest-neighbor index (`nlist=8`, spherical k-means), hybrid structured-filter + semantic ranking (`MediaDatabase.hybrid_search()`), automatic index sync on `tx_commit`/`tx_recover`, and Recall@k vs latency/QPS/build-time/size evaluation (embedding time measured separately from retrieval time).
- **Explicitly Excluded:** Frontend UI, GUI, Docker, and external DBMS/ML libraries.

---

## 2. System Architecture

```text
               CLI (`python3 -m mediadb`) / `run_all.py`
                                   |
          +------------------------+------------------------+
          |            MediaDatabase Facade (M1-M6)         |
          |  ORM (`MediaSession`) | Safe SQL (`query_safe`) |
          +-----------+-------------------------+-----------+
                      |                         |
         M3 Query Processing Engine      M4 Transaction & Recovery
         - VectorScan/Filter/Project     - tx_begin/read/write/delete/commit
         - NLJ / Hash / Sort-Merge       - MVCC (RC / RR / SER)
         - Cost-Based Optimizer (MCV)    - Strict 2PL LockManager + WFG
         - ASCII Plan + TPC-H Q1/Q3/Q6   - Steal/No-Force WAL (wal.jsonl)
                      |                  - ARIES + CLR + AuditLog (SHA-256)
                      |                         |
                      +------ _materialize_records() ------+
                                   |
         +-------------------------+------------------------+
         |                         |                        |
   M2 Secondary Indexes     M1 Persistent Storage     M2 ObjectStore
   - B+ Tree (eq + range)   - RowStore (4 KiB MDP1)   - SHA-256 blobs
   - LSM Tree (SST runs)    - ColumnStore (.pages)    - Codec hook
   - Rule (>=60% -> B+)     - BufferPool (FIFO/LRU)
                                   |
                 M5 Distributed Layer (`ShardedMediaCluster`)
                 - Real per-shard MediaDatabase instances on disk
                 - ConsistentHashRing (vnodes + N-way replicas)
                 - MediaDBShardParticipant + 2PC Coordinator (presumed abort)
                 - RaftCluster (election, log matching, leases) [simulated net]
                 - VectorStore (exact top-k cosine / euclidean)
```

---

## 3. Implementation Narrative by Milestone

| Milestone | Module(s) | Core Data Structures & Algorithms |
| --- | --- | --- |
| **M1 Storage** | `mediadb/storage.py` | Fixed 4 KiB `PageFile` (`MDP1` magic + count + length-prefixed JSON records), `RecordID(page, slot)`, `BufferPool` (`OrderedDict` FIFO/LRU + dirty write-back + I/O counters), `RowStore`, `ColumnStore`. |
| **M2 Indexing & Objects** | `mediadb/indexes.py`, `mediadb/objects.py` | `BPlusTree` (internal/leaf splitting, linked leaves, duplicate postings, inclusive range), `LSMTree` (memtable → atomic SSTable JSON runs + merge compaction), `choose_index(read_fraction >= 0.60)`, SHA-256 `ObjectStore` with `Codec` hook (`IdentityCodec` default). |
| **M3 Query Processing** | `mediadb/query.py` | `MediaAsset` ORM + `MediaSession` role auth (`viewer`/`analyst`/`admin`), `parse_safe_select` + `bind_params` (rejects `;`, `--`, `/* */`, unknown columns), Volcano (`Scan`/`Filter`/`Project`) and batch (`VectorScan`/`VectorFilter`/`VectorProject`), `nested_loop_join`, `hash_join`, `sort_merge_join`, Lab 6 `choose_scan_plan` & `choose_join_plan`, `format_plan` ASCII tree, `TPCHDataset` (`Q1`, `Q3`, `Q6`). |
| **M4 Transactions & Recovery** | `mediadb/transactions.py`, `mediadb/database.py` | `MVCCStore` (immutable `Version` lists, tombstones, `READ_COMMITTED`/`REPEATABLE_READ`/`SERIALIZABLE`), `LockManager` (S/X locks, `threading.Condition`, DFS `find_cycle`, youngest-victim abort), `WALRecoveryEngine` (`wal.jsonl`, `pages.json`, `master.json`, `audit.jsonl`, fuzzy checkpoints, `SimulatedCrash`, ARIES Analysis/Redo/Undo + CLRs + `undo_limit`), integrated into `MediaDatabase.tx_*` with atomic `_materialize_records()`. |
| **M5 Distributed Layer** | `mediadb/distributed.py` | `RangePartitioner`, `HashPartitioner`, `ConsistentHashRing` (BLAKE2b 64-bit, vnodes, `preference_list`), `RaftCluster`/`RaftNode`, `TwoPhaseCommitCoordinator`, **`MediaDBShardParticipant`** (wraps real `MediaDatabase` shards with durable `2pc_participant.jsonl`), `VectorStore` (persistent exact top-k `cosine` & `euclidean`), `ShardedMediaCluster`. |
| **M6 Integration** | `run_all.py`, `demo.py`, `tests/test_e2e.py`, `scripts/benchmark.py` | Unified single-command runner, interactive terminal demo menu (M1–M6 + Bonus + Run All), E2E test with restart & real cross-shard 2PC, 5-run benchmark suite exporting CSV/JSON/SVG. |
| **Bonus M7 (Optional)** | `mediadb/ann.py`, `tests/test_ann_bonus.py` | Disclosed deterministic lexical embedding pipeline (`mediadb-hash-ngram-v1`, word unigrams + char trigrams, L2-normalized), persistent `IVFIndex` (spherical k-means + `upsert`/`delete`/`save`/`load`), hybrid SQL-filter + cosine ranking (`db.hybrid_search()`). |

---

## 4. Experimental Method

- **Hardware & OS:** macOS (`Darwin 24.5.0`), Apple Silicon (`arm64`), Python `3.14.7`.
- **Configuration:** Deterministic seed `302`, `records = 600`, `measured_runs = 5` (after warm-up and correctness assertions), `cache_pages = 8`, TPC-H synthetic subset `250 orders / 750 lineitems`, vector dimension `16`, concurrency `4 threads × 25 transfers = 100 tx`.
- **Exact Command:** `python3 scripts/benchmark.py --records 600 --runs 5 --out results` (also invoked automatically by `python3 run_all.py`).

Raw records: [results/raw_trials.csv](../results/raw_trials.csv) · Aggregates: [results/summary.json](../results/summary.json) · Plot: [results/benchmark_chart.svg](../results/benchmark_chart.svg).

---

## 5. Measured Results (600 records, 5 runs, seed `302`)

![MediaDB M1-M6 benchmark chart](../results/benchmark_chart.svg)

| Milestone | Experiment | Mean (ms) | Median (ms) | p95 (ms) | Extra Measured Metrics |
| --- | --- | ---: | ---: | ---: | --- |
| M1 | `m1_cache_FIFO` | 3.5157 | 3.0744 | 5.2430 | `hit_ratio=0.446`, `disk_reads=277`, `evictions=272` |
| M1 | `m1_cache_LRU` | 4.4669 | 4.3863 | 7.1579 | `hit_ratio=0.468`, `disk_reads=266`, `evictions=261` |
| M1 | `m1_column_scan_media_type` | 1.8203 | 1.7543 | 2.3115 | `disk_reads=0` (warm cache, single column file) |
| M1 | `m1_row_scan_media_type` | 2.9350 | 3.0300 | 3.6312 | `disk_reads=32`, `evictions=32` |
| M2 | `m2_bplus_build` | 0.7205 | 0.6745 | 0.8902 | `node_count=121` (in-memory) |
| M2 | `m2_lsm_build` | 7.4429 | 7.6583 | 8.2084 | `index_bytes=9,382 B` (durable SSTables) |
| M2 | `m2_bplus_lookup_100q` | 0.0664 | 0.0631 | 0.0790 | In-memory leaf traversal |
| M2 | `m2_lsm_lookup_100q` | 72.4383 | 72.8613 | 76.0042 | Multi-run JSON SSTable reads |
| M2 | `m2_bplus_write_heavy_200ops` | 0.2267 | 0.2228 | 0.2463 | `node_count=40` (90% writes / 10% reads) |
| M2 | `m2_lsm_write_heavy_200ops` | 3.9199 | 3.8359 | 4.5511 | `index_bytes=3,122 B` (flushed to disk) |
| M2 | `m2_index_equality_40q` | 0.6321 | 0.6358 | 0.6500 | `disk_reads=30`, `evictions=30` (**~153× faster mean vs scan**) |
| M2 | `m2_scan_equality_40q` | 96.7992 | 96.2197 | 101.1352 | `disk_reads=1,279`, `evictions=1,279` |
| M3 | `m3_volcano_select` | 0.1208 | 0.1223 | 0.1229 | Row-at-a-time iterator |
| M3 | `m3_vectorized_select` | 0.1802 | 0.1800 | 0.1923 | Pure-Python batch list slicing (no SIMD) |
| M3 | `m3_join_nested_loop` | 3.7483 | 3.7434 | 3.8274 | $O(\|L\|\cdot\|R\|)$ at 300×300 |
| M3 | `m3_join_hash` | 0.7433 | 0.7425 | 0.7533 | **~5.0× faster** than nested loop |
| M3 | `m3_join_sort_merge` | 0.8927 | 0.8963 | 0.9058 | **~4.2× faster** than nested loop |
| M3 | `m3_tpch_q1` | 0.8827 | 0.8681 | 1.0394 | Verified exact vs naive reference oracle |
| M3 | `m3_tpch_q3_hash` | 0.1394 | 0.1403 | 0.1475 | Verified exact vs oracle (NLJ = Hash = SMJ) |
| M3 | `m3_tpch_q6` | 0.2776 | 0.2764 | 0.2901 | Verified exact vs naive reference oracle |
| M4 | `m4_mvcc_4thread_100tx` | 1.7809 | 1.7861 | 2.1672 | `mean_tps=57,295.64 tx/s` |
| M4 | `m4_deadlock_detect_abort` | 0.2290 | 0.2009 | 0.3208 | 2-thread cycle detected, youngest victim aborted |
| M4 | `m4_aries_recovery_30tx` | 0.2158 | 0.2070 | 0.2347 | Analysis + Redo + Undo/CLR recovery |
| M5 | `m5_2pc_real_shard_tx` | 13.6310 | 12.9921 | 15.3707 | Atomic cross-shard commit on real `MediaDatabase` files |
| M5 | `m5_cluster_1shard_60ins` | 11.1950 | 11.1553 | 11.4834 | `mean_tps=5,361.0 tx/s` (RF=1) |
| M5 | `m5_cluster_3shard_60ins` | 19.3107 | 19.4025 | 19.5035 | `mean_tps=3,107.52 tx/s` (RF=2 + Raft coordination) |
| M5 | `m5_vector_exact_cosine_10q` | 21.7243 | 21.2535 | 22.7852 | `mean_qps=460.84 q/s` (600×16-d exact) |
| M5 | `m5_vector_exact_euclidean_10q` | 11.5886 | 11.0864 | 12.5609 | `mean_qps=866.0 q/s` (600×16-d exact) |
| M6 | `m6_e2e_workflow_40rows` | 19.9262 | 17.7741 | 25.0707 | Insert → B+ index → SQL → tx_write/commit |
| Bonus | `m7_exact_cosine_4q` | 4.8132 | 4.8067 | 4.9363 | Exact cosine baseline (`k=10`, 24-d) |
| Bonus | `m7_ivf_ann_nprobe2_4q` | 1.4930 | 1.4776 | 1.5552 | IVF ANN `nprobe=2` (**~3.2× faster** than exact) |

### Additional Measured Indicators
- **Optimizer Estimated vs. Measured Comparison (`summary.json`):**
  - Selective `media_id = 'M0000100'`: chose `IndexScan` (`est_rows=1`, `est_cost=4.512`, measured `0.0294 ms`).
  - Common `media_type = 'video'`: chose `SeqScan` (`est_rows=200`, `est_cost=36.0`, measured seq `2.4875 ms` vs index `1.6274 ms` — illustrates why cost units are relative estimates rather than exact ms, especially with a hot cache).
- **Consistent Hashing vs. Hash Modulo Rebalance (2,000 keys, 4 → 5 shards):** `17.35%` moved vs `79.90%` moved.
- **Raft Failover Election Latency:** `277` simulated clock ticks (with `election_timeout=(150, 300)`).
- **Automated Test Suite:** `python3 -m unittest discover -s tests -v` → **38 / 38 passing** in `0.408 s` (includes 3 Bonus M7 tests).

### Optional Bonus M7 Evaluation (600 records, `dim=24`, `nlist=8`, seed `302`)
- **Embedding model (disclosed local baseline):** `mediadb-hash-ngram-v1` (deterministic signed feature-hashing over word unigrams + char trigrams; zero external downloads/APIs).
- **Separated timings:** Embedding generation = **`49.4528 ms`** (600 records) · IVF build = **`63.8152 ms`** · Serialized index size = **`256,405 bytes`**.
- **Timed 5-run comparison (4 queries, `k=10`):** Exact cosine = **`4.813 ms`** vs IVF (`nprobe=2`) = **`1.493 ms`** (**~3.2× faster**).
- **Hybrid Search (`category = 'education'`, ~25% selectivity, `k=5`, `nprobe=4`):** `Recall@5 = 0.75`.

| `k` | `nprobe` | `Recall@k` | Latency (4q, ms) | Throughput (QPS) | Avg Distances (Exact = 600) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 1 | 0.65 | 0.9202 | 4,347.0 | 107.8 |
| 5 | 2 | 0.90 | 1.4525 | 2,753.8 | 185.5 |
| 5 | 4 | 1.00 | 2.8754 | 1,391.1 | 367.8 |
| 5 | 8 | 1.00 | 4.9441 | 809.0 | 608.0 |
| 10 | 1 | 0.70 | 0.8512 | 4,699.0 | 107.8 |
| 10 | 2 | 0.95 | 1.5641 | 2,557.4 | 185.5 |
| 10 | 4 | 1.00 | 2.8858 | 1,386.1 | 367.8 |
| 10 | 8 | 1.00 | 4.8042 | 832.6 | 608.0 |

---

## 6. Discussion, Trade-offs & Honest Simulation Limitations

### Review of Raft, 2PC, and WAL Against the Official Rubric
- **Raft (`mediadb/distributed.py`):** Implements the core Lab 9 / Ongaro & Ousterhout (2014) protocol faithfully — terms, `RequestVote` with log-up-to-date check, one vote per term, randomized election timeouts, `AppendEntries` log matching and conflict truncation, majority commit (current term + leader no-op), leader-lease linearizable reads, partitions/healing, and `election_safety()`.
  - **Honest simulation limitations:** Runs in a single process over an in-memory deterministic `Network` with integer ticks rather than TCP/RPC sockets; omits log compaction/snapshots, dynamic membership changes, pre-vote, and durable disk persistence of Raft's own `current_term`/`voted_for`/`log`.
- **Two-Phase Commit (`mediadb/distributed.py`):** `MediaDBShardParticipant` connects 2PC directly to **real on-disk `MediaDatabase` shards** (durable `2pc_participant.jsonl`, constraint validation against real indexed rows, atomic commit through each shard's `tx_*` WAL + storage + index layer, idempotent replay, presumed abort, and restart recovery).
  - **Honest simulation limitations:** Coordinator and participants execute synchronously in-process rather than over real network sockets; as in standard 2PC, a participant that voted `YES` blocks holding locks if the coordinator crashes before deciding (until coordinator restart); coordinator log is in-memory in the current default helper (participant logs persist on disk).
- **WAL / ARIES & Materialization (`mediadb/transactions.py`, `mediadb/database.py`):** `wal.jsonl`, `pages.json`, `master.json`, and SHA-256 `audit.jsonl` are genuinely persisted on disk; both WAL rules (`flushed_lsn >= page_lsn` and forced `COMMIT`) and all 3 ARIES phases (`Analysis`, `Redo`, `Undo` with `CLR`s) run and materialize back into `RowStore`, `ColumnStore`, and `BPlusTree`/`LSMTree` across restarts.
  - **Honest limitations:** WAL stores physical JSON record images keyed by `media_id` rather than byte-level physiological slotted-page deltas; `_materialize_records()` rewrites page/column/index files atomically on commit/recovery (simple and bug-free for course scale, though $O(N)$ per update — a production engine would use in-place slot updates and incremental index maintenance).
- **Optimistic MVCC vs. Pessimistic Strict 2PL:** `MediaDatabase.tx_begin(..., locking=False)` defaults to optimistic MVCC (enabling interleaved same-thread `WriteConflict` tests and non-blocking snapshots), while `locking=True` engages `LockManager` S/X strict 2PL with deadlock detection.
- **Other honest findings:**
  - In pure Python without SIMD/NumPy, `m3_vectorized_select` (`0.180 ms`) is slightly slower than `m3_volcano_select` (`0.121 ms`) due to per-batch list allocation overhead.
  - `m2_lsm_build` (`7.443 ms`) vs `m2_bplus_build` (`0.721 ms`) is **not** durability-equivalent (LSM flushes JSON SSTables to disk; B+ Tree is in-memory).
  - Default `IdentityCodec` in `ObjectStore` is an extension hook only, **not** cryptographic encryption.

### Bugs Caught & Fixed During Validation
1. `WALRecoveryEngine.recover()` previously called `flush_all_pages()` while `self.crashed` was still `True` → fixed ordering.
2. `TPCHDataset.generate()` previously wrapped `ship_month` modulo 12, occasionally producing `l_shipdate < o_orderdate` → replaced with `datetime.date + timedelta`.
3. `MediaDatabase.tx_write()` initially enforced blocking `X` locks unconditionally, causing same-thread interleaved MVCC `WriteConflict` tests to time out → added explicit `locking: bool = False` switch separating optimistic MVCC from pessimistic Strict 2PL.

---

## 7. Rubric Coverage Matrix (100 Base Marks)

| Milestone | Rubric Criterion | Marks | Implementation Evidence | Test / Benchmark Evidence |
| --- | --- | ---: | --- | --- |
| **M1 (15)** | Custom persistent storage | 5 | `mediadb/storage.py` (`PageFile`, `RowStore`) | `tests/test_storage.py::test_restart_preserves_rows_and_rids` |
| **M1** | Buffer pool (LRU & FIFO) | 3 | `mediadb/storage.py` (`BufferPool`) | `test_lru_vs_fifo_eviction`, `hit_ratio` (LRU `0.468` vs FIFO `0.446`) |
| **M1** | Row & column layouts | 3 | `RowStore`, `ColumnStore` | `test_column_projection_restart`, `m1_column_scan` `1.820 ms` vs row `2.935 ms` |
| **M1** | Testing & measurements | 4 | `scripts/benchmark.py` (`m1_*`) | `summary.json` incl. `hit_ratio`, `disk_reads`, `evictions` |
| **M2 (15)** | B+ Tree eq/range on storage | 5 | `mediadb/indexes.py` (`BPlusTree`) | `test_bplus_multi_level_random_keys`, `test_integration.py` |
| **M2** | LSM Tree write-oriented index | 4 | `mediadb/indexes.py` (`LSMTree`) | `test_lsm_flush_compaction_and_restart`, `index_bytes=9,382 B` |
| **M2** | Workload-based choice | 2 | `choose_index(read_fraction >= 0.60)` | `test_automatic_index_selection` |
| **M2** | Object storage & encryption hook | 1 | `mediadb/objects.py` (`ObjectStore`, `Codec`) | `test_object_store_and_codec_hook` |
| **M2** | Correctness & perf vs full scan | 3 | `m2_*` read & write-heavy | `0.632 ms` indexed vs `96.799 ms` scan; `m2_*_write_heavy_200ops` |
| **M3 (20)** | Safe query / ORM interface | 3 | `MediaSession`, `parse_safe_select` | `test_orm_safe_queries_and_roles`, `test_safe_sql_rejects_injection_payloads` |
| **M3** | Vectorized SELECT | 4 | `VectorScan`, `VectorFilter`, `VectorProject` | `test_vectorized_matches_volcano_row_execution` |
| **M3** | ≥ 2 Join algorithms compared | 6 | `nested_loop_join`, `hash_join`, `sort_merge_join` | `test_all_three_joins_agree_including_duplicates`, `m3_join_*` |
| **M3** | Cost-based optimizer & selection | 4 | `choose_scan_plan`, `choose_join_plan` | `test_cost_based_optimizer_and_plan_visualization`, `optimizer_comparison` |
| **M3** | Plan visualization | 1 | `format_plan()`, `db.explain_select()` | Verified in `test_e2e.py` & `run_all.py` demo |
| **M3** | TPC-H subset reproducible & timed | 2 | `TPCHDataset`, `run_tpch_q1/q3/q6` | Verified vs independent naive oracles in `test_query.py`, `m3_tpch_*` |
| **M4 (20)** | Transactions & MVCC | 7 | `MVCCStore` + `MediaDatabase.tx_*` | `test_mvcc_*`, `test_integrated_db_tx_commit_abort_recovery_and_restart` |
| **M4** | WAL & ARIES crash recovery | 5 | `WALRecoveryEngine`, `AuditLog` + `_materialize_records()` | `test_aries_*` + restart SQL/index verification |
| **M4** | Locks & deadlock detection | 4 | `LockManager`, `has_cycle`, `find_cycle` | `test_lock_manager_deadlock_victim_abort`, `m4_deadlock_detect_abort` |
| **M4** | Concurrency tests & timing | 4 | `m4_mvcc_4thread_100tx` | `1.781 ms`, `57,295.64 tx/s`, invariant preserved |
| **M5 (20)** | Sharding & replication | 4 | `RangePartitioner`, `HashPartitioner`, `ConsistentHashRing` | `test_sharding_strategies_and_replication_preference_list`, `17.35%` vs `79.90%` |
| **M5** | Raft consistency | 4 | `RaftCluster`, `RaftNode` | `test_raft_election_replication_failover_and_partition`, `277` failover ticks |
| **M5** | Distributed commit (2PC) | 4 | `TwoPhaseCommitCoordinator` + `MediaDBShardParticipant` | `test_two_phase_commit_and_crash_scenarios`, `test_real_mediadb_shard_2pc_commit_abort_crash_and_restart` |
| **M5** | Exact vector-search baseline | 4 | `VectorStore` (`cosine` & `euclidean`) | `test_exact_vector_search_baseline_and_persistence`, `qps=460.8` / `866.0` |
| **M5** | Failure & performance tests | 4 | `ShardedMediaCluster`, `m5_*` benchmarks | `test_sharded_media_cluster_replication_and_failover`, `m5_2pc_real_shard_tx` |
| **M6 (10)** | Integrated end-to-end system | 3 | `run_all.py`, `tests/test_e2e.py`, `MediaDatabase` | `test_full_pipeline_m1_through_m6` (restart + real shard 2PC) |
| **M6** | Reproducibility | 2 | `README.md`, `run_all.py`, `scripts/benchmark.py` | Clean single-command run, zero external deps |
| **M6** | Formal report | 3 | `docs/FINAL_REPORT.md` | This document with verified metrics & honest limits |
| **M6** | Final demonstration | 2 | `run_all.py`, `demo.py`, `docs/DISCUSSION_GUIDE_AR.md` | Interactive menu (M1–M6 + Bonus + Run All) verified |
| **Bonus (+2)** | Embeddings & ANN index (`IVF`) | +1 | `mediadb/ann.py` (`embed_record`, `IVFIndex`) | `test_embedding_pipeline_provenance_and_determinism`, `test_ivf_recall_persistence_and_updates` |
| **Bonus (+2)** | Hybrid search & Recall@k eval | +1 | `db.hybrid_search()`, `scripts/benchmark.py` (`m7_*`) | `test_hybrid_search_filters_and_matches_exact`, `Recall@10=0.95` @ `nprobe=2` (**~3.2× faster** than exact) |

---

## 8. Actual Individual Contributions

Recorded from the repository's Git commit history (`git log --format="%h %an <%ae> %ad %s"`):

- **Mohamed Abdelwahab (`Mohamed-Abdelwahab11`, `mohamedabdelwahablink1@gmail.com`)** — sole repository author recorded in Git:
  - Commit `35a3897` (Nov 21, 2026): Initial M1–M2 prototype (`mediadb/storage.py`, `mediadb/indexes.py`, `mediadb/objects.py`, `mediadb/database.py`, `mediadb/__main__.py`, tests, initial benchmarks, docs).
  - Branch `complete-m3-m6` (Dec 23, 2026): M3–M6 implementation (`mediadb/query.py`, `mediadb/transactions.py`, `mediadb/distributed.py`), MVCC/WAL/storage/index integration, real `MediaDatabase` shard 2PC integration, independent TPC-H verification, Bonus M7 (`mediadb/ann.py`, `tests/test_ann_bonus.py`), interactive `demo.py`, Arabic discussion guide (`docs/DISCUSSION_GUIDE_AR.md`), extended benchmark metrics, `run_all.py`, and this report.
  - *Note for team submission:* If additional team members contributed outside Git, append their names and verified module responsibilities here before final submission.

---

## 9. References

- CSAI 302 Official Course Project Brief (Fall 2026), Zewail City University of Science and Technology.
- CSAI 302 Course Repository (`https://github.com/7ossam-amir/csai302-course`): Labs 2–9.
- Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Raft)*.
- Mohan et al. (1992), *ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks*.

---

## 10. Reproducibility Appendix

```bash
python3 run_all.py
python3 demo.py                    # interactive menu (M1-M6, Bonus, Run All)
python3 demo.py --choice all       # non-interactive walkthrough of every section
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py --records 600 --runs 5 --out results
python3 -m mediadb --db demo_database demo
```
