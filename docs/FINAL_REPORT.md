# MediaDB Engine — Final Technical Project Report

**Course:** CSAI 302 — Advanced Database Systems (Fall 2026)  
**Project:** Custom Integrated DBMS (Milestones M1–M6, Mandatory Base Scope — 100 Marks)  
**Runtime:** Python 3.14.7 (compatible with Python ≥ 3.10), **zero external dependencies** (standard library only)  
**Single-Command Reproduction:** `python3 run_all.py` (or `python run_all.py`)

---

## 1. Abstract, Objectives & Scope

**MediaDB Engine** is a custom database management system built incrementally across all six mandatory CSAI 302 milestones on a synthetic media-asset metadata workload (`media_id`, `title`, `media_type`, `category`, `creator`, `size_bytes`, `duration_seconds`, `created_at`). It does **not** wrap SQLite, PostgreSQL, MySQL, MongoDB, or any other ready-made database engine.

### Objectives & Implementation Boundaries
- **Storage & Indexing (M1–M2):** Preserve the existing 4 KiB persistent page format (`MDP1`), FIFO/LRU buffer pool, row/column physical layouts, B+ Tree, LSM Tree, workload selection rule, and content-addressed object store with pluggable codec hook.
- **Query Processing (M3):** Safe parameterized SQL-like parser and ORM API with role-based permissions, Volcano row-at-a-time and vectorized batch operators, three inner equijoin algorithms (`nested_loop`, `hash`, `sort_merge`), cost-based optimizer (Lab 6 MCV/residual selectivity model), ASCII plan visualization, and a declared deterministic TPC-H subset (`Q1`, `Q3`, `Q6`).
- **Transactions & Recovery (M4):** Thread-safe MVCC supporting `READ_COMMITTED`, `REPEATABLE_READ` (Snapshot Isolation + first-committer-wins), and `SERIALIZABLE` (read-set validation against write skew); Strict 2PL `LockManager` (S/X locks) with DFS wait-for-graph cycle detection and youngest-victim abort; file-backed durable WAL (`wal.jsonl`) + hash-chained SHA-256 `AuditLog` + steal/no-force **ARIES** recovery (`Analysis`, `Redo`, `Undo` with `CLR`s and fuzzy checkpoints).
- **Distributed Layer (M5):** Range, hash, and consistent-hash sharding with virtual nodes and clockwise replica preference lists; deterministic **Raft** consensus (leader election, heartbeats, log matching, majority commit, no-op entry, leader-lease linearizable reads, partition/heal); **Two-Phase Commit (2PC)** with presumed abort and crash recovery; persistent fixed-dimensional **exact top-k vector-search baseline** (`cosine` and `euclidean`), verified against brute-force scan; and `ShardedMediaCluster` uniting real `MediaDatabase` shards on disk.
- **Integration (M6):** Single end-to-end test (`tests/test_e2e.py`), single runner (`run_all.py`), reproducible benchmarks (`results/`), and this formal report.
- **Explicitly Excluded:** Frontend UI, external DBMS libraries, and the optional M7 bonus (ANN/HNSW/IVF/embeddings).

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
        - VectorScan/Filter/Project     - MVCC (RC / RR / SER)
        - NLJ / Hash / Sort-Merge       - Strict 2PL LockManager + WFG
        - Cost-Based Optimizer (MCV)    - Steal/No-Force WAL (wal.jsonl)
        - ASCII Plan + TPC-H Q1/Q3/Q6   - ARIES + CLR + AuditLog (SHA-256)
                     |                         |
        M2 Secondary Indexes & Objects  M1 Persistent Storage Engine
        - B+ Tree (eq + range)          - RowStore (4 KiB MDP1 pages)
        - LSM Tree (durable SST runs)   - ColumnStore (per-col .pages)
        - Workload Rule (>=60% -> B+)   - BufferPool (FIFO / LRU)
        - ObjectStore + Codec Hook
                                  |
                  M5 Distributed Layer (`ShardedMediaCluster`)
                  - ConsistentHashRing (vnodes + N-way replicas)
                  - RaftCluster (election, log matching, leases)
                  - TwoPhaseCommitCoordinator (presumed abort)
                  - VectorStore (exact top-k cosine / euclidean)
```

### Key Design Decisions & Alternatives Considered
1. **Pure Python stdlib vs. SQLAlchemy/NumPy:** Staying dependency-free guarantees `run_all.py` runs identically on any Python ≥ 3.10 environment while implementing the exact course algorithms from Labs 5–9. The trade-off (detailed in Section 5) is visible in vectorized batch execution overhead compared to C/SIMD NumPy.
2. **In-memory B+ Tree rebuilt on startup vs. paged B+ Tree:** Preserves existing M2 simplicity and fast lookups while LSM Tree writes durable sorted SSTable runs to disk.
3. **Optimistic Snapshot Isolation + 2PL LockManager:** Implementing both matches Lab 7 directly — MVCC provides non-blocking snapshot reads and conflict detection (`first-committer-wins` / read-set check), while `LockManager` demonstrates explicit S/X locking and DFS wait-for-graph deadlock resolution.
4. **Steal / No-Force WAL with JSONL persistence:** Makes WAL logs human-inspectable during the discussion while enforcing both WAL rules (`flushed_lsn >= page_lsn` before page flush; `COMMIT` forced via `fsync` before returning).

---

## 3. Implementation Narrative by Milestone

| Milestone | Module(s) | Core Data Structures & Algorithms |
| --- | --- | --- |
| **M1 Storage** | `mediadb/storage.py` | Fixed 4 KiB `PageFile` (`MDP1` magic + count + length-prefixed JSON records), `RecordID(page, slot)`, `BufferPool` (`OrderedDict` FIFO/LRU + dirty write-back + I/O counters), `RowStore`, `ColumnStore`. |
| **M2 Indexing & Objects** | `mediadb/indexes.py`, `mediadb/objects.py` | `BPlusTree` (internal/leaf splitting, linked leaves, duplicate postings, inclusive range), `LSMTree` (memtable → atomic SSTable JSON runs + merge compaction), `choose_index(read_fraction >= 0.60)`, SHA-256 `ObjectStore` with `Codec` hook (`IdentityCodec` default). |
| **M3 Query Processing** | `mediadb/query.py` | `MediaAsset` ORM + `MediaSession` role auth (`viewer`/`analyst`/`admin`), `parse_safe_select` + `bind_params` (rejects `;`, `--`, `/* */`, unknown columns), Volcano (`Scan`/`Filter`/`Project`) and batch (`VectorScan`/`VectorFilter`/`VectorProject`), `nested_loop_join`, `hash_join`, `sort_merge_join`, Lab 6 `choose_scan_plan` & `choose_join_plan`, `format_plan` ASCII tree, `TPCHDataset` (`Q1`, `Q3`, `Q6`). |
| **M4 Transactions & Recovery** | `mediadb/transactions.py` | `MVCCStore` (immutable `Version` lists, tombstones, `READ_COMMITTED`/`REPEATABLE_READ`/`SERIALIZABLE`), `LockManager` (S/X locks, `threading.Condition`, DFS `find_cycle`, youngest-victim abort), `WALRecoveryEngine` (`wal.jsonl`, `pages.json`, `master.json`, `audit.jsonl`, fuzzy checkpoints, `SimulatedCrash`, ARIES Analysis/Redo/Undo + CLRs + `undo_limit`). |
| **M5 Distributed Layer** | `mediadb/distributed.py` | `RangePartitioner`, `HashPartitioner`, `ConsistentHashRing` (BLAKE2b 64-bit, vnodes, `preference_list`), `RaftCluster`/`RaftNode` (terms, RequestVote log up-to-date rule, AppendEntries, conflict truncation, majority commit + no-op, leader leases, partition/heal), `TwoPhaseCommitCoordinator`/`Participant` (presumed abort, crash/restart replay), `VectorStore` (persistent exact top-k `cosine` & `euclidean`), `ShardedMediaCluster`. |
| **M6 Integration** | `mediadb/database.py`, `run_all.py`, `tests/test_e2e.py`, `scripts/benchmark.py` | Unified `MediaDatabase` hooks (`query_safe`, `explain_select`, `session`, `open_tx_layer`), automated E2E verification, 5-run benchmark harness exporting CSV/JSON/SVG. |

---

## 4. Experimental Method

- **Hardware & OS:** macOS (`Darwin 24.5.0`), Apple Silicon (`arm64`), Python `3.14.7`.
- **Configuration:** Deterministic seed `302`, `records = 600`, `measured_runs = 5` (after warm-up/correctness assertions), `cache_pages = 8`, TPC-H synthetic subset `250 orders / 750 lineitems`, vector dimension `16`, concurrency `4 threads × 25 transfers = 100 tx`.
- **Metrics:** Wall-clock time (`mean_ms`, `median_ms`, `p95_ms`, `min_ms`, `max_ms`, `stdev_ms`), buffer hit/miss stats, key movement fraction, and exact correctness assertions before timing.
- **Exact Command:** `python3 scripts/benchmark.py --records 600 --runs 5 --out results` (invoked automatically by `python3 run_all.py`).

Raw trial records are exported in [results/raw_trials.csv](../results/raw_trials.csv), aggregate metadata in [results/summary.json](../results/summary.json), and the labeled plot in [results/benchmark_chart.svg](../results/benchmark_chart.svg).

---

## 5. Measured Results

![MediaDB M1-M6 benchmark chart](../results/benchmark_chart.svg)

| Milestone | Experiment | Mean (ms) | Median (ms) | p95 (ms) | Stdev (ms) | Key Finding |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| M1 | `m1_cache_FIFO` | 3.4854 | 3.4730 | 3.6783 | 0.1828 | Baseline eviction on 85/15 hot-set stream |
| M1 | `m1_cache_LRU` | 3.1505 | 3.1583 | 3.3555 | 0.2228 | ~9.6% faster than FIFO on skewed access |
| M1 | `m1_row_scan_media_type` | 3.7115 | 3.1705 | 5.2561 | 1.0602 | Single page file; fewer OS calls at small N |
| M1 | `m1_column_scan_media_type` | 10.6741 | 7.9279 | 30.1582 | 11.6375 | Per-cell JSON `{"v": ...}` wrapper overhead |
| M2 | `m2_index_equality_40q` | 0.6105 | 0.6032 | 0.6447 | 0.0193 | **~154.5× faster** than full scan |
| M2 | `m2_scan_equality_40q` | 94.3321 | 94.2782 | 94.6750 | 0.2276 | Scans all pages per equality lookup |
| M2 | `m2_bplus_build` | 0.7246 | 0.6872 | 0.8748 | 0.0844 | In-memory tree build (no disk SST sync) |
| M2 | `m2_lsm_build` | 7.0813 | 7.0243 | 7.3472 | 0.1878 | Includes durable SSTable writes & compaction |
| M2 | `m2_bplus_lookup_100q` | 0.0654 | 0.0636 | 0.0734 | 0.0045 | Direct memory leaf traversal |
| M2 | `m2_lsm_lookup_100q` | 69.4623 | 69.1378 | 71.0238 | 0.9506 | Reads multiple JSON SST runs per lookup |
| M3 | `m3_volcano_select` | 0.1177 | 0.1182 | 0.1202 | 0.0023 | Low per-call overhead in pure Python |
| M3 | `m3_vectorized_select` | 0.1646 | 0.1630 | 0.1708 | 0.0038 | Batch slicing overhead without SIMD |
| M3 | `m3_join_nested_loop` | 3.7325 | 3.7036 | 3.8480 | 0.0646 | $O(\|L\|\cdot\|R\|)$ at 300×300 |
| M3 | `m3_join_hash` | 0.7386 | 0.7420 | 0.7430 | 0.0053 | **~5.1× faster** than nested loop |
| M3 | `m3_join_sort_merge` | 0.8883 | 0.8865 | 0.9192 | 0.0199 | **~4.2× faster** than nested loop |
| M3 | `m3_tpch_q1` | 0.7809 | 0.7749 | 0.8024 | 0.0127 | Vectorized pricing summary (750 lineitems) |
| M3 | `m3_tpch_q3_hash` | 0.1262 | 0.1249 | 0.1301 | 0.0023 | 3-way hash join (customer ⋈ orders ⋈ lineitem) |
| M3 | `m3_tpch_q6` | 0.2664 | 0.2647 | 0.2752 | 0.0050 | Vectorized range/discount filter |
| M4 | `m4_mvcc_4thread_100tx` | 1.5368 | 1.4779 | 1.7064 | 0.1012 | ~65,000 tx/s; invariant total=2000 preserved |
| M4 | `m4_aries_recovery_30tx` | 0.2127 | 0.2078 | 0.2408 | 0.0170 | Full Analysis + Redo + Undo/CLR recovery |
| M5 | `m5_cluster_1shard_60ins` | 11.0005 | 10.9481 | 11.4637 | 0.2736 | Single shard, RF=1 baseline |
| M5 | `m5_cluster_3shard_60ins` | 20.0642 | 19.6452 | 22.4232 | 1.3951 | RF=2 replication + Raft commit overhead (~1.82×) |
| M5 | `m5_vector_exact_cosine_10q` | 20.7174 | 20.6994 | 20.9151 | 0.1219 | Exact scan (600×16-d); norm computation cost |
| M5 | `m5_vector_exact_euclidean_10q` | 10.9687 | 10.9462 | 11.0786 | 0.0665 | Exact scan (600×16-d); ~1.89× faster than cosine |

**Sharding rebalance measurement (2,000 keys, 4 → 5 shards):**
- Consistent Hashing (`ConsistentHashRing`): **17.35%** of keys moved (close to theoretical 20%).
- Naive Hash Modulo (`HashPartitioner`): **79.90%** of keys moved.

### Automated Correctness & Failure Tests
`python3 -m unittest discover -s tests -v`: **33 / 33 tests passing** in ~0.16 s (covering M1 storage/buffer/column, M2 B+/LSM/auto-selection/object-codec, M3 ORM/injection/vectorized/joins/optimizer/TPC-H, M4 MVCC isolation/first-committer-wins/write-skew/deadlocks/concurrent threads/ARIES double-crash recovery/persistence, M5 sharding/Raft partition+failover/2PC crashes/exact vector brute-force match/cluster failover, and M6 end-to-end integration).

---

## 6. Discussion, Trade-offs & Bugs Fixed During Implementation

- **Honest pure-Python trade-offs:**
  - `m3_vectorized_select` (0.165 ms) was slightly slower than `m3_volcano_select` (0.118 ms) because pure Python lacks SIMD instructions and pays extra list-allocation cost per batch; vectorized execution shines with native array libraries (NumPy/C++), as noted in Lab 5.
  - `m1_column_scan_media_type` (10.674 ms, high variance on trial 1) was slower than `m1_row_scan_media_type` (3.712 ms) because each column value is stored as JSON `{"v": ...}` in a separate page file; binary fixed-width columns would reverse this ratio on wide analytical tables.
  - `m2_lsm_build` (7.081 ms) vs `m2_bplus_build` (0.725 ms) is **not** durability-equivalent: LSM flushes JSON SSTables to disk while B+ Tree stays in memory.
- **Bugs caught & fixed by automated testing:**
  1. `WALRecoveryEngine.recover()` initially attempted to call `flush_all_pages()` while `self.crashed` was still `True`, raising a guard error. Fixed by clearing `self.crashed = False` right after marking `report.complete` before flushing recovered pages to disk.
  2. `TPCHDataset.generate()` wrapped `ship_month` across year boundaries using modulo arithmetic, occasionally generating `l_shipdate < o_orderdate`. Replaced with `datetime.date + datetime.timedelta(days=rng.randint(1, 90))` so shipping dates are always valid.
  3. Optimizer verification in E2E confirmed a real insight: for only 40 rows (2 pages), `SeqScan` (cost `2.40`) beats `IndexScan` (cost `4.51`); scaling the test table to 150 rows flips the optimal plan to `IndexScan`.

---

## 7. Limitations & Future Work

- **Durability gap in B+ Tree:** B+ Tree nodes remain in memory and are reconstructed on startup from durable M1 pages.
- **No dynamic schema DDL or multi-table SQL parser:** Joins and aggregations are exposed via Python APIs (`hash_join`, `sort_merge_join`, `run_tpch_*`) rather than arbitrary SQL text parsing.
- **Single-process simulation for Raft/2PC networking:** `RaftCluster` and `TwoPhaseCommitCoordinator` run deterministic in-process message passing rather than TCP sockets; `ShardedMediaCluster` uses real separate on-disk `MediaDatabase` directories.
- **Optional M7 bonus not implemented:** Per project scope, only the mandatory M5 exact top-k vector baseline is included (no HNSW/IVF/embedding model).
- **Default `IdentityCodec`:** Object store provides the codec/encryption hook only; production deployments should plug in authenticated encryption (e.g., AES-GCM).

---

## 8. Rubric Coverage Matrix (100 Base Marks)

| Milestone | Rubric Criterion | Marks | Implementation Evidence | Test / Benchmark Evidence |
| --- | --- | ---: | --- | --- |
| **M1 (15)** | Custom persistent storage | 5 | `mediadb/storage.py` (`PageFile`, `RowStore`) | `tests/test_storage.py::test_restart_preserves_rows_and_rids` |
| **M1** | Buffer pool (LRU & FIFO) | 3 | `mediadb/storage.py` (`BufferPool`) | `tests/test_storage.py::test_lru_vs_fifo_eviction`, `test_dirty_page_flush` |
| **M1** | Row & column layouts | 3 | `mediadb/storage.py` (`RowStore`, `ColumnStore`) | `tests/test_storage.py::test_column_projection_restart` |
| **M1** | Testing & measurements | 4 | `scripts/benchmark.py` (`m1_*`) | `results/summary.json`, `results/raw_trials.csv`, `results/benchmark_chart.svg` |
| **M2 (15)** | B+ Tree eq/range on storage | 5 | `mediadb/indexes.py` (`BPlusTree`), `database.py` | `tests/test_indexes.py::test_bplus_multi_level_random_keys`, `test_integration.py` |
| **M2** | LSM Tree write-oriented index | 4 | `mediadb/indexes.py` (`LSMTree`) | `tests/test_indexes.py::test_lsm_flush_compaction_and_restart` |
| **M2** | Workload-based choice | 2 | `choose_index(read_fraction >= 0.60)` | `tests/test_indexes.py::test_automatic_index_selection` |
| **M2** | Object storage & encryption hook | 1 | `mediadb/objects.py` (`ObjectStore`, `Codec`) | `tests/test_integration.py::test_object_store_and_codec_hook` |
| **M2** | Correctness & perf vs full scan | 3 | `scripts/benchmark.py` (`m2_*`) | 0.611 ms indexed vs 94.332 ms full scan (~154× speedup) |
| **M3 (20)** | Safe query / ORM interface | 3 | `mediadb/query.py` (`MediaSession`, `parse_safe_select`) | `tests/test_query.py::test_orm_safe_queries_and_roles`, `test_safe_sql_rejects_injection_payloads` |
| **M3** | Vectorized SELECT | 4 | `VectorScan`, `VectorFilter`, `VectorProject` | `tests/test_query.py::test_vectorized_matches_volcano_row_execution` |
| **M3** | ≥ 2 Join algorithms compared | 6 | `nested_loop_join`, `hash_join`, `sort_merge_join` | `tests/test_query.py::test_all_three_joins_agree_including_duplicates`, `m3_join_*` |
| **M3** | Cost-based optimizer & selection | 4 | `choose_scan_plan`, `choose_join_plan` | `tests/test_query.py::test_cost_based_optimizer_and_plan_visualization` |
| **M3** | Plan visualization | 1 | `format_plan()`, `db.explain_select()` | Printed in `python3 run_all.py` demo & verified in `test_e2e.py` |
| **M3** | TPC-H subset reproducible & timed | 2 | `TPCHDataset`, `run_tpch_q1/q3/q6` | `tests/test_query.py::test_tpch_subset_reproducible_and_consistent`, `m3_tpch_*` |
| **M4 (20)** | Transactions & MVCC | 7 | `MVCCStore` (`READ_COMMITTED`/`REPEATABLE_READ`/`SERIALIZABLE`) | `tests/test_transactions.py::test_mvcc_*` |
| **M4** | WAL & ARIES crash recovery | 5 | `WALRecoveryEngine`, `AuditLog` (`wal.jsonl`) | `tests/test_transactions.py::test_aries_*` (incl. crash during recovery) |
| **M4** | Locks & deadlock detection | 4 | `LockManager`, `has_cycle`, `find_cycle` | `tests/test_transactions.py::test_lock_manager_deadlock_victim_abort` |
| **M4** | Concurrency tests & timing | 4 | `scripts/benchmark.py` (`m4_*`) | `test_concurrent_mvcc_updates_preserve_total`, 1.537 ms (4 threads, 100 tx) |
| **M5 (20)** | Sharding & replication | 4 | `RangePartitioner`, `HashPartitioner`, `ConsistentHashRing` | `tests/test_distributed.py::test_sharding_strategies_and_replication_preference_list` |
| **M5** | Raft consistency | 4 | `RaftCluster`, `RaftNode` | `tests/test_distributed.py::test_raft_election_replication_failover_and_partition` |
| **M5** | Distributed commit (2PC) | 4 | `TwoPhaseCommitCoordinator`, `Participant` | `tests/test_distributed.py::test_two_phase_commit_and_crash_scenarios` |
| **M5** | Exact vector-search baseline | 4 | `VectorStore` (`cosine` & `euclidean`) | `tests/test_distributed.py::test_exact_vector_search_baseline_and_persistence` |
| **M5** | Failure & performance tests | 4 | `ShardedMediaCluster`, `m5_*` benchmarks | `test_sharded_media_cluster_replication_and_failover`, `results/summary.json` |
| **M6 (10)** | Integrated end-to-end system | 3 | `run_all.py`, `tests/test_e2e.py`, `MediaDatabase` | `tests/test_e2e.py::test_full_pipeline_m1_through_m6` |
| **M6** | Reproducibility | 2 | `README.md`, `run_all.py`, `scripts/benchmark.py` | Clean single-command execution, zero external deps |
| **M6** | Formal report | 3 | `docs/FINAL_REPORT.md` | This document with measured results & analysis |
| **M6** | Final demonstration guide | 2 | `run_all.py` demo output + discussion guide | Verified live output across M1–M6 |

---

## 9. Team Contributions & References

- **Team / Author:** Mohamed Abdelwahab (`Mohamed-Abdelwahab11`) — full design, implementation, testing, benchmarking, and documentation of MediaDB Engine (M1–M6).
- **References:**
  - CSAI 302 Official Course Project Brief (Fall 2026), Zewail City University of Science and Technology.
  - CSAI 302 Course Repository (`https://github.com/7ossam-amir/csai302-course`): Labs 2–9 (`replacers.py`, `executors.py`, `orm_demo.py`, `optimizer.py`, `mvcc.py`, `deadlock_demo.py`, `aries.py`, `partitioning.py`, `raft.py`, `two_phase_commit.py`, `vector_search.py`).
  - Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Raft)*.
  - Mohan et al. (1992), *ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks*.

---

## 10. Reproducibility Appendix

```bash
# Run everything (33 tests + 5-run M1-M6 benchmarks + integrated E2E demo)
python3 run_all.py

# Run tests only
python3 -m unittest discover -s tests -v

# Run benchmarks only (custom scale)
python3 scripts/benchmark.py --records 600 --runs 5 --out results

# Run CLI demo for M1+M2 persistence
python3 -m mediadb --db demo_database demo
python3 -m mediadb --db demo_database query "SELECT * FROM media WHERE media_id = M002"
```

Generated artifacts:
- `results/summary.json` — machine metadata, configuration, and aggregate stats
- `results/raw_trials.csv` — all 120 individual benchmark trial rows
- `results/benchmark_chart.svg` — labeled SVG bar chart of actual mean/p95 timings
