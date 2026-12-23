"""Integration boundary between persistent page storage and secondary indexes."""
from __future__ import annotations

import json
import shlex
import shutil
from pathlib import Path
from .indexes import BPlusTree, LSMTree, choose_index
from .objects import ObjectStore
from .storage import ColumnStore, RowStore

# A synthetic media domain is a workload only; no external DBMS underneath.
SCHEMA = {
    "media_id": str,
    "title": str,
    "media_type": str,
    "category": str,
    "creator": str,
    "size_bytes": int,
    "duration_seconds": float,
    "created_at": str,
}


class MediaDatabase:
    def __init__(self, directory: str | Path, cache_pages: int = 8, policy: str = "LRU", lsm_threshold: int = 32):
        self.root = Path(directory)
        self.root.mkdir(parents=True, exist_ok=True)
        self.meta_path = self.root / "metadata.json"
        self.metadata = {"schema_version": 1, "indexes": {}}
        if self.meta_path.exists():
            self.metadata = json.loads(self.meta_path.read_text(encoding="utf-8"))
        self._cache_pages = cache_pages
        self._policy = policy
        self.rows = RowStore(self.root / "row_store.pages", capacity=cache_pages, policy=policy)
        self.columns = ColumnStore(self.root / "column_store", list(SCHEMA), capacity=cache_pages, policy=policy)
        self.objects = ObjectStore(self.root / "objects")
        self.lsm_threshold = lsm_threshold
        self.indexes: dict[str, BPlusTree | LSMTree] = {}
        self._tx_wal_map: dict[int, int] = {}
        self._tx_meta: dict[int, dict] = {}
        for field, kind in self.metadata["indexes"].items():
            if kind == "bplus":
                tree = BPlusTree()
                for rid, row in self.rows.scan():
                    tree.insert(row[field], rid)
                self.indexes[field] = tree
            elif kind == "lsm":
                self.indexes[field] = LSMTree(self.root / "indexes" / field, threshold=lsm_threshold)
            else:
                raise ValueError("unrecognized index kind")

    def _write_metadata(self):
        temporary = self.meta_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.metadata, indent=2), encoding="utf-8")
        temporary.replace(self.meta_path)

    @staticmethod
    def _validate_row(row: dict) -> None:
        if set(row) != set(SCHEMA):
            raise ValueError(f"expected exactly these fields: {list(SCHEMA)}")
        for col, dtype in SCHEMA.items():
            if isinstance(row[col], bool) or not isinstance(row[col], dtype):
                raise TypeError(f"{col} must be {dtype.__name__}")

    def insert(self, row: dict) -> dict:
        self._validate_row(row)
        rid = self.rows.insert(row)
        self.columns.insert(row)
        for field, index in self.indexes.items():
            index.insert(row[field], rid)
        return {"page": rid.page, "slot": rid.slot}

    def create_index(self, field: str, kind: str = "auto", read_fraction: float = 0.8) -> str:
        if field not in SCHEMA:
            raise KeyError(f"unknown field {field}")
        if field in self.indexes:
            raise ValueError("field already indexed")
        if kind == "auto":
            kind = choose_index(read_fraction)
        if kind not in {"bplus", "lsm"}:
            raise ValueError("expected bplus/lsm/auto")
        index = (BPlusTree() if kind == "bplus" else
                 LSMTree(self.root / "indexes" / field, threshold=self.lsm_threshold))
        for rid, row in self.rows.scan():
            index.insert(row[field], rid)
        if isinstance(index, LSMTree):
            index.flush()
        self.indexes[field] = index
        self.metadata["indexes"][field] = kind
        self._write_metadata()
        return kind

    def select(self, field: str, value, use_index: bool = True) -> list[dict]:
        if field not in SCHEMA:
            raise KeyError(field)
        if use_index and field in self.indexes:
            return [self.rows.get(rid) for rid in self.indexes[field].lookup(value)]
        return [row for _, row in self.rows.scan() if row[field] == value]

    def select_range(self, field: str, low, high, use_index: bool = True) -> list[dict]:
        if field not in SCHEMA:
            raise KeyError(field)
        if use_index and field in self.indexes:
            return [self.rows.get(rid) for rid in self.indexes[field].range(low, high)]
        return [row for _, row in self.rows.scan() if low <= row[field] <= high]

    @staticmethod
    def _literal(field: str, text: str):
        dtype = SCHEMA[field]
        return dtype(text)

    def sql(self, statement: str) -> list[dict]:
        """Safe deliberately restricted SQL-like syntax (no dynamic eval/SQL engine).

        SELECT * FROM media WHERE category = 'music'
        SELECT * FROM media WHERE size_bytes BETWEEN 500 AND 2000
        """
        tokens = shlex.split(statement.strip().rstrip(";"))
        if len(tokens) not in (8, 10) or [t.upper() for t in tokens[:5]] != ["SELECT", "*", "FROM", "MEDIA", "WHERE"]:
            raise ValueError("supported form: SELECT * FROM media WHERE field = value | BETWEEN low AND high")
        field = tokens[5]
        if field not in SCHEMA:
            raise ValueError(f"unknown field: {field}")
        if len(tokens) == 8 and tokens[6] == "=":
            return self.select(field, self._literal(field, tokens[7]))
        if len(tokens) == 10 and tokens[6].upper() == "BETWEEN" and tokens[8].upper() == "AND":
            return self.select_range(field, self._literal(field, tokens[7]), self._literal(field, tokens[9]))
        raise ValueError("invalid SQL-like command")

    # ------------------------------------------------------------------
    # M3-M4 integration hooks on the same MediaDatabase instance
    # ------------------------------------------------------------------

    def query_safe(self, statement: str, params: dict | None = None, *, vectorized: bool = False) -> list[dict]:
        """Execute a safe parameterized SELECT query using MediaDB's storage/indexes/vectorized engine."""
        from .query import MediaAsset, MediaSession, bind_params, parse_safe_select

        parsed = parse_safe_select(statement, SCHEMA)
        filters = bind_params(parsed["filters"], params)
        sess = MediaSession(self, role="admin")
        return sess.query(MediaAsset, *filters, columns=parsed["columns"], use_vectorized=vectorized)

    def explain_select(self, field: str, op: str, value, upper=None) -> str:
        """Build real table stats from stored rows and return an ASCII cost-based query plan."""
        from .query import Predicate, choose_scan_plan, collect_table_stats, format_plan

        rows = [row for _, row in self.rows.scan()]
        stats = collect_table_stats(rows, self.rows.page_file.page_count, self.indexes.keys(), table_name="media")
        plan = choose_scan_plan(stats, Predicate(field, op, value, upper))
        return format_plan(plan)

    def session(self, role: str = "admin"):
        """Return an ORM MediaSession bound to this database instance."""
        from .query import MediaSession

        return MediaSession(self, role=role)

    def open_tx_layer(self):
        """Return (MVCCStore, LockManager, WALRecoveryEngine) rooted in this database directory."""
        from .transactions import LockManager, MVCCStore, WALRecoveryEngine

        if not hasattr(self, "_tx_layer"):
            initial = {row["media_id"]: row for _, row in self.rows.scan()}
            self._tx_layer = (
                MVCCStore(initial),
                LockManager(),
                WALRecoveryEngine(initial, directory=self.root / "tx_wal"),
            )
        return self._tx_layer

    def _materialize_records(self, records_by_id: dict[str, dict]) -> None:
        """Atomically persist committed/recovered logical state to RowStore, ColumnStore & Indexes."""
        ordered = [records_by_id[k] for k in sorted(records_by_id)]

        # 1. Rebuild RowStore via temp page file and atomic replace.
        tmp_row_path = self.root / "row_store.pages.tmp"
        if tmp_row_path.exists():
            tmp_row_path.unlink()
        new_rows = RowStore(tmp_row_path, capacity=self._cache_pages, policy=self._policy)
        for row in ordered:
            new_rows.insert(row)
        new_rows.close()
        self.rows.close()
        tmp_row_path.replace(self.root / "row_store.pages")
        self.rows = RowStore(self.root / "row_store.pages", capacity=self._cache_pages, policy=self._policy)

        # 2. Rebuild ColumnStore via temp directory and swap.
        col_dir = self.root / "column_store"
        tmp_col_dir = self.root / "column_store.tmp"
        if tmp_col_dir.exists():
            shutil.rmtree(tmp_col_dir)
        new_cols = ColumnStore(tmp_col_dir, list(SCHEMA), capacity=self._cache_pages, policy=self._policy)
        for row in ordered:
            new_cols.insert(row)
        new_cols.close()
        self.columns.close()
        if col_dir.exists():
            shutil.rmtree(col_dir)
        tmp_col_dir.replace(col_dir)
        self.columns = ColumnStore(col_dir, list(SCHEMA), capacity=self._cache_pages, policy=self._policy)

        # 3. Rebuild all registered B+ Tree and LSM Tree indexes so no stale RIDs remain.
        new_indexes: dict[str, BPlusTree | LSMTree] = {}
        for field, kind in self.metadata["indexes"].items():
            if kind == "bplus":
                idx: BPlusTree | LSMTree = BPlusTree()
                for rid, row in self.rows.scan():
                    idx.insert(row[field], rid)
                new_indexes[field] = idx
            elif kind == "lsm":
                idx_dir = self.root / "indexes" / field
                if idx_dir.exists():
                    shutil.rmtree(idx_dir)
                idx = LSMTree(idx_dir, threshold=self.lsm_threshold)
                for rid, row in self.rows.scan():
                    idx.insert(row[field], rid)
                idx.flush()
                new_indexes[field] = idx
        self.indexes = new_indexes
        # 4. Keep optional Bonus IVF vector index synchronized if present on disk.
        ivf_path = self.root / "ivf_index.json"
        if hasattr(self, "_ivf") or ivf_path.exists():
            dim = self._ivf.dim if hasattr(self, "_ivf") else 32
            nlist = self._ivf.nlist if hasattr(self, "_ivf") else 8
            self.build_ivf_index(dim=dim, nlist=nlist)

    def build_ivf_index(self, dim: int = 32, nlist: int = 8, seed: int = 302):
        """Bonus (M7): Embed stored records and persist an IVF ANN index on disk."""
        from .ann import IVFIndex, embed_record

        rows = [row for _, row in self.rows.scan()]
        vecs = {r["media_id"]: embed_record(r, dim=dim)["vector"] for r in rows}
        meta = {r["media_id"]: r for r in rows}
        self._ivf = IVFIndex(dim=dim, nlist=nlist, seed=seed).build(vecs, meta)
        self._ivf.save(self.root / "ivf_index.json")
        return self._ivf

    def hybrid_search(
        self,
        query_text: str,
        *,
        k: int = 5,
        nprobe: int = 4,
        filters: dict | None = None,
        min_size_bytes: int | None = None,
        exact: bool = False,
    ) -> list[dict]:
        """Bonus (M7): Hybrid structured-filter + semantic similarity search over stored rows."""
        from .ann import IVFIndex, embed_text

        ivf_path = self.root / "ivf_index.json"
        if not hasattr(self, "_ivf"):
            if ivf_path.exists():
                self._ivf = IVFIndex.load(ivf_path)
            else:
                self.build_ivf_index()
        qvec = embed_text(query_text, dim=self._ivf.dim)
        hits = self._ivf.hybrid_search(
            qvec, k=k, nprobe=nprobe, filters=filters, min_size_bytes=min_size_bytes, exact=exact
        )
        results = []
        for mid, score in hits:
            rows = self.select("media_id", mid, use_index=True)
            if rows:
                results.append({"score": round(score, 4), "record": rows[0]})
        return results

    def tx_begin(self, isolation: str = "REPEATABLE_READ", user: str = "app", *, locking: bool = False) -> int:
        """Start an integrated transaction across MVCC, WAL, and optional Strict 2PL LockManager.

        - locking=False (default): optimistic MVCC (first-committer-wins / serializable read-set).
        - locking=True: pessimistic Strict 2PL S/X locks with wait-for-graph deadlock detection.
        """
        mvcc, _, wal = self.open_tx_layer()
        tx_id = mvcc.begin(isolation)
        wal_tx_id = wal.begin(user=user)
        self._tx_wal_map[tx_id] = wal_tx_id
        self._tx_meta[tx_id] = {"user": user, "locking": locking}
        return tx_id

    def tx_read(self, tx_id: int, media_id: str) -> dict | None:
        mvcc, locks, _ = self.open_tx_layer()
        if self._tx_meta.get(tx_id, {}).get("locking"):
            locks.acquire(tx_id, media_id, "S")
        return mvcc.read(tx_id, media_id)

    def tx_write(self, tx_id: int, row: dict) -> None:
        self._validate_row(row)
        media_id = row["media_id"]
        mvcc, locks, wal = self.open_tx_layer()
        if self._tx_meta.get(tx_id, {}).get("locking"):
            locks.acquire(tx_id, media_id, "X")
        mvcc.write(tx_id, media_id, dict(row))
        wal.write(self._tx_wal_map[tx_id], media_id, dict(row))

    def tx_delete(self, tx_id: int, media_id: str) -> None:
        mvcc, locks, wal = self.open_tx_layer()
        if self._tx_meta.get(tx_id, {}).get("locking"):
            locks.acquire(tx_id, media_id, "X")
        mvcc.delete(tx_id, media_id)
        wal.write(self._tx_wal_map[tx_id], media_id, None)

    def tx_commit(self, tx_id: int) -> int:
        """Commit through MVCC + WAL and materialize into RowStore, ColumnStore, and all Indexes."""
        from .transactions import WriteConflict

        mvcc, locks, wal = self.open_tx_layer()
        wal_tx_id = self._tx_wal_map.get(tx_id)
        try:
            seq = mvcc.commit(tx_id)
        except WriteConflict:
            if wal_tx_id is not None and wal_tx_id in wal.transactions:
                wal.abort(wal_tx_id)
            self._tx_wal_map.pop(tx_id, None)
            self._tx_meta.pop(tx_id, None)
            locks.release_all(tx_id)
            raise
        if wal_tx_id is not None and wal_tx_id in wal.transactions:
            wal.commit(wal_tx_id)
            wal.flush_all_pages()
        self._tx_wal_map.pop(tx_id, None)
        self._tx_meta.pop(tx_id, None)
        locks.release_all(tx_id)
        self._materialize_records({k: v for k, v in mvcc.committed_snapshot().items() if isinstance(v, dict)})
        return seq

    def tx_abort(self, tx_id: int) -> None:
        mvcc, locks, wal = self.open_tx_layer()
        wal_tx_id = self._tx_wal_map.pop(tx_id, None)
        self._tx_meta.pop(tx_id, None)
        if tx_id in mvcc.transactions and mvcc.transactions[tx_id].state == "active":
            mvcc.abort(tx_id)
        if wal_tx_id is not None and wal_tx_id in wal.transactions:
            wal.abort(wal_tx_id)
        locks.release_all(tx_id)

    def tx_crash(self) -> dict[str, int]:
        """Inject a crash: lose volatile buffers, active tx state, locks, and unflushed WAL tail."""
        _, _, wal = self.open_tx_layer()
        lost = wal.crash()
        self._tx_wal_map.clear()
        self._tx_meta.clear()
        return lost

    def tx_recover(self):
        """Run ARIES recovery (Analysis -> Redo -> Undo/CLR) and sync storage + indexes + MVCC."""
        from .transactions import LockManager, MVCCStore

        _, _, wal = self.open_tx_layer()
        report = wal.recover()
        recovered = {k: v for k, v in wal.current_values().items() if isinstance(v, dict)}
        self._materialize_records(recovered)
        self._tx_layer = (MVCCStore(recovered), LockManager(), wal)
        self._tx_wal_map.clear()
        self._tx_meta.clear()
        return report

    def stats(self) -> dict:
        return {
            "row_buffer": {**self.rows.buffer.stats, "hit_ratio": self.rows.buffer.hit_ratio},
            "column_buffers": self.columns.metrics(),
            "row_pages": self.rows.page_file.page_count,
            "index_types": dict(self.metadata["indexes"]),
        }

    def flush(self) -> None:
        self.rows.flush()
        self.columns.flush()
        for index in self.indexes.values():
            if isinstance(index, LSMTree):
                index.flush()

    def close(self) -> None:
        self.flush()
        self.rows.close()
        self.columns.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
