"""M3 Query Processing Engine: safe SQL/ORM API, vectorized execution, joins, optimizer, and TPC-H.

Aligned with CSAI 302 Labs 5 and 6 using only the Python standard library.
No external DBMS or third-party query engine is used.
"""
from __future__ import annotations

import bisect
import random
import re
import shlex
from collections import defaultdict
from dataclasses import dataclass, field
from math import fsum, isfinite, prod
from numbers import Real
from typing import Any, Callable, Hashable, Iterable, Mapping

from .database import SCHEMA

# ---------------------------------------------------------------------------
# 1. Safe ORM-based API Layer (Lab 5 methodology: bound values + allowlists)
# ---------------------------------------------------------------------------

PERMISSIONS: dict[str, set[str]] = {
    "viewer": {"read"},
    "analyst": {"read", "report"},
    "admin": {"read", "report", "write"},
}

ALLOWED_TABLES: dict[str, dict[str, type]] = {
    "media": dict(SCHEMA),
    "creators": {
        "creator_id": str,
        "name": str,
        "country": str,
        "tier": str,
    },
    "collections": {
        "collection_id": str,
        "title": str,
        "creator_id": str,
    },
}

_ALLOWED_OPS = {"=", "!=", "<", "<=", ">", ">=", "BETWEEN"}
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass
class FilterExpr:
    """Parameterized predicate — values are always bound separately, never interpolated."""

    column: str
    op: str
    value: Any
    upper: Any = None

    def matches(self, row: Mapping[str, Any]) -> bool:
        val = row.get(self.column)
        if val is None or self.value is None:
            return False
        if self.op == "=":
            return val == self.value
        if self.op == "!=":
            return val != self.value
        if self.op == "<":
            return val < self.value
        if self.op == "<=":
            return val <= self.value
        if self.op == ">":
            return val > self.value
        if self.op == ">=":
            return val >= self.value
        if self.op == "BETWEEN":
            return self.value <= val <= self.upper
        raise ValueError(f"unsupported operator: {self.op!r}")


class ColumnRef:
    """Lightweight ORM column descriptor generating parameterized FilterExpr objects."""

    def __init__(self, table: str, name: str, dtype: type):
        self.table = table
        self.name = name
        self.dtype = dtype

    def __eq__(self, other: Any) -> FilterExpr:  # type: ignore[override]
        return FilterExpr(self.name, "=", other)

    def __ne__(self, other: Any) -> FilterExpr:  # type: ignore[override]
        return FilterExpr(self.name, "!=", other)

    def __lt__(self, other: Any) -> FilterExpr:
        return FilterExpr(self.name, "<", other)

    def __le__(self, other: Any) -> FilterExpr:
        return FilterExpr(self.name, "<=", other)

    def __gt__(self, other: Any) -> FilterExpr:
        return FilterExpr(self.name, ">", other)

    def __ge__(self, other: Any) -> FilterExpr:
        return FilterExpr(self.name, ">=", other)

    def between(self, low: Any, high: Any) -> FilterExpr:
        return FilterExpr(self.name, "BETWEEN", low, high)


class ORMModel:
    """Base class mapping Python objects to MediaDB custom-storage tables."""

    __table__: str = ""
    __schema__: dict[str, type] = {}

    def __init__(self, **kwargs: Any):
        if set(kwargs) != set(self.__schema__):
            raise ValueError(f"{self.__table__} requires fields: {list(self.__schema__)}")
        for col, dtype in self.__schema__.items():
            val = kwargs[col]
            if not isinstance(val, dtype):
                raise TypeError(f"{col} must be {dtype.__name__}")
            setattr(self, col, val)

    def to_dict(self) -> dict[str, Any]:
        return {col: getattr(self, col) for col in self.__schema__}

    @classmethod
    def from_dict(cls, row: Mapping[str, Any]) -> "ORMModel":
        return cls(**{col: row[col] for col in cls.__schema__})

    @classmethod
    def col(cls, name: str) -> ColumnRef:
        if name not in cls.__schema__:
            raise ValueError(f"unknown column {name!r} on table {cls.__table__!r}")
        return ColumnRef(cls.__table__, name, cls.__schema__[name])


class MediaAsset(ORMModel):
    __table__ = "media"
    __schema__ = dict(SCHEMA)


class Creator(ORMModel):
    __table__ = "creators"
    __schema__ = dict(ALLOWED_TABLES["creators"])


class MediaSession:
    """Safe ORM session over a MediaDatabase instance (never executes raw SQL strings)."""

    def __init__(self, db: Any, role: str = "admin"):
        self.db = db
        self.role = role

    def _authorize(self, action: str) -> None:
        if action not in PERMISSIONS.get(self.role, set()):
            raise PermissionError(f"{self.role!r} cannot perform {action!r}")

    def add(self, obj: MediaAsset) -> dict[str, int]:
        self._authorize("write")
        if not isinstance(obj, MediaAsset):
            raise TypeError("MediaSession.add expects a MediaAsset instance")
        return self.db.insert(obj.to_dict())

    def query(
        self,
        model: type[MediaAsset],
        *filters: FilterExpr,
        columns: list[str] | None = None,
        use_vectorized: bool = False,
        batch_size: int = 256,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        self._authorize("read")
        if model is not MediaAsset:
            raise ValueError(f"unsupported model: {model!r}")
        allowed = set(model.__schema__)
        for expr in filters:
            if not isinstance(expr, FilterExpr) or expr.column not in allowed or expr.op not in _ALLOWED_OPS:
                raise ValueError("invalid or disallowed filter expression")
        proj = list(model.__schema__) if columns is None else list(columns)
        if any(c not in allowed for c in proj):
            raise ValueError("unknown projected column")

        # Fast path: single equality or BETWEEN filter on an indexed column.
        if not use_vectorized and len(filters) == 1:
            f = filters[0]
            if f.column in self.db.indexes and f.op == "=":
                rows = self.db.select(f.column, f.value, use_index=True)
                out = [{c: r[c] for c in proj} for r in rows]
                return out[:limit] if limit is not None else out
            if f.column in self.db.indexes and f.op == "BETWEEN":
                rows = self.db.select_range(f.column, f.value, f.upper, use_index=True)
                out = [{c: r[c] for c in proj} for r in rows]
                return out[:limit] if limit is not None else out

        # Vectorized batch execution path (ColumnStore-backed) or Volcano row path.
        if use_vectorized:
            needed = sorted(set(proj) | {f.column for f in filters})
            col_data: dict[str, list[Any]] = {c: [] for c in needed}
            for row in self.db.columns.scan(needed):
                for c in needed:
                    col_data[c].append(row[c])
            op: Any = VectorScan(col_data, batch_size=batch_size)
            for f in filters:
                op = VectorFilter(op, _vector_predicate(f))
            op = VectorProject(op, proj)
            out = collect_batches(op)
        else:
            raw_rows = [r for _, r in self.db.rows.scan()]
            op = Scan(raw_rows)
            for f in filters:
                op = Filter(op, f.matches)
            op = Project(op, proj)
            out = collect(op)
        return out[:limit] if limit is not None else out

    def query_report(self, min_size_bytes: int) -> list[dict[str, Any]]:
        self._authorize("report")
        if not isinstance(min_size_bytes, int) or isinstance(min_size_bytes, bool):
            raise TypeError("min_size_bytes must be an integer")
        return self.query(
            MediaAsset,
            MediaAsset.col("size_bytes") >= min_size_bytes,
            columns=["media_id", "title", "category", "size_bytes"],
            use_vectorized=True,
        )


def _vector_predicate(expr: FilterExpr) -> Callable[[dict[str, list[Any]]], list[bool]]:
    col, op, val, upper = expr.column, expr.op, expr.value, expr.upper

    def pred(batch: dict[str, list[Any]]) -> list[bool]:
        xs = batch[col]
        if op == "=":
            return [x == val for x in xs]
        if op == "!=":
            return [x != val for x in xs]
        if op == "<":
            return [x is not None and x < val for x in xs]
        if op == "<=":
            return [x is not None and x <= val for x in xs]
        if op == ">":
            return [x is not None and x > val for x in xs]
        if op == ">=":
            return [x is not None and x >= val for x in xs]
        if op == "BETWEEN":
            return [x is not None and val <= x <= upper for x in xs]
        raise ValueError(f"unsupported operator: {op!r}")

    return pred


# ---------------------------------------------------------------------------
# 2. Safe Parameterized SQL-like Parser (injection-proof, allowlisted)
# ---------------------------------------------------------------------------

def _coerce_literal(dtype: type, raw: str) -> Any:
    if dtype is int:
        return int(raw)
    if dtype is float:
        return float(raw)
    return str(raw)


def parse_safe_select(statement: str, table_schema: Mapping[str, type] = SCHEMA) -> dict[str, Any]:
    """Parse a restricted, safe SQL SELECT statement.

    Supported grammar (single statement, no semicolons inside):
      SELECT (* | col1, col2, ...) FROM media
        [WHERE col (= | != | < | <= | > | >=) :param_or_val | col BETWEEN low AND high]
        [AND ...]
    Rejects multi-statement payloads, comments, unknown columns, and dynamic clauses.
    """
    cleaned = statement.strip()
    if not cleaned:
        raise ValueError("empty SQL statement")
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    # Explicitly reject stacked queries and SQL comment injection patterns.
    if ";" in cleaned or "--" in cleaned or "/*" in cleaned or "*/" in cleaned:
        raise ValueError("disallowed SQL syntax (stacked statement or comment)")

    tokens = shlex.split(cleaned)
    if not tokens or tokens[0].upper() != "SELECT":
        raise ValueError("only SELECT statements are supported")

    upper = [t.upper() for t in tokens]
    if "FROM" not in upper:
        raise ValueError("missing FROM clause")
    from_idx = upper.index("FROM")
    if from_idx <= 1:
        raise ValueError("missing column projection list")

    proj_tokens = [t.rstrip(",").lstrip(",") for t in tokens[1:from_idx] if t != ","]
    if proj_tokens == ["*"]:
        columns = list(table_schema.keys())
    else:
        columns = []
        for col in proj_tokens:
            if not _IDENT_RE.match(col) or col not in table_schema:
                raise ValueError(f"unknown or disallowed column: {col!r}")
            columns.append(col)

    if from_idx + 1 >= len(tokens) or tokens[from_idx + 1].upper() != "MEDIA":
        raise ValueError("only table 'media' is supported in SQL interface")

    idx = from_idx + 2
    filters: list[FilterExpr] = []
    if idx < len(tokens):
        if upper[idx] != "WHERE":
            raise ValueError(f"unexpected token after table name: {tokens[idx]!r}")
        idx += 1
        while idx < len(tokens):
            if idx + 2 >= len(tokens):
                raise ValueError("incomplete WHERE predicate")
            col = tokens[idx]
            if col not in table_schema:
                raise ValueError(f"unknown field: {col!r}")
            op = upper[idx + 1]
            if op == "BETWEEN":
                if idx + 4 >= len(tokens) or upper[idx + 3] != "AND":
                    raise ValueError("invalid BETWEEN predicate")
                low_raw, high_raw = tokens[idx + 2], tokens[idx + 4]
                if not low_raw.startswith(":"):
                    low_val = _coerce_literal(table_schema[col], low_raw)
                else:
                    low_val = low_raw
                if not high_raw.startswith(":"):
                    high_val = _coerce_literal(table_schema[col], high_raw)
                else:
                    high_val = high_raw
                filters.append(FilterExpr(col, "BETWEEN", low_val, high_val))
                idx += 5
            elif op in _ALLOWED_OPS:
                raw_val = tokens[idx + 2]
                val = raw_val if raw_val.startswith(":") else _coerce_literal(table_schema[col], raw_val)
                filters.append(FilterExpr(col, op, val))
                idx += 3
            else:
                raise ValueError(f"unsupported operator: {tokens[idx + 1]!r}")
            if idx < len(tokens):
                if upper[idx] != "AND":
                    raise ValueError(f"unexpected token {tokens[idx]!r}; only AND conjunctions supported")
                idx += 1
                if idx >= len(tokens):
                    raise ValueError("dangling AND in WHERE clause")

    return {"table": "media", "columns": columns, "filters": filters}


def bind_params(filters: list[FilterExpr], params: Mapping[str, Any] | None = None) -> list[FilterExpr]:
    """Safely substitute :param placeholders using bound values (never re-parsed as SQL)."""
    params = params or {}
    bound: list[FilterExpr] = []
    for f in filters:
        val = f.value
        upper = f.upper
        if isinstance(val, str) and val.startswith(":"):
            name = val[1:]
            if name not in params:
                raise ValueError(f"missing bound parameter :{name}")
            val = params[name]
        if isinstance(upper, str) and upper.startswith(":"):
            name = upper[1:]
            if name not in params:
                raise ValueError(f"missing bound parameter :{name}")
            upper = params[name]
        bound.append(FilterExpr(f.column, f.op, val, upper))
    return bound


# ---------------------------------------------------------------------------
# 3. Volcano (Row-at-a-Time) & Vectorized (Batch) Operators (Lab 5)
# ---------------------------------------------------------------------------

class Scan:
    def __init__(self, rows: Iterable[dict[str, Any]]):
        self.rows = list(rows)
        self._iter = iter(())

    def open(self) -> None:
        self._iter = iter(self.rows)

    def next(self) -> dict[str, Any] | None:
        return next(self._iter, None)

    def close(self) -> None:
        self._iter = iter(())


class Filter:
    def __init__(self, child: Any, predicate: Callable[[dict[str, Any]], bool]):
        self.child = child
        self.predicate = predicate

    def open(self) -> None:
        self.child.open()

    def next(self) -> dict[str, Any] | None:
        while (row := self.child.next()) is not None:
            if self.predicate(row):
                return row
        return None

    def close(self) -> None:
        self.child.close()


class Project:
    def __init__(self, child: Any, columns: list[str]):
        self.child = child
        self.columns = list(columns)

    def open(self) -> None:
        self.child.open()

    def next(self) -> dict[str, Any] | None:
        row = self.child.next()
        return None if row is None else {k: row[k] for k in self.columns}

    def close(self) -> None:
        self.child.close()


def collect(operator: Any) -> list[dict[str, Any]]:
    operator.open()
    try:
        out = []
        while (row := operator.next()) is not None:
            out.append(row)
        return out
    finally:
        operator.close()


class VectorScan:
    """Columnar batch-at-a-time scan operator (pure Python lists, zero deps)."""

    def __init__(self, columns: Mapping[str, list[Any]], batch_size: int = 256):
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.columns = {k: list(v) for k, v in columns.items()}
        lengths = {len(v) for v in self.columns.values()}
        if len(lengths) > 1:
            raise ValueError("column lengths must agree")
        self.length = next(iter(lengths), 0)
        self.batch_size = batch_size
        self.offset = 0

    def open(self) -> None:
        self.offset = 0

    def next_batch(self) -> dict[str, list[Any]] | None:
        if self.offset >= self.length:
            return None
        start = self.offset
        end = min(start + self.batch_size, self.length)
        self.offset = end
        return {k: v[start:end] for k, v in self.columns.items()}

    def close(self) -> None:
        self.offset = self.length


class VectorFilter:
    """Applies a boolean mask per batch, skipping empty batches."""

    def __init__(self, child: Any, predicate: Callable[[dict[str, list[Any]]], list[bool]]):
        self.child = child
        self.predicate = predicate

    def open(self) -> None:
        self.child.open()

    def next_batch(self) -> dict[str, list[Any]] | None:
        while (batch := self.child.next_batch()) is not None:
            mask = list(self.predicate(batch))
            length = len(next(iter(batch.values()), ()))
            if len(mask) != length or any(not isinstance(b, bool) for b in mask):
                raise ValueError("predicate must return one bool per row in the batch")
            if any(mask):
                indices = [i for i, keep in enumerate(mask) if keep]
                return {k: [v[i] for i in indices] for k, v in batch.items()}
        return None

    def close(self) -> None:
        self.child.close()


class VectorProject:
    def __init__(self, child: Any, columns: list[str]):
        self.child = child
        self.columns = list(columns)

    def open(self) -> None:
        self.child.open()

    def next_batch(self) -> dict[str, list[Any]] | None:
        batch = self.child.next_batch()
        return None if batch is None else {k: batch[k] for k in self.columns}

    def close(self) -> None:
        self.child.close()


def collect_batches(operator: Any) -> list[dict[str, Any]]:
    operator.open()
    try:
        out: list[dict[str, Any]] = []
        while (batch := operator.next_batch()) is not None:
            keys = list(batch.keys())
            for values in zip(*(batch[k] for k in keys)):
                out.append(dict(zip(keys, values)))
        return out
    finally:
        operator.close()


# ---------------------------------------------------------------------------
# 4. Multiple Join Algorithms (inner equijoin, duplicate-safe)
# ---------------------------------------------------------------------------

def _merge_rows(
    left: Mapping[str, Any],
    right: Mapping[str, Any],
    left_prefix: str = "",
    right_prefix: str = "right_",
) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for k, v in left.items():
        merged[f"{left_prefix}{k}" if left_prefix else k] = v
    for k, v in right.items():
        out_key = f"{right_prefix}{k}" if (not left_prefix and k in merged) else (f"{right_prefix}{k}" if right_prefix else k)
        merged[out_key] = v
    return merged


def nested_loop_join(
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
    left_key: str,
    right_key: str,
    *,
    left_prefix: str = "",
    right_prefix: str = "right_",
) -> list[dict[str, Any]]:
    """O(|L| * |R|) nested-loop inner equijoin."""
    result: list[dict[str, Any]] = []
    for lrow in left_rows:
        lk = lrow.get(left_key)
        if lk is None:
            continue
        for rrow in right_rows:
            if lk == rrow.get(right_key):
                result.append(_merge_rows(lrow, rrow, left_prefix, right_prefix))
    return result


def hash_join(
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
    left_key: str,
    right_key: str,
    *,
    left_prefix: str = "",
    right_prefix: str = "right_",
) -> list[dict[str, Any]]:
    """O(|L| + |R|) build-probe hash inner equijoin (builds on smaller side)."""
    result: list[dict[str, Any]] = []
    if len(left_rows) <= len(right_rows):
        table: dict[Any, list[dict[str, Any]]] = defaultdict(list)
        for lrow in left_rows:
            lk = lrow.get(left_key)
            if lk is not None:
                table[lk].append(lrow)
        for rrow in right_rows:
            rk = rrow.get(right_key)
            if rk in table:
                for lrow in table[rk]:
                    result.append(_merge_rows(lrow, rrow, left_prefix, right_prefix))
    else:
        table = defaultdict(list)
        for rrow in right_rows:
            rk = rrow.get(right_key)
            if rk is not None:
                table[rk].append(rrow)
        for lrow in left_rows:
            lk = lrow.get(left_key)
            if lk in table:
                for rrow in table[lk]:
                    result.append(_merge_rows(lrow, rrow, left_prefix, right_prefix))
    return result


def sort_merge_join(
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
    left_key: str,
    right_key: str,
    *,
    left_prefix: str = "",
    right_prefix: str = "right_",
) -> list[dict[str, Any]]:
    """O(|L| log |L| + |R| log |R|) sort-merge inner equijoin (handles duplicates)."""
    left_sorted = sorted((r for r in left_rows if r.get(left_key) is not None), key=lambda r: r[left_key])
    right_sorted = sorted((r for r in right_rows if r.get(right_key) is not None), key=lambda r: r[right_key])
    result: list[dict[str, Any]] = []
    i = j = 0
    nl, nr = len(left_sorted), len(right_sorted)
    while i < nl and j < nr:
        lk = left_sorted[i][left_key]
        rk = right_sorted[j][right_key]
        if lk < rk:
            i += 1
        elif lk > rk:
            j += 1
        else:
            i_end = i
            while i_end < nl and left_sorted[i_end][left_key] == lk:
                i_end += 1
            j_end = j
            while j_end < nr and right_sorted[j_end][right_key] == rk:
                j_end += 1
            for li in range(i, i_end):
                for rj in range(j, j_end):
                    result.append(_merge_rows(left_sorted[li], right_sorted[rj], left_prefix, right_prefix))
            i, j = i_end, j_end
    return result


JOIN_ALGORITHMS = {
    "nested_loop": nested_loop_join,
    "hash": hash_join,
    "sort_merge": sort_merge_join,
}


# ---------------------------------------------------------------------------
# 5. Cost-Based Optimizer & Plan Visualization (Lab 6 methodology)
# ---------------------------------------------------------------------------

DEFAULT_EQUALITY_SELECTIVITY = 0.10


def _finite(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise ValueError(f"{label} must be a finite number")
    number = float(value)
    if not isfinite(number):
        raise ValueError(f"{label} must be a finite number")
    return number


@dataclass(frozen=True)
class ColumnStats:
    null_frac: float
    n_distinct: float
    most_common: Mapping[Hashable, float] = field(default_factory=dict)
    histogram_bounds: tuple[float, ...] = ()

    def __post_init__(self) -> None:
        null_frac = _finite(self.null_frac, "null_frac")
        n_distinct = _finite(self.n_distinct, "n_distinct")
        if not 0 <= null_frac <= 1 or n_distinct < 0:
            raise ValueError("null_frac must be in [0, 1] and n_distinct non-negative")
        if len(self.most_common) > n_distinct:
            raise ValueError("n_distinct cannot be smaller than the MCV count")
        if sum(_finite(f, "mcv_freq") for f in self.most_common.values()) > 1 - null_frac + 1e-9:
            raise ValueError("MCV frequencies exceed non-null fraction")


@dataclass(frozen=True)
class TableStats:
    rows: int
    pages: int
    columns: Mapping[str, ColumnStats | None]
    indexed_columns: frozenset[str] = frozenset()
    table_name: str = "table"

    def __post_init__(self) -> None:
        if not isinstance(self.indexed_columns, frozenset):
            object.__setattr__(self, "indexed_columns", frozenset(self.indexed_columns))


@dataclass(frozen=True)
class Predicate:
    column: str
    op: str
    value: object
    upper: object = None


@dataclass(frozen=True)
class CostParameters:
    seq_page_cost: float = 1.0
    random_page_cost: float = 1.5
    cpu_tuple_cost: float = 0.01
    index_page_cost: float = 1.0
    index_tuple_cost: float = 0.002
    index_depth: float = 3.0
    hash_build_cost: float = 0.02
    sort_cost_factor: float = 0.015


@dataclass(frozen=True)
class Plan:
    kind: str  # "SeqScan" | "IndexScan" | "NestedLoopJoin" | "HashJoin" | "SortMergeJoin"
    estimated_rows: int
    estimated_cost: float
    index_column: str | None = None
    breakdown: Mapping[str, float] = field(default_factory=dict)
    rationale: str = ""
    children: tuple["Plan", ...] = ()
    detail: str = ""


def collect_table_stats(rows: list[dict[str, Any]], pages: int, indexed_columns: Iterable[str] = (), table_name: str = "media") -> TableStats:
    """Compute real column statistics (null_frac, n_distinct, top-5 MCVs, numeric histogram)."""
    n = len(rows)
    if n == 0:
        return TableStats(rows=0, pages=max(pages, 0), columns={}, indexed_columns=frozenset(indexed_columns), table_name=table_name)
    all_cols = list(rows[0].keys())
    col_stats: dict[str, ColumnStats] = {}
    for col in all_cols:
        nulls = 0
        counts: dict[Any, int] = defaultdict(int)
        nums: list[float] = []
        for r in rows:
            v = r.get(col)
            if v is None:
                nulls += 1
            else:
                counts[v] += 1
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    nums.append(float(v))
        sorted_items = sorted(counts.items(), key=lambda kv: (-kv[1], str(kv[0])))
        mcv = {k: c / n for k, c in sorted_items[:5]}
        hist: tuple[float, ...] = ()
        if len(nums) >= 4:
            nums.sort()
            # 4 quantile bounds (strictly increasing)
            raw_b = [nums[0], nums[len(nums) // 3], nums[(2 * len(nums)) // 3], nums[-1]]
            dedup: list[float] = []
            for b in raw_b:
                if not dedup or b > dedup[-1]:
                    dedup.append(b)
            hist = tuple(dedup)
        col_stats[col] = ColumnStats(
            null_frac=nulls / n,
            n_distinct=float(len(counts)),
            most_common=mcv,
            histogram_bounds=hist,
        )
    valid_idx = frozenset(c for c in indexed_columns if c in col_stats)
    return TableStats(rows=n, pages=max(pages, 1), columns=col_stats, indexed_columns=valid_idx, table_name=table_name)


def estimate_equality_selectivity(column_stats: ColumnStats | None, value: object) -> float:
    if value is None:
        return 0.0
    if column_stats is None:
        return DEFAULT_EQUALITY_SELECTIVITY
    if value in column_stats.most_common:
        return float(column_stats.most_common[value])
    residual = max(0.0, 1.0 - column_stats.null_frac - sum(column_stats.most_common.values()))
    remaining = column_stats.n_distinct - len(column_stats.most_common)
    return min(1.0, residual / remaining) if remaining > 0 else 0.0


def estimate_range_selectivity(column_stats: ColumnStats | None, low: float, high: float) -> float:
    if low > high:
        return 0.0
    if column_stats is None or len(column_stats.histogram_bounds) < 2:
        return 0.25
    bounds = column_stats.histogram_bounds
    span = bounds[-1] - bounds[0]
    if span <= 0:
        return 1.0
    clamped_lo = max(bounds[0], min(bounds[-1], float(low)))
    clamped_hi = max(bounds[0], min(bounds[-1], float(high)))
    return max(0.0, min(1.0, (clamped_hi - clamped_lo) / span)) * (1.0 - column_stats.null_frac)


def _round_rows(rows: int, selectivity: float) -> int:
    num, den = selectivity.as_integer_ratio()
    return (2 * rows * num + den) // (2 * den)


def estimate_rows(table_stats: TableStats, predicate: Predicate) -> int:
    stats = table_stats.columns.get(predicate.column)
    if predicate.op == "=":
        sel = estimate_equality_selectivity(stats, predicate.value)
    elif predicate.op == "BETWEEN":
        sel = estimate_range_selectivity(stats, float(predicate.value), float(predicate.upper))
    else:
        sel = DEFAULT_EQUALITY_SELECTIVITY
    return min(table_stats.rows, _round_rows(table_stats.rows, sel))


def choose_scan_plan(
    table_stats: TableStats,
    predicate: Predicate,
    cost_params: CostParameters | None = None,
) -> Plan:
    """Choose cheapest access path (SeqScan vs IndexScan); SeqScan wins exact ties."""
    params = cost_params or CostParameters()
    rows = estimate_rows(table_stats, predicate)
    seq_pages = table_stats.pages * params.seq_page_cost
    seq_cpu = table_stats.rows * params.cpu_tuple_cost
    seq_cost = fsum([seq_pages, seq_cpu])
    seq_plan = Plan(
        kind="SeqScan",
        estimated_rows=rows,
        estimated_cost=round(seq_cost, 4),
        breakdown={"pages_read": float(table_stats.pages), "page_cost": seq_pages, "cpu_cost": seq_cpu, "total_cost": seq_cost},
        rationale="Full sequential scan fallback.",
        detail=f"{table_stats.table_name} WHERE {predicate.column} {predicate.op} {predicate.value!r}",
    )
    candidates = [seq_plan]
    if predicate.column in table_stats.indexed_columns:
        traversal = prod([params.index_depth, params.index_page_cost])
        leaf = rows * params.index_tuple_cost
        heap_pages = min(table_stats.pages, rows)
        heap = heap_pages * params.random_page_cost
        cpu = rows * params.cpu_tuple_cost
        idx_cost = fsum([traversal, leaf, heap, cpu])
        candidates.append(
            Plan(
                kind="IndexScan",
                estimated_rows=rows,
                estimated_cost=round(idx_cost, 4),
                index_column=predicate.column,
                breakdown={
                    "index_traversal_cost": traversal,
                    "index_leaf_work": leaf,
                    "heap_io_cost": heap,
                    "cpu_cost": cpu,
                    "total_cost": idx_cost,
                },
                rationale=f"Uses index on {predicate.column} (est {rows}/{table_stats.rows} rows).",
                detail=f"{table_stats.table_name}.{predicate.column} {predicate.op} {predicate.value!r}",
            )
        )
    return min(candidates, key=lambda p: (p.estimated_cost, 0 if p.kind == "SeqScan" else 1, p.index_column or ""))


def choose_join_plan(
    left_stats: TableStats,
    right_stats: TableStats,
    left_key: str,
    right_key: str,
    *,
    cost_params: CostParameters | None = None,
    already_sorted: bool = False,
) -> Plan:
    """Cost-based join algorithm selector comparing NestedLoop, HashJoin, and SortMerge."""
    import math

    params = cost_params or CostParameters()
    nl, nr = max(left_stats.rows, 0), max(right_stats.rows, 0)
    est_out = max(1, (nl * nr) // max(1, max(nl, nr))) if (nl and nr) else 0

    left_child = Plan("SeqScan", nl, round(left_stats.pages * params.seq_page_cost + nl * params.cpu_tuple_cost, 4), detail=left_stats.table_name)
    right_child = Plan("SeqScan", nr, round(right_stats.pages * params.seq_page_cost + nr * params.cpu_tuple_cost, 4), detail=right_stats.table_name)
    base_io = left_child.estimated_cost + right_child.estimated_cost

    nlj_cost = base_io + nl * nr * params.cpu_tuple_cost
    hj_cost = base_io + min(nl, nr) * params.hash_build_cost + (nl + nr) * params.cpu_tuple_cost
    if already_sorted:
        smj_cost = base_io + (nl + nr) * params.cpu_tuple_cost
    else:
        smj_cost = (
            base_io
            + (nl * math.log2(max(nl, 2)) + nr * math.log2(max(nr, 2))) * params.sort_cost_factor
            + (nl + nr) * params.cpu_tuple_cost
        )

    candidates = [
        Plan("NestedLoopJoin", est_out, round(nlj_cost, 4),
             breakdown={"base_io": base_io, "join_cpu": nlj_cost - base_io, "total_cost": nlj_cost},
             rationale=f"Nested loop compares {nl}x{nr} pairs.", children=(left_child, right_child),
             detail=f"{left_stats.table_name}.{left_key} = {right_stats.table_name}.{right_key}"),
        Plan("HashJoin", est_out, round(hj_cost, 4),
             breakdown={"base_io": base_io, "build_and_probe": hj_cost - base_io, "total_cost": hj_cost},
             rationale=f"Builds hash table on smaller side ({min(nl, nr)} rows).", children=(left_child, right_child),
             detail=f"{left_stats.table_name}.{left_key} = {right_stats.table_name}.{right_key}"),
        Plan("SortMergeJoin", est_out, round(smj_cost, 4),
             breakdown={"base_io": base_io, "sort_and_merge": smj_cost - base_io, "total_cost": smj_cost},
             rationale="Inputs sorted; linear merge." if already_sorted else "Sorts both sides then merges.",
             children=(left_child, right_child),
             detail=f"{left_stats.table_name}.{left_key} = {right_stats.table_name}.{right_key}"),
    ]
    return min(candidates, key=lambda p: p.estimated_cost)


def format_plan(plan: Plan, indent: int = 0) -> str:
    """Render an execution plan as a clear indented ASCII tree."""
    pad = "  " * indent
    branch = "-> " if indent > 0 else ""
    extra = f" [{plan.detail}]" if plan.detail else ""
    idx_info = f" using idx({plan.index_column})" if plan.index_column else ""
    lines = [f"{pad}{branch}{plan.kind}{idx_info}{extra}  (est_rows={plan.estimated_rows}, cost={plan.estimated_cost:.2f})"]
    if plan.rationale:
        lines.append(f"{pad}   # {plan.rationale}")
    for child in plan.children:
        lines.append(format_plan(child, indent + 1))
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 6. Declared TPC-H Subset (Q1, Q3, Q6) on deterministic synthetic data
# ---------------------------------------------------------------------------

@dataclass
class TPCHDataset:
    """Deterministic synthetic TPC-H-shaped subset (scale factor configurable)."""

    lineitem: list[dict[str, Any]]
    orders: list[dict[str, Any]]
    customer: list[dict[str, Any]]
    seed: int = 302
    scale_label: str = "synthetic-mini"

    @classmethod
    def generate(cls, n_orders: int = 200, items_per_order: int = 3, seed: int = 302) -> "TPCHDataset":
        from datetime import date, timedelta

        rng = random.Random(seed)
        n_customers = max(20, n_orders // 4)
        segments = ["BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD", "FURNITURE"]
        customers = [
            {"c_custkey": i, "c_name": f"Customer#{i:05d}", "c_mktsegment": segments[i % len(segments)]}
            for i in range(1, n_customers + 1)
        ]
        orders = []
        lineitems = []
        l_key = 1
        for o_id in range(1, n_orders + 1):
            order_dt = date(rng.choice([1994, 1995, 1996]), rng.randint(1, 12), rng.randint(1, 28))
            orders.append({
                "o_orderkey": o_id,
                "o_custkey": rng.randint(1, n_customers),
                "o_orderdate": order_dt.isoformat(),
                "o_shippriority": rng.choice([0, 1, 2]),
            })
            for _ in range(items_per_order):
                ship_dt = order_dt + timedelta(days=rng.randint(1, 90))
                lineitems.append({
                    "l_orderkey": o_id,
                    "l_linenumber": l_key,
                    "l_quantity": rng.randint(1, 50),
                    "l_extendedprice": round(rng.uniform(100.0, 2000.0), 2),
                    "l_discount": round(rng.uniform(0.0, 0.10), 2),
                    "l_tax": round(rng.uniform(0.0, 0.08), 2),
                    "l_returnflag": rng.choice(["A", "N", "R"]),
                    "l_linestatus": rng.choice(["F", "O"]),
                    "l_shipdate": ship_dt.isoformat(),
                })
                l_key += 1
        return cls(
            lineitem=lineitems,
            orders=orders,
            customer=customers,
            seed=seed,
            scale_label=f"SF~{len(lineitems) / 6000:.4f} ({n_orders} orders, {len(lineitems)} lineitems)",
        )


def run_tpch_q1(dataset: TPCHDataset, shipdate_max: str = "1996-09-02") -> list[dict[str, Any]]:
    """TPC-H Q1 (Pricing Summary Report) executed via vectorized batch scan & filter."""
    cols = {k: [r[k] for r in dataset.lineitem] for k in (
        "l_returnflag", "l_linestatus", "l_quantity", "l_extendedprice", "l_discount", "l_tax", "l_shipdate"
    )}
    op = VectorFilter(VectorScan(cols, batch_size=256), lambda b: [d <= shipdate_max for d in b["l_shipdate"]])
    groups: dict[tuple[str, str], dict[str, float]] = {}
    op.open()
    try:
        while (batch := op.next_batch()) is not None:
            for i in range(len(batch["l_returnflag"])):
                key = (batch["l_returnflag"][i], batch["l_linestatus"][i])
                qty = batch["l_quantity"][i]
                price = batch["l_extendedprice"][i]
                disc = batch["l_discount"][i]
                tax = batch["l_tax"][i]
                disc_price = price * (1.0 - disc)
                g = groups.setdefault(key, {"sum_qty": 0.0, "sum_base_price": 0.0, "sum_disc_price": 0.0, "sum_charge": 0.0, "count_order": 0})
                g["sum_qty"] += qty
                g["sum_base_price"] += price
                g["sum_disc_price"] += disc_price
                g["sum_charge"] += disc_price * (1.0 + tax)
                g["count_order"] += 1
    finally:
        op.close()
    return [
        {
            "l_returnflag": rf,
            "l_linestatus": ls,
            "sum_qty": round(g["sum_qty"], 2),
            "sum_base_price": round(g["sum_base_price"], 2),
            "sum_disc_price": round(g["sum_disc_price"], 2),
            "sum_charge": round(g["sum_charge"], 2),
            "count_order": g["count_order"],
        }
        for (rf, ls), g in sorted(groups.items())
    ]


def run_tpch_q3(
    dataset: TPCHDataset,
    segment: str = "BUILDING",
    cutoff_date: str = "1995-03-15",
    join_algo: str = "hash",
    top_n: int = 10,
) -> list[dict[str, Any]]:
    """TPC-H Q3 (Shipping Priority) joining customer ⋈ orders ⋈ lineitem."""
    join_fn = JOIN_ALGORITHMS[join_algo]
    cust_f = [c for c in dataset.customer if c["c_mktsegment"] == segment]
    ord_f = [o for o in dataset.orders if o["o_orderdate"] < cutoff_date]
    li_f = [l for l in dataset.lineitem if l["l_shipdate"] > cutoff_date]
    # Column names already carry relation prefixes (c_, o_, l_), so empty prefixes stay clean.
    co = join_fn(cust_f, ord_f, "c_custkey", "o_custkey", left_prefix="", right_prefix="")
    joined = join_fn(co, li_f, "o_orderkey", "l_orderkey", left_prefix="", right_prefix="")

    revenue: dict[tuple[int, str, int], float] = defaultdict(float)
    for row in joined:
        k = (row["o_orderkey"], row["o_orderdate"], row["o_shippriority"])
        revenue[k] += row["l_extendedprice"] * (1.0 - row["l_discount"])
    ranked = sorted(revenue.items(), key=lambda kv: (-kv[1], kv[0][1], kv[0][0]))[:top_n]
    return [
        {"o_orderkey": k[0], "revenue": round(v, 2), "o_orderdate": k[1], "o_shippriority": k[2]}
        for k, v in ranked
    ]


def run_tpch_q6(
    dataset: TPCHDataset,
    date_low: str = "1995-01-01",
    date_high: str = "1996-01-01",
    disc_low: float = 0.05,
    disc_high: float = 0.07,
    qty_max: int = 24,
) -> float:
    """TPC-H Q6 (Forecasting Revenue Change) via vectorized batch filtering."""
    cols = {k: [r[k] for r in dataset.lineitem] for k in ("l_shipdate", "l_discount", "l_quantity", "l_extendedprice")}
    op = VectorFilter(
        VectorScan(cols, batch_size=256),
        lambda b: [
            (date_low <= d < date_high) and (disc_low <= disc <= disc_high) and (q < qty_max)
            for d, disc, q in zip(b["l_shipdate"], b["l_discount"], b["l_quantity"])
        ],
    )
    total = 0.0
    op.open()
    try:
        while (batch := op.next_batch()) is not None:
            for p, disc in zip(batch["l_extendedprice"], batch["l_discount"]):
                total += p * disc
    finally:
        op.close()
    return round(total, 2)
