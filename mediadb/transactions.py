"""M4 Transaction & Recovery System: MVCC, Lock Manager (deadlock detection), WAL & ARIES.

Aligned with CSAI 302 Labs 7 and 8 using only the Python standard library.
"""
from __future__ import annotations

import hashlib
import heapq
import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

# ---------------------------------------------------------------------------
# 1. MVCC with multiple isolation levels (Lab 7 methodology)
# ---------------------------------------------------------------------------

TOMBSTONE = object()
READ_COMMITTED = "READ_COMMITTED"
REPEATABLE_READ = "REPEATABLE_READ"
SERIALIZABLE = "SERIALIZABLE"
ISOLATION_LEVELS = {READ_COMMITTED, REPEATABLE_READ, SERIALIZABLE}


class WriteConflict(Exception):
    """Raised when a commit violates first-committer-wins or serializability."""


class DeadlockError(Exception):
    """Raised when a transaction is aborted as the deadlock victim."""


class SimulatedCrash(Exception):
    """Raised at an injected crash point. Call crash() then recover()."""


@dataclass(frozen=True)
class Version:
    value: Any  # Any JSON value or TOMBSTONE
    commit_seq: int
    writer_tx: int | None = None


@dataclass
class MVCCTransaction:
    tx_id: int
    snapshot_seq: int
    isolation: str
    state: str = "active"
    pending_writes: dict[str, Any] = field(default_factory=dict)
    read_set: set[str] = field(default_factory=set)


class MVCCStore:
    """Thread-safe multi-version store supporting READ COMMITTED, REPEATABLE READ, and SERIALIZABLE.

    - READ_COMMITTED: each read sees the latest committed version at read time (no dirty reads).
    - REPEATABLE_READ: snapshot fixed at begin(), first-committer-wins prevents lost updates.
    - SERIALIZABLE: snapshot isolation plus read-set validation at commit prevents write skew.
    """

    def __init__(self, initial: Mapping[str, Any] | None = None) -> None:
        self._lock = threading.RLock()
        self.versions: dict[str, list[Version]] = {}
        self.commit_seq = 0
        self._next_tx_id = 1
        self.transactions: dict[int, MVCCTransaction] = {}
        self.stats = {"commits": 0, "aborts": 0, "conflicts": 0}
        if initial is not None:
            for k, v in initial.items():
                self.versions[k] = [Version(value=v, commit_seq=0)]

    def _active(self, tx_id: int) -> MVCCTransaction:
        tx = self.transactions.get(tx_id)
        if tx is None or tx.state != "active":
            raise RuntimeError(f"transaction {tx_id} is unknown or not active")
        return tx

    def begin(self, isolation: str = REPEATABLE_READ) -> int:
        isolation = isolation.upper()
        if isolation not in ISOLATION_LEVELS:
            raise ValueError(f"unsupported isolation level: {isolation!r}")
        with self._lock:
            tx_id = self._next_tx_id
            self._next_tx_id += 1
            self.transactions[tx_id] = MVCCTransaction(tx_id, self.commit_seq, isolation)
            return tx_id

    def read(self, tx_id: int, key: str) -> Any:
        with self._lock:
            tx = self._active(tx_id)
            if key in tx.pending_writes:
                val = tx.pending_writes[key]
                return None if val is TOMBSTONE else val
            tx.read_set.add(key)
            max_seq = self.commit_seq if tx.isolation == READ_COMMITTED else tx.snapshot_seq
            visible = [v for v in self.versions.get(key, ()) if v.commit_seq <= max_seq]
            if not visible:
                return None
            val = max(visible, key=lambda v: v.commit_seq).value
            return None if val is TOMBSTONE else val

    def write(self, tx_id: int, key: str, value: Any) -> None:
        with self._lock:
            tx = self._active(tx_id)
            tx.pending_writes[key] = value

    def delete(self, tx_id: int, key: str) -> None:
        with self._lock:
            tx = self._active(tx_id)
            tx.pending_writes[key] = TOMBSTONE

    def commit(self, tx_id: int) -> int:
        with self._lock:
            tx = self._active(tx_id)
            if tx.pending_writes:
                # First-committer-wins for REPEATABLE_READ and SERIALIZABLE
                if tx.isolation in (REPEATABLE_READ, SERIALIZABLE):
                    for key in tx.pending_writes:
                        history = self.versions.get(key, ())
                        if history and history[-1].commit_seq > tx.snapshot_seq:
                            tx.pending_writes.clear()
                            tx.state = "aborted"
                            self.stats["conflicts"] += 1
                            self.stats["aborts"] += 1
                            raise WriteConflict(f"T{tx_id} write conflict on {key!r}")
                # Read-set validation for SERIALIZABLE prevents write skew
                if tx.isolation == SERIALIZABLE:
                    for key in tx.read_set:
                        history = self.versions.get(key, ())
                        if history and history[-1].commit_seq > tx.snapshot_seq:
                            tx.pending_writes.clear()
                            tx.state = "aborted"
                            self.stats["conflicts"] += 1
                            self.stats["aborts"] += 1
                            raise WriteConflict(f"T{tx_id} serializable read-skew conflict on {key!r}")
                next_seq = self.commit_seq + 1
                for key in sorted(tx.pending_writes):
                    self.versions.setdefault(key, []).append(
                        Version(value=tx.pending_writes[key], commit_seq=next_seq, writer_tx=tx_id)
                    )
                self.commit_seq = next_seq
            tx.pending_writes.clear()
            tx.state = "committed"
            self.stats["commits"] += 1
            return self.commit_seq

    def abort(self, tx_id: int) -> None:
        with self._lock:
            tx = self._active(tx_id)
            tx.pending_writes.clear()
            tx.state = "aborted"
            self.stats["aborts"] += 1

    def committed_snapshot(self) -> dict[str, Any]:
        with self._lock:
            out: dict[str, Any] = {}
            for key, hist in self.versions.items():
                if hist and hist[-1].value is not TOMBSTONE:
                    out[key] = hist[-1].value
            return out


# ---------------------------------------------------------------------------
# 2. Wait-For Graph & Strict 2PL Lock Manager with Deadlock Detection (Lab 7)
# ---------------------------------------------------------------------------

def has_cycle(wait_for: Mapping[int, set[int]]) -> bool:
    """Return True if a directed wait-for graph contains a cycle (DFS 3-color)."""
    return find_cycle(wait_for) is not None


def find_cycle(wait_for: Mapping[int, set[int]]) -> list[int] | None:
    """Return the transaction IDs participating in a wait-for cycle, or None."""
    state: dict[int, int] = {}
    path: list[int] = []
    nodes = set(wait_for)
    for blockers in wait_for.values():
        nodes.update(blockers)

    def visit(node: int) -> list[int] | None:
        state[node] = 1
        path.append(node)
        for blocker in sorted(wait_for.get(node, set())):
            if state.get(blocker) == 1:
                idx = path.index(blocker)
                return path[idx:]
            if state.get(blocker, 0) == 0:
                found = visit(blocker)
                if found is not None:
                    return found
        path.pop()
        state[node] = 2
        return None

    for node in sorted(nodes):
        if state.get(node, 0) == 0:
            found = visit(node)
            if found is not None:
                return found
    return None


@dataclass
class _LockEntry:
    holders: dict[int, str] = field(default_factory=dict)  # tx_id -> "S" | "X"


class LockManager:
    """Strict 2PL lock manager with S/X locks and wait-for-graph deadlock resolution.

    When acquiring a lock would create a cycle, the youngest transaction in the cycle
    is chosen as the deadlock victim and raises DeadlockError.
    """

    def __init__(self, timeout: float = 5.0) -> None:
        self._cond = threading.Condition(threading.RLock())
        self._locks: dict[str, _LockEntry] = {}
        self._held: dict[int, set[str]] = {}
        self.wait_for: dict[int, set[int]] = {}
        self.aborted_victims: set[int] = set()
        self.timeout = timeout
        self.deadlocks_detected = 0

    def _conflicts(self, entry: _LockEntry, tx_id: int, mode: str) -> set[int]:
        if mode == "S":
            return {h for h, m in entry.holders.items() if h != tx_id and m == "X"}
        return {h for h in entry.holders if h != tx_id}

    def acquire(self, tx_id: int, resource: str, mode: str = "X") -> None:
        mode = mode.upper()
        if mode not in ("S", "X"):
            raise ValueError("lock mode must be 'S' or 'X'")
        deadline = time.monotonic() + self.timeout
        with self._cond:
            while True:
                if tx_id in self.aborted_victims:
                    self.aborted_victims.discard(tx_id)
                    raise DeadlockError(f"T{tx_id} aborted as deadlock victim")
                entry = self._locks.setdefault(resource, _LockEntry())
                # Already holds sufficient lock
                if entry.holders.get(tx_id) == "X" or (mode == "S" and entry.holders.get(tx_id) == "S"):
                    return
                blockers = self._conflicts(entry, tx_id, mode)
                if not blockers:
                    entry.holders[tx_id] = mode
                    self._held.setdefault(tx_id, set()).add(resource)
                    self.wait_for.pop(tx_id, None)
                    return

                self.wait_for[tx_id] = blockers
                cycle = find_cycle(self.wait_for)
                if cycle is not None:
                    self.deadlocks_detected += 1
                    # Abort youngest (highest tx_id) transaction in the cycle.
                    victim = max(cycle)
                    if victim == tx_id:
                        self.wait_for.pop(tx_id, None)
                        self._release_all_locked(tx_id)
                        self._cond.notify_all()
                        raise DeadlockError(f"deadlock detected {cycle}; aborted victim T{victim}")
                    self.aborted_victims.add(victim)
                    self.wait_for.pop(victim, None)
                    self._release_all_locked(victim)
                    self._cond.notify_all()
                    continue

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.wait_for.pop(tx_id, None)
                    raise TimeoutError(f"T{tx_id} timed out waiting for {mode} lock on {resource!r}")
                self._cond.wait(timeout=remaining)

    def _release_all_locked(self, tx_id: int) -> None:
        resources = self._held.pop(tx_id, set())
        for res in resources:
            entry = self._locks.get(res)
            if entry is not None:
                entry.holders.pop(tx_id, None)
                if not entry.holders:
                    del self._locks[res]
        self.wait_for.pop(tx_id, None)
        for waiter in list(self.wait_for):
            self.wait_for[waiter].discard(tx_id)
            if not self.wait_for[waiter]:
                del self.wait_for[waiter]

    def release_all(self, tx_id: int) -> None:
        with self._cond:
            self._release_all_locked(tx_id)
            self._cond.notify_all()

    def active_holders(self, resource: str) -> dict[int, str]:
        with self._cond:
            entry = self._locks.get(resource)
            return dict(entry.holders) if entry else {}


# ---------------------------------------------------------------------------
# 3. Persistent WAL, Hash-Chained Audit Log, and ARIES Recovery (Lab 8)
# ---------------------------------------------------------------------------

BEGIN = "BEGIN"
UPDATE = "UPDATE"
COMMIT = "COMMIT"
ABORT = "ABORT"
CLR = "CLR"
END = "END"
CKPT_BEGIN = "CKPT_BEGIN"
CKPT_END = "CKPT_END"
REDOABLE = (UPDATE, CLR)


@dataclass(frozen=True)
class LogRecord:
    lsn: int
    kind: str
    tx_id: int | None = None
    prev_lsn: int | None = None
    page_id: str | None = None
    before: Any = None
    after: Any = None
    undo_next_lsn: int | None = None
    user: str | None = None
    att: tuple = ()
    dpt: tuple = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "lsn": self.lsn,
            "kind": self.kind,
            "tx_id": self.tx_id,
            "prev_lsn": self.prev_lsn,
            "page_id": self.page_id,
            "before": self.before,
            "after": self.after,
            "undo_next_lsn": self.undo_next_lsn,
            "user": self.user,
            "att": [list(x) for x in self.att],
            "dpt": [list(x) for x in self.dpt],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "LogRecord":
        return cls(
            lsn=int(data["lsn"]),
            kind=str(data["kind"]),
            tx_id=data.get("tx_id"),
            prev_lsn=data.get("prev_lsn"),
            page_id=data.get("page_id"),
            before=data.get("before"),
            after=data.get("after"),
            undo_next_lsn=data.get("undo_next_lsn"),
            user=data.get("user"),
            att=tuple(tuple(x) for x in data.get("att", ())),
            dpt=tuple(tuple(x) for x in data.get("dpt", ())),
        )


class LogManager:
    """Append-only WAL with optional durable JSONL file backing."""

    def __init__(self, wal_path: Path | None = None) -> None:
        self.wal_path = wal_path
        self.records: list[LogRecord] = []
        self.flushed_lsn = 0
        self.forces = 0
        if wal_path is not None and wal_path.exists():
            for line in wal_path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    self.records.append(LogRecord.from_dict(json.loads(line)))
            self.flushed_lsn = len(self.records)

    @property
    def last_lsn(self) -> int:
        return len(self.records)

    def append(self, kind: str, **fields: Any) -> LogRecord:
        rec = LogRecord(lsn=self.last_lsn + 1, kind=kind, **fields)
        self.records.append(rec)
        return rec

    def get(self, lsn: int) -> LogRecord:
        if not 1 <= lsn <= self.last_lsn:
            raise KeyError(f"no log record with LSN {lsn}")
        return self.records[lsn - 1]

    def flush(self, up_to: int | None = None) -> bool:
        target = self.last_lsn if up_to is None else min(up_to, self.last_lsn)
        if target <= self.flushed_lsn:
            return False
        if self.wal_path is not None:
            self.wal_path.parent.mkdir(parents=True, exist_ok=True)
            with self.wal_path.open("a", encoding="utf-8") as fh:
                for rec in self.records[self.flushed_lsn:target]:
                    fh.write(json.dumps(rec.to_dict(), separators=(",", ":")) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        self.flushed_lsn = target
        self.forces += 1
        return True

    def scan(self, start_lsn: int):
        for idx in range(max(start_lsn, 1) - 1, self.last_lsn):
            yield self.records[idx]

    def lose_tail(self) -> int:
        lost = self.last_lsn - self.flushed_lsn
        del self.records[self.flushed_lsn:]
        return lost


class AuditLog:
    """Append-only SHA-256 hash-chained audit trail."""

    GENESIS = "0" * 64

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self.entries: list[dict[str, Any]] = []
        if path is not None and path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    self.entries.append(json.loads(line))

    @staticmethod
    def _digest(body: dict[str, Any]) -> str:
        return hashlib.sha256(json.dumps(body, sort_keys=True).encode("utf-8")).hexdigest()

    def append(self, event: str, tx_id: int, user: str, **detail: Any) -> dict[str, Any]:
        body = {
            "seq": len(self.entries) + 1,
            "event": event,
            "tx_id": tx_id,
            "user": user,
            **detail,
            "prev_hash": self.entries[-1]["hash"] if self.entries else self.GENESIS,
        }
        entry = {**body, "hash": self._digest(body)}
        self.entries.append(entry)
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
        return entry

    def has(self, event: str, tx_id: int) -> bool:
        return any(e["event"] == event and e["tx_id"] == tx_id for e in self.entries)

    def verify(self) -> int | None:
        prev = self.GENESIS
        for entry in self.entries:
            body = {k: v for k, v in entry.items() if k != "hash"}
            if body.get("prev_hash") != prev or self._digest(body) != entry.get("hash"):
                return int(entry.get("seq", -1))
            prev = entry["hash"]
        return None


@dataclass(frozen=True)
class DiskPage:
    value: Any
    page_lsn: int


@dataclass
class Frame:
    value: Any
    page_lsn: int
    dirty: bool = False
    rec_lsn: int | None = None


@dataclass
class TxEntry:
    tx_id: int
    status: str  # "running" | "committed" | "aborting"
    last_lsn: int
    user: str | None = None


@dataclass
class RecoveryReport:
    checkpoint_lsn: int
    analysis_start: int
    analysis_scanned: int = 0
    att: dict[int, str] = field(default_factory=dict)
    dpt: dict[str, int] = field(default_factory=dict)
    winners: list[int] = field(default_factory=list)
    losers: list[int] = field(default_factory=list)
    redo_start: int | None = None
    redo_examined: int = 0
    redo_applied: list[int] = field(default_factory=list)
    redo_skipped: list[tuple[int, str]] = field(default_factory=list)
    undo_visited: list[int] = field(default_factory=list)
    clrs_written: list[int] = field(default_factory=list)
    audit_repaired: list[int] = field(default_factory=list)
    recovery_ms: float = 0.0
    complete: bool = False


class WALRecoveryEngine:
    """Steal / No-Force page engine with durable WAL, fuzzy checkpoints, and ARIES recovery."""

    def __init__(
        self,
        initial: Mapping[str, Any] | None = None,
        *,
        directory: str | Path | None = None,
        enforce_wal: bool = True,
    ) -> None:
        self.directory = Path(directory) if directory is not None else None
        if self.directory is not None:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._pages_path = self.directory / "pages.json"
            self._master_path = self.directory / "master.json"
            wal_path: Path | None = self.directory / "wal.jsonl"
            audit_path: Path | None = self.directory / "audit.jsonl"
        else:
            self._pages_path = self._master_path = None
            wal_path = audit_path = None

        self.disk: dict[str, DiskPage] = {}
        if self._pages_path is not None and self._pages_path.exists():
            raw = json.loads(self._pages_path.read_text(encoding="utf-8"))
            self.disk = {p: DiskPage(d["value"], int(d["page_lsn"])) for p, d in raw.items()}
        elif initial is not None:
            self.disk = {p: DiskPage(v, 0) for p, v in initial.items()}
            self._persist_disk()
        else:
            self.disk = {p: DiskPage(v, 0) for p, v in {"A": 100, "B": 200, "C": 300}.items()}
            self._persist_disk()

        self.log = LogManager(wal_path)
        self.audit = AuditLog(audit_path)
        self.master_lsn = 0
        if self._master_path is not None and self._master_path.exists():
            self.master_lsn = int(json.loads(self._master_path.read_text(encoding="utf-8"))["master_lsn"])
        self.enforce_wal = enforce_wal
        self.buffer: dict[str, Frame] = {}
        self.transactions: dict[int, TxEntry] = {}
        self.crashed = False
        self.crash_points: set[str] = set()
        self.page_writes = 0
        tx_ids = [r.tx_id for r in self.log.records if r.tx_id is not None]
        self._next_tx_id = max(tx_ids, default=0) + 1

    def _persist_disk(self) -> None:
        if self._pages_path is None:
            return
        tmp = self._pages_path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({p: {"value": pg.value, "page_lsn": pg.page_lsn} for p, pg in self.disk.items()}, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self._pages_path)

    def _persist_master(self) -> None:
        if self._master_path is None:
            return
        tmp = self._master_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"master_lsn": self.master_lsn}), encoding="utf-8")
        tmp.replace(self._master_path)

    def _require_running(self) -> None:
        if self.crashed:
            raise RuntimeError("system crashed; call recover() first")

    def _active(self, tx_id: int) -> TxEntry:
        self._require_running()
        entry = self.transactions.get(tx_id)
        if entry is None or entry.status != "running":
            raise RuntimeError(f"transaction {tx_id} is unknown or not running")
        return entry

    def _fetch(self, page_id: str) -> Frame:
        frame = self.buffer.get(page_id)
        if frame is None:
            if page_id not in self.disk:
                self.disk[page_id] = DiskPage(None, 0)
            stored = self.disk[page_id]
            frame = Frame(stored.value, stored.page_lsn)
            self.buffer[page_id] = frame
        return frame

    def _apply(self, page_id: str, lsn: int, value: Any) -> None:
        frame = self._fetch(page_id)
        frame.value = value
        frame.page_lsn = lsn
        if not frame.dirty:
            frame.dirty = True
            frame.rec_lsn = lsn

    def _crash_point(self, name: str) -> None:
        if name in self.crash_points:
            self.crash_points.discard(name)
            raise SimulatedCrash(name)

    def flush_page(self, page_id: str) -> bool:
        self._require_running()
        frame = self.buffer.get(page_id)
        if frame is None or not frame.dirty:
            return False
        if self.enforce_wal:
            self.log.flush(frame.page_lsn)  # WAL Rule 1: log before data page write
        self.disk[page_id] = DiskPage(frame.value, frame.page_lsn)
        self._persist_disk()
        frame.dirty = False
        frame.rec_lsn = None
        self.page_writes += 1
        return True

    def flush_all_pages(self) -> int:
        return sum(self.flush_page(p) for p in sorted(self.buffer))

    @property
    def dirty_page_table(self) -> dict[str, int]:
        return {p: f.rec_lsn for p, f in sorted(self.buffer.items()) if f.dirty and f.rec_lsn is not None}

    def disk_values(self) -> dict[str, Any]:
        return {p: pg.value for p, pg in sorted(self.disk.items())}

    def current_values(self) -> dict[str, Any]:
        vals = self.disk_values()
        vals.update({p: f.value for p, f in self.buffer.items()})
        return dict(sorted(vals.items()))

    def begin(self, user: str = "app") -> int:
        self._require_running()
        tx_id = self._next_tx_id
        self._next_tx_id += 1
        rec = self.log.append(BEGIN, tx_id=tx_id, user=user)
        self.transactions[tx_id] = TxEntry(tx_id, "running", rec.lsn, user)
        return tx_id

    def read(self, tx_id: int, page_id: str) -> Any:
        self._active(tx_id)
        return self._fetch(page_id).value

    def write(self, tx_id: int, page_id: str, value: Any) -> int:
        entry = self._active(tx_id)
        frame = self._fetch(page_id)
        rec = self.log.append(
            UPDATE, tx_id=tx_id, prev_lsn=entry.last_lsn,
            page_id=page_id, before=frame.value, after=value,
        )
        self._apply(page_id, rec.lsn, value)
        entry.last_lsn = rec.lsn
        return rec.lsn

    def commit(self, tx_id: int) -> int:
        entry = self._active(tx_id)
        rec = self.log.append(COMMIT, tx_id=tx_id, prev_lsn=entry.last_lsn)
        self.log.flush(rec.lsn)  # WAL Rule 2: force COMMIT record before acknowledging commit
        entry.status = "committed"
        entry.last_lsn = rec.lsn
        self._crash_point("commit:after-log-flush")
        self._audit_commit(tx_id, entry.user)
        self.log.append(END, tx_id=tx_id, prev_lsn=rec.lsn)
        self.log.flush()
        del self.transactions[tx_id]
        return rec.lsn

    def abort(self, tx_id: int, *, max_clrs: int | None = None) -> int:
        entry = self._active(tx_id)
        rec = self.log.append(ABORT, tx_id=tx_id, prev_lsn=entry.last_lsn)
        entry.status = "aborting"
        entry.last_lsn = rec.lsn
        written = 0
        next_lsn: int | None = rec.lsn
        while next_lsn is not None:
            if max_clrs is not None and written >= max_clrs:
                return written
            next_lsn, clr = self._undo_step(self.log.get(next_lsn), entry)
            written += clr is not None
        self._finish_abort(entry, actor="application")
        return written

    def _undo_step(self, record: LogRecord, entry: TxEntry) -> tuple[int | None, LogRecord | None]:
        if record.kind == UPDATE:
            clr = self.log.append(
                CLR, tx_id=record.tx_id, prev_lsn=entry.last_lsn,
                page_id=record.page_id, after=record.before, undo_next_lsn=record.prev_lsn,
            )
            self._apply(record.page_id, clr.lsn, record.before)
            entry.last_lsn = clr.lsn
            return record.prev_lsn, clr
        if record.kind == CLR:
            return record.undo_next_lsn, None
        if record.kind == BEGIN:
            return None, None
        return record.prev_lsn, None

    def _finish_abort(self, entry: TxEntry, *, actor: str) -> None:
        self.log.append(END, tx_id=entry.tx_id, prev_lsn=entry.last_lsn)
        event = "ABORT" if actor == "application" else "RECOVERY_ROLLBACK"
        self.audit.append(event, entry.tx_id, self._user_of(entry), actor=actor)
        del self.transactions[entry.tx_id]

    def _user_of(self, entry: TxEntry) -> str:
        if entry.user is not None:
            return entry.user
        for rec in self.log.records:
            if rec.kind == BEGIN and rec.tx_id == entry.tx_id:
                entry.user = rec.user
                return rec.user or "unknown"
        return "unknown"

    def _audit_commit(self, tx_id: int, user: str | None) -> None:
        if self.audit.has("COMMIT", tx_id):
            return
        updates = [r for r in self.log.records if r.tx_id == tx_id and r.kind == UPDATE]
        commit = next(r for r in self.log.records if r.tx_id == tx_id and r.kind == COMMIT)
        who = user or "unknown"
        for rec in updates:
            self.audit.append("UPDATE", tx_id, who, page=rec.page_id, before=rec.before, after=rec.after, lsn=rec.lsn)
        self.audit.append("COMMIT", tx_id, who, lsn=commit.lsn)

    def checkpoint(self, *, flush_dirty: bool = False) -> int:
        self._require_running()
        if flush_dirty:
            self.flush_all_pages()
        ckpt_begin = self.log.append(CKPT_BEGIN)
        att = tuple((t, e.status, e.last_lsn) for t, e in sorted(self.transactions.items()))
        dpt = tuple(self.dirty_page_table.items())
        ckpt_end = self.log.append(CKPT_END, att=att, dpt=dpt)
        self.log.flush(ckpt_end.lsn)
        self.master_lsn = ckpt_begin.lsn
        self._persist_master()
        return ckpt_begin.lsn

    def crash(self) -> dict[str, int]:
        lost_dirty = sum(1 for f in self.buffer.values() if f.dirty)
        lost_records = self.log.lose_tail()
        self.buffer.clear()
        self.transactions.clear()
        self.crash_points.clear()
        self.crashed = True
        return {"lost_log_records": lost_records, "lost_dirty_pages": lost_dirty}

    def recover(self, *, undo_limit: int | None = None) -> RecoveryReport:
        if not self.crashed:
            raise RuntimeError("recover() is only valid after crash()")
        t0 = time.perf_counter_ns()
        report = RecoveryReport(checkpoint_lsn=self.master_lsn, analysis_start=self.master_lsn or 1)
        self._analysis(report)
        self._redo(report)
        self._undo(report, undo_limit)
        if report.complete:
            self.log.flush()
            self.crashed = False
            if self.directory is not None:
                self.flush_all_pages()
        tx_ids = [r.tx_id for r in self.log.records if r.tx_id is not None]
        self._next_tx_id = max(tx_ids, default=0) + 1
        report.recovery_ms = (time.perf_counter_ns() - t0) / 1e6
        return report

    def _analysis(self, report: RecoveryReport) -> None:
        att: dict[int, TxEntry] = {}
        dpt: dict[str, int] = {}
        for rec in self.log.scan(report.analysis_start):
            report.analysis_scanned += 1
            if rec.kind == CKPT_END:
                for tx_id, status, last_lsn in rec.att:
                    att.setdefault(tx_id, TxEntry(tx_id, status, last_lsn))
                for page_id, rec_lsn in rec.dpt:
                    dpt.setdefault(page_id, rec_lsn)
                continue
            if rec.tx_id is None:
                continue
            entry = att.setdefault(rec.tx_id, TxEntry(rec.tx_id, "running", rec.lsn))
            entry.last_lsn = rec.lsn
            if rec.kind == BEGIN:
                entry.user = rec.user
            elif rec.kind == COMMIT:
                entry.status = "committed"
            elif rec.kind == ABORT:
                entry.status = "aborting"
            elif rec.kind == END:
                del att[rec.tx_id]
            if rec.kind in REDOABLE:
                dpt.setdefault(rec.page_id, rec.lsn)

        report.att = {t: e.status for t, e in sorted(att.items())}
        report.dpt = dict(sorted(dpt.items()))
        self.transactions = att
        self._recovery_dpt = dpt

        for tx_id, entry in sorted(att.items()):
            if entry.status == "committed":
                if not self.audit.has("COMMIT", tx_id):
                    self._audit_commit(tx_id, self._user_of(entry))
                    report.audit_repaired.append(tx_id)
                self.log.append(END, tx_id=tx_id, prev_lsn=entry.last_lsn)
                del self.transactions[tx_id]
                report.winners.append(tx_id)
            else:
                if entry.status == "running":
                    ab = self.log.append(ABORT, tx_id=tx_id, prev_lsn=entry.last_lsn)
                    entry.status = "aborting"
                    entry.last_lsn = ab.lsn
                report.losers.append(tx_id)

    def _redo(self, report: RecoveryReport) -> None:
        dpt = self._recovery_dpt
        if not dpt:
            return
        report.redo_start = min(dpt.values())
        for rec in self.log.scan(report.redo_start):
            if rec.kind not in REDOABLE:
                continue
            report.redo_examined += 1
            page_id = rec.page_id
            if page_id not in dpt:
                report.redo_skipped.append((rec.lsn, "page not in DPT"))
                continue
            if rec.lsn < dpt[page_id]:
                report.redo_skipped.append((rec.lsn, "LSN < recLSN"))
                continue
            frame = self._fetch(page_id)
            if frame.page_lsn >= rec.lsn:
                report.redo_skipped.append((rec.lsn, "pageLSN >= LSN"))
                continue
            frame.value = rec.after
            frame.page_lsn = rec.lsn
            if not frame.dirty:
                frame.dirty = True
                frame.rec_lsn = dpt[page_id]
            report.redo_applied.append(rec.lsn)

    def _undo(self, report: RecoveryReport, undo_limit: int | None) -> None:
        heap = [-e.last_lsn for e in self.transactions.values()]
        heapq.heapify(heap)
        while heap:
            if undo_limit is not None and len(report.clrs_written) >= undo_limit:
                return
            rec = self.log.get(-heapq.heappop(heap))
            entry = self.transactions[rec.tx_id]
            report.undo_visited.append(rec.lsn)
            next_lsn, clr = self._undo_step(rec, entry)
            if clr is not None:
                report.clrs_written.append(clr.lsn)
            if next_lsn is None:
                self._finish_abort(entry, actor="recovery")
            else:
                heapq.heappush(heap, -next_lsn)
        report.complete = True
