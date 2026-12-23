"""M5 Distributed Layer: Sharding, Replication, Raft, Two-Phase Commit, and Exact Vector Search.

Aligned with CSAI 302 Lab 9 using only the Python standard library.
Implements the mandatory exact top-k vector-search baseline (no optional ANN/embeddings bonus).
"""
from __future__ import annotations

import bisect
import hashlib
import json
import math
import random
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from .database import MediaDatabase

# ---------------------------------------------------------------------------
# 1. Sharding & Replication (Lab 9 partitioning.py)
# ---------------------------------------------------------------------------

def stable_hash(text: str) -> int:
    """Deterministic 64-bit hash identical across runs and platforms."""
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big")


class RangePartitioner:
    def __init__(self, boundaries: list[int], names: list[str]) -> None:
        if len(names) != len(boundaries) + 1 or boundaries != sorted(boundaries):
            raise ValueError("need one more shard name than sorted boundaries")
        self.boundaries = list(boundaries)
        self.names = list(names)

    def shard_for(self, key: int) -> str:
        return self.names[bisect.bisect_right(self.boundaries, key)]

    def shards_for_range(self, low: int, high: int) -> list[str]:
        first = bisect.bisect_right(self.boundaries, low)
        last = bisect.bisect_right(self.boundaries, high)
        return self.names[first:last + 1]

    def split(self, name: str, at: int, new_name: str) -> "RangePartitioner":
        i = self.names.index(name)
        return RangePartitioner(
            self.boundaries[:i] + [at] + self.boundaries[i:],
            self.names[:i + 1] + [new_name] + self.names[i + 1:],
        )


class HashPartitioner:
    def __init__(self, names: list[str]) -> None:
        if not names:
            raise ValueError("need at least one shard")
        self.names = list(names)

    def shard_for(self, key: Any) -> str:
        return self.names[stable_hash(str(key)) % len(self.names)]

    def shards_for_range(self, low: Any, high: Any) -> list[str]:
        return list(self.names)


class ConsistentHashRing:
    """Consistent hashing with virtual nodes and clockwise replica preference lists."""

    def __init__(self, names: Iterable[str], vnodes: int = 100) -> None:
        if vnodes < 1:
            raise ValueError("vnodes must be >= 1")
        self.vnodes = vnodes
        self.points: list[int] = []
        self.owner: dict[int, str] = {}
        for name in names:
            self.add(name)

    def add(self, name: str) -> None:
        for i in range(self.vnodes):
            pt = stable_hash(f"{name}#{i}")
            if pt not in self.owner:
                self.owner[pt] = name
                bisect.insort(self.points, pt)

    def remove(self, name: str) -> None:
        self.points = [p for p in self.points if self.owner[p] != name]
        self.owner = {p: n for p, n in self.owner.items() if n != name}

    @property
    def names(self) -> list[str]:
        return sorted(set(self.owner.values()))

    def shard_for(self, key: Any) -> str:
        if not self.points:
            raise RuntimeError("consistent hash ring has no nodes")
        i = bisect.bisect_left(self.points, stable_hash(str(key))) % len(self.points)
        return self.owner[self.points[i]]

    def preference_list(self, key: Any, n: int) -> list[str]:
        if n > len(self.names):
            raise ValueError("not enough nodes for requested replication factor")
        i = bisect.bisect_left(self.points, stable_hash(str(key)))
        chosen: list[str] = []
        while len(chosen) < n:
            node = self.owner[self.points[i % len(self.points)]]
            if node not in chosen:
                chosen.append(node)
            i += 1
        return chosen


def distribution_load(keys: Iterable[Any], partitioner: Any) -> Counter:
    return Counter(partitioner.shard_for(k) for k in keys)


def distribution_skew(counts: Counter, names: list[str]) -> float:
    vals = [counts.get(n, 0) for n in names]
    avg = sum(vals) / len(vals)
    return max(vals) / avg if avg > 0 else 0.0


def moved_fraction(keys: list[Any], before: Any, after: Any) -> float:
    if not keys:
        return 0.0
    return sum(before.shard_for(k) != after.shard_for(k) for k in keys) / len(keys)


# ---------------------------------------------------------------------------
# 2. Raft Consensus (Lab 9 raft.py: leader election, AppendEntries, majority)
# ---------------------------------------------------------------------------

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


@dataclass(frozen=True)
class Entry:
    term: int
    command: tuple | None  # ("set", key, value) or None for leader no-op


@dataclass
class Message:
    kind: str  # RequestVote | Vote | Append | AppendReply
    src: str
    dst: str
    term: int
    last_log_index: int = 0
    last_log_term: int = 0
    granted: bool = False
    prev_index: int = 0
    prev_term: int = 0
    entries: tuple = ()
    leader_commit: int = 0
    success: bool = False
    match_index: int = 0


class Network:
    def __init__(self, rng: random.Random, delay: tuple[int, int] = (5, 15)) -> None:
        self.rng = rng
        self.delay = delay
        self.groups: list[set[str]] | None = None
        self.in_flight: list[tuple[int, int, Message]] = []
        self.sent = 0
        self.dropped = 0
        self._seq = 0

    def connected(self, a: str, b: str) -> bool:
        if self.groups is None:
            return True
        return any(a in g and b in g for g in self.groups)

    def send(self, message: Message, now: int) -> None:
        self.sent += 1
        if not self.connected(message.src, message.dst):
            self.dropped += 1
            return
        self._seq += 1
        self.in_flight.append((now + self.rng.randint(*self.delay), self._seq, message))

    def due(self, now: int) -> list[Message]:
        ready = sorted((m for m in self.in_flight if m[0] <= now), key=lambda x: (x[0], x[1]))
        self.in_flight = [m for m in self.in_flight if m[0] > now]
        delivered = []
        for _, _, msg in ready:
            if self.connected(msg.src, msg.dst):
                delivered.append(msg)
            else:
                self.dropped += 1
        return delivered


class RaftNode:
    def __init__(self, node_id: str, peers: list[str], cluster: "RaftCluster") -> None:
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.cluster = cluster
        # Persistent state
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[Entry] = []
        # Volatile state
        self.state = FOLLOWER
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.kv: dict[str, Any] = {}
        self.votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.last_ack: dict[str, int] = {}
        self.election_deadline = 0
        self.next_heartbeat = 0
        self.reset_election_timer(0)

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def term_at(self, index: int) -> int:
        return self.log[index - 1].term if index > 0 else 0

    def reset_election_timer(self, now: int) -> None:
        self.election_deadline = now + self.cluster.rng.randint(*self.cluster.election_timeout)

    def send(self, now: int, **fields: Any) -> None:
        self.cluster.network.send(Message(src=self.id, term=self.current_term, **fields), now)

    def become_follower(self, term: int, now: int) -> None:
        if self.state == LEADER:
            self.cluster.event(now, f"{self.id} steps down (saw term {term})")
            self.reset_election_timer(now)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.state = FOLLOWER

    def apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            cmd = self.log[self.last_applied - 1].command
            if cmd is not None:
                _, key, value = cmd
                self.kv[key] = value

    def tick(self, now: int) -> None:
        if self.state == LEADER:
            if now >= self.next_heartbeat:
                self.broadcast_append(now)
        elif now >= self.election_deadline:
            self.start_election(now)

    def start_election(self, now: int) -> None:
        self.current_term += 1
        self.state = CANDIDATE
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self.reset_election_timer(now)
        self.cluster.elections += 1
        self.cluster.event(now, f"{self.id} starts election for term {self.current_term}")
        for peer in self.peers:
            self.send(now, kind="RequestVote", dst=peer,
                      last_log_index=self.last_log_index, last_log_term=self.last_log_term)
        self.maybe_win(now)

    def maybe_win(self, now: int) -> None:
        if self.state == CANDIDATE and len(self.votes) >= self.majority:
            self.state = LEADER
            self.leader_id = self.id
            self.cluster.record_leader(self.current_term, self.id, now)
            self.log.append(Entry(self.current_term, None))  # leader no-op
            self.next_index = {p: self.last_log_index for p in self.peers}
            self.match_index = {p: 0 for p in self.peers}
            self.last_ack = {p: now for p in self.peers}
            self.broadcast_append(now)

    def broadcast_append(self, now: int) -> None:
        self.next_heartbeat = now + self.cluster.heartbeat_interval
        for peer in self.peers:
            prev = self.next_index[peer] - 1
            self.send(now, kind="Append", dst=peer, prev_index=prev, prev_term=self.term_at(prev),
                      entries=tuple(self.log[prev:]), leader_commit=self.commit_index)
        self.advance_commit(now)

    def advance_commit(self, now: int) -> None:
        for n in range(self.last_log_index, self.commit_index, -1):
            if self.log[n - 1].term != self.current_term:
                break
            replicas = 1 + sum(1 for p in self.peers if self.match_index[p] >= n)
            if replicas >= self.majority:
                self.commit_index = n
                self.cluster.event(now, f"{self.id} commits index {n} (term {self.current_term})")
                self.apply_committed()
                break

    def has_lease(self, now: int) -> bool:
        if self.state != LEADER:
            return False
        window = self.cluster.election_timeout[0]
        fresh = 1 + sum(1 for p in self.peers if now - self.last_ack[p] <= window)
        return fresh >= self.majority

    def receive(self, m: Message, now: int) -> None:
        if m.term > self.current_term:
            self.become_follower(m.term, now)
        getattr(self, f"on_{m.kind}")(m, now)

    def on_RequestVote(self, m: Message, now: int) -> None:
        up_to_date = (m.last_log_term, m.last_log_index) >= (self.last_log_term, self.last_log_index)
        granted = (m.term == self.current_term and self.voted_for in (None, m.src) and up_to_date)
        if granted:
            self.voted_for = m.src
            self.reset_election_timer(now)
        self.send(now, kind="Vote", dst=m.src, granted=granted)

    def on_Vote(self, m: Message, now: int) -> None:
        if self.state == CANDIDATE and m.term == self.current_term and m.granted:
            self.votes.add(m.src)
            self.maybe_win(now)

    def on_Append(self, m: Message, now: int) -> None:
        if m.term < self.current_term:
            self.send(now, kind="AppendReply", dst=m.src, success=False)
            return
        if self.state != FOLLOWER:
            self.become_follower(m.term, now)
        self.leader_id = m.src
        self.reset_election_timer(now)
        if m.prev_index > self.last_log_index or self.term_at(m.prev_index) != m.prev_term:
            self.send(now, kind="AppendReply", dst=m.src, success=False)
            return
        for offset, entry in enumerate(m.entries):
            idx = m.prev_index + 1 + offset
            if idx <= self.last_log_index and self.log[idx - 1].term != entry.term:
                del self.log[idx - 1:]
            if idx > self.last_log_index:
                self.log.append(entry)
        match = m.prev_index + len(m.entries)
        if m.leader_commit > self.commit_index:
            self.commit_index = min(m.leader_commit, match)
            self.apply_committed()
        self.send(now, kind="AppendReply", dst=m.src, success=True, match_index=match)

    def on_AppendReply(self, m: Message, now: int) -> None:
        if self.state != LEADER or m.term != self.current_term:
            return
        self.last_ack[m.src] = now
        if m.success:
            self.match_index[m.src] = max(self.match_index[m.src], m.match_index)
            self.next_index[m.src] = self.match_index[m.src] + 1
            self.advance_commit(now)
        else:
            self.next_index[m.src] = max(1, self.next_index[m.src] - 1)


class RaftCluster:
    """Deterministic Raft consensus cluster."""

    def __init__(
        self,
        node_ids: tuple[str, ...] = ("A", "B", "C", "D", "E"),
        *,
        seed: int = 9,
        election_timeout: tuple[int, int] = (150, 300),
        heartbeat_interval: int = 50,
        delay: tuple[int, int] = (5, 15),
    ) -> None:
        self.rng = random.Random(seed)
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.network = Network(self.rng, delay)
        self.now = 0
        self.events: list[tuple[int, str]] = []
        self.leaders_by_term: dict[int, set[str]] = {}
        self.elections = 0
        self.stopped: set[str] = set()
        self.nodes = {nid: RaftNode(nid, list(node_ids), self) for nid in node_ids}

    def event(self, now: int, text: str) -> None:
        self.events.append((now, text))

    def record_leader(self, term: int, node_id: str, now: int) -> None:
        self.leaders_by_term.setdefault(term, set()).add(node_id)
        self.event(now, f"{node_id} becomes LEADER of term {term}")

    def election_safety(self) -> bool:
        return all(len(ids) == 1 for ids in self.leaders_by_term.values())

    def step(self) -> None:
        self.now += 1
        for msg in self.network.due(self.now):
            if msg.dst not in self.stopped:
                self.nodes[msg.dst].receive(msg, self.now)
        for nid in sorted(self.nodes):
            if nid not in self.stopped:
                self.nodes[nid].tick(self.now)

    def run(self, ticks: int) -> None:
        for _ in range(ticks):
            self.step()

    def run_until(self, condition, limit: int = 5000) -> bool:
        for _ in range(limit):
            if condition():
                return True
            self.step()
        return condition()

    def partition(self, *groups: Iterable[str]) -> None:
        self.network.groups = [set(g) for g in groups]
        self.event(self.now, "PARTITION " + " | ".join("".join(sorted(g)) for g in self.network.groups))

    def heal(self) -> None:
        self.network.groups = None
        self.event(self.now, "HEAL")

    def stop(self, node_id: str) -> None:
        self.stopped.add(node_id)
        self.event(self.now, f"{node_id} STOPS")

    def start(self, node_id: str) -> None:
        old = self.nodes[node_id]
        node = RaftNode(node_id, list(self.nodes), self)
        node.current_term, node.voted_for, node.log = old.current_term, old.voted_for, old.log
        node.reset_election_timer(self.now)
        self.nodes[node_id] = node
        self.stopped.discard(node_id)
        self.event(self.now, f"{node_id} RESTARTS (term {node.current_term})")

    def leaders(self) -> list[str]:
        return sorted(n for n, node in self.nodes.items() if node.state == LEADER and n not in self.stopped)

    def write(self, node_id: str, key: str, value: Any) -> int | None:
        node = self.nodes[node_id]
        if node_id in self.stopped or node.state != LEADER:
            return None
        node.log.append(Entry(node.current_term, ("set", key, value)))
        return node.last_log_index

    def is_committed(self, node_id: str, index: int, term: int) -> bool:
        node = self.nodes[node_id]
        return node.commit_index >= index and node.term_at(index) == term

    def read(self, node_id: str, key: str, *, linearizable: bool = True) -> Any:
        node = self.nodes[node_id]
        if linearizable and not node.has_lease(self.now):
            raise RuntimeError(f"{node_id} cannot serve a linearizable read (no leader lease)")
        return node.kv.get(key)


# ---------------------------------------------------------------------------
# 3. Two-Phase Commit with Presumed Abort (Lab 9 two_phase_commit.py)
# ---------------------------------------------------------------------------

class TwoPCSimulatedCrash(Exception):
    pass


class Participant:
    """One shard participant with durable log, volatile locks, and staged writes."""

    def __init__(self, name: str, balances: dict[str, int]) -> None:
        self.name = name
        self.data = dict(balances)
        self.log: list[tuple] = []
        self.locks: dict[str, str] = {}
        self.staged: dict[str, dict[str, int]] = {}
        self.up = True
        self.vote_no_next = False

    def _require_up(self) -> None:
        if not self.up:
            raise ConnectionError(f"{self.name} is down")

    def prepare(self, tx: str, deltas: dict[str, int]) -> str:
        self._require_up()
        writes: dict[str, int] = {}
        for acct, delta in deltas.items():
            holder = self.locks.get(acct)
            new_val = self.data.get(acct, 0) + delta
            if (holder not in (None, tx)) or new_val < 0 or self.vote_no_next:
                self.vote_no_next = False
                return "NO"
            writes[acct] = new_val
        for acct in writes:
            self.locks[acct] = tx
        self.staged[tx] = writes
        self.log.append(("PREPARED", tx, dict(writes)))
        return "YES"

    def commit(self, tx: str) -> None:
        self._require_up()
        if ("COMMIT", tx) in self.log:
            return
        self.data.update(self.staged.pop(tx, {}))
        self.log.append(("COMMIT", tx))
        self._unlock(tx)

    def abort(self, tx: str) -> None:
        self._require_up()
        if ("ABORT", tx) in self.log:
            return
        self.staged.pop(tx, None)
        self.log.append(("ABORT", tx))
        self._unlock(tx)

    def _unlock(self, tx: str) -> None:
        self.locks = {row: h for row, h in self.locks.items() if h != tx}

    def in_doubt(self) -> list[str]:
        prepared = [r[1] for r in self.log if r[0] == "PREPARED"]
        decided = {r[1] for r in self.log if r[0] in ("COMMIT", "ABORT")}
        return [tx for tx in prepared if tx not in decided]

    def crash(self) -> None:
        self.up = False
        self.locks.clear()
        self.staged.clear()

    def restart(self) -> list[str]:
        self.up = True
        doubt = self.in_doubt()
        for rec in self.log:
            if rec[0] == "PREPARED" and rec[1] in doubt:
                self.staged[rec[1]] = dict(rec[2])
                for row in rec[2]:
                    self.locks[row] = rec[1]
        return doubt

    def ask_coordinator(self, coordinator: "TwoPhaseCommitCoordinator") -> dict[str, str]:
        outcomes: dict[str, str] = {}
        for tx in self.in_doubt():
            decision = coordinator.decision(tx)
            (self.commit if decision == "COMMIT" else self.abort)(tx)
            outcomes[tx] = decision
        return outcomes


class TwoPhaseCommitCoordinator:
    def __init__(self, participants: dict[str, Participant]) -> None:
        self.participants = participants
        self.log: list[tuple] = []
        self.up = True
        self.crash_at: str | None = None
        self.messages = 0

    def _maybe_crash(self, point: str) -> None:
        if self.crash_at == point:
            self.crash_at = None
            self.up = False
            raise TwoPCSimulatedCrash(point)

    def decision(self, tx: str) -> str:
        if not self.up:
            raise ConnectionError("coordinator is down")
        for rec in self.log:
            if rec[0] in ("COMMIT", "ABORT") and rec[1] == tx:
                return rec[0]
        return "ABORT"  # presumed abort

    def run(self, tx: str, plan: dict[str, dict[str, int]]) -> str:
        if not self.up:
            raise ConnectionError("coordinator is down")
        votes: dict[str, str] = {}
        for name, deltas in plan.items():
            self.messages += 2
            try:
                votes[name] = self.participants[name].prepare(tx, deltas)
            except ConnectionError:
                votes[name] = "NO"
        self._maybe_crash("after-prepare")
        if all(v == "YES" for v in votes.values()):
            self.log.append(("COMMIT", tx, tuple(plan)))
            self._maybe_crash("after-decision")
            acked = []
            for i, name in enumerate(plan):
                acked.append(self._send(name, tx, "COMMIT"))
                if i == 0:
                    self._maybe_crash("after-first-commit")
            if all(acked):
                self.log.append(("END", tx))
            return "COMMIT"
        for name, vote in votes.items():
            if vote == "YES":
                self._send(name, tx, "ABORT")
        return "ABORT"

    def _send(self, name: str, tx: str, decision: str) -> bool:
        self.messages += 2
        try:
            part = self.participants[name]
            (part.commit if decision == "COMMIT" else part.abort)(tx)
            return True
        except ConnectionError:
            return False

    def restart(self) -> list[str]:
        self.up = True
        ended = {r[1] for r in self.log if r[0] == "END"}
        resent = []
        for rec in self.log:
            if rec[0] == "COMMIT" and rec[1] not in ended:
                if all(self._send(name, rec[1], "COMMIT") for name in rec[2]):
                    self.log.append(("END", rec[1]))
                resent.append(rec[1])
        return resent


# ---------------------------------------------------------------------------
# 4. Exact Vector-Search Baseline (Mandatory M5; pure Python, zero deps)
# ---------------------------------------------------------------------------

def cosine_similarity(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        raise ValueError("cannot compute cosine similarity for zero vector")
    return dot / (na * nb)


def euclidean_distance(a: list[float], b: list[float]) -> float:
    return math.sqrt(sum((x - y) * (x - y) for x, y in zip(a, b)))


class VectorStore:
    """Fixed-dimensional vector store with exact top-k similarity search (cosine or euclidean)."""

    def __init__(self, dim: int, path: str | Path | None = None) -> None:
        if dim < 1:
            raise ValueError("vector dimension must be >= 1")
        self.dim = dim
        self.path = Path(path) if path is not None else None
        self.vectors: dict[str, list[float]] = {}
        self.metadata: dict[str, dict[str, Any]] = {}
        self.distance_count = 0
        if self.path is not None and self.path.exists():
            self._load()

    def _validate(self, vec: Iterable[float]) -> list[float]:
        out = [float(x) for x in vec]
        if len(out) != self.dim:
            raise ValueError(f"expected vector of dimension {self.dim}, got {len(out)}")
        return out

    def add(self, record_id: str, vector: Iterable[float], metadata: dict[str, Any] | None = None) -> None:
        self.vectors[str(record_id)] = self._validate(vector)
        if metadata is not None:
            self.metadata[str(record_id)] = dict(metadata)

    def delete(self, record_id: str) -> None:
        self.vectors.pop(str(record_id), None)
        self.metadata.pop(str(record_id), None)

    def search_exact(
        self,
        query: Iterable[float],
        k: int = 5,
        metric: str = "cosine",
    ) -> list[tuple[str, float]]:
        """Exact full-scan top-k search.

        Returns [(record_id, score), ...] ordered best-first:
        - cosine: higher similarity is better
        - euclidean: smaller distance is better
        """
        if k < 1:
            raise ValueError("k must be >= 1")
        if metric not in ("cosine", "euclidean"):
            raise ValueError(f"unsupported metric: {metric!r}")
        q = self._validate(query)
        scored: list[tuple[str, float]] = []
        for rec_id, vec in self.vectors.items():
            self.distance_count += 1
            if metric == "cosine":
                score = cosine_similarity(q, vec)
            else:
                score = euclidean_distance(q, vec)
            scored.append((rec_id, score))
        if metric == "cosine":
            scored.sort(key=lambda pair: (-pair[1], pair[0]))
        else:
            scored.sort(key=lambda pair: (pair[1], pair[0]))
        return scored[:k]

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"dim": self.dim, "vectors": self.vectors, "metadata": self.metadata}),
            encoding="utf-8",
        )
        tmp.replace(self.path)

    def _load(self) -> None:
        assert self.path is not None
        raw = json.loads(self.path.read_text(encoding="utf-8"))
        if int(raw["dim"]) != self.dim:
            raise ValueError(f"stored dim {raw['dim']} != requested dim {self.dim}")
        self.vectors = {k: [float(x) for x in v] for k, v in raw["vectors"].items()}
        self.metadata = dict(raw.get("metadata", {}))

    def __len__(self) -> int:
        return len(self.vectors)


# ---------------------------------------------------------------------------
# 5. Real MediaDatabase Shard 2PC Participant (connects 2PC to actual storage)
# ---------------------------------------------------------------------------

class MediaDBShardParticipant:
    """Two-Phase Commit participant backed by a real MediaDatabase shard + durable 2PC log."""

    def __init__(self, name: str, db: MediaDatabase) -> None:
        self.name = name
        self.db = db
        self._log_path = db.root / "2pc_participant.jsonl"
        self.log: list[tuple] = []
        self.locks: dict[str, str] = {}
        self.staged: dict[str, dict[str, dict[str, Any] | None]] = {}
        self.up = True
        self.vote_no_next = False
        if self._log_path.exists():
            for line in self._log_path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    self.log.append(tuple(json.loads(line)))

    def _append_log(self, entry: tuple) -> None:
        self.log.append(entry)
        self._log_path.parent.mkdir(parents=True, exist_ok=True)
        with self._log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(list(entry), separators=(",", ":")) + "\n")

    def _require_up(self) -> None:
        if not self.up:
            raise ConnectionError(f"shard {self.name} is down")

    def prepare(self, tx: str, ops: dict[str, Any]) -> str:
        """Validate constraints against real MediaDatabase rows, lock keys, and force PREPARED log.

        Supported ops:
          - {"delta": {media_id: {field: int_delta}}}
          - {"put": {media_id: row_dict}}
          - {"delete": [media_id, ...]}
        """
        self._require_up()
        if self.vote_no_next:
            self.vote_no_next = False
            return "NO"
        staged_rows: dict[str, dict[str, Any] | None] = {}
        for media_id, deltas in ops.get("delta", {}).items():
            if self.locks.get(media_id) not in (None, tx):
                return "NO"
            found = self.db.select("media_id", media_id, use_index=True)
            if not found:
                return "NO"
            updated = dict(found[0])
            for field, delta in deltas.items():
                new_val = updated[field] + delta
                if new_val < 0:
                    return "NO"
                updated[field] = new_val
            staged_rows[media_id] = updated
        for media_id, row in ops.get("put", {}).items():
            if self.locks.get(media_id) not in (None, tx):
                return "NO"
            try:
                self.db._validate_row(row)
            except (ValueError, TypeError):
                return "NO"
            staged_rows[media_id] = dict(row)
        for media_id in ops.get("delete", []):
            if self.locks.get(media_id) not in (None, tx):
                return "NO"
            staged_rows[media_id] = None

        for media_id in staged_rows:
            self.locks[media_id] = tx
        self.staged[tx] = staged_rows
        self._append_log(("PREPARED", tx, staged_rows))
        return "YES"

    def commit(self, tx: str) -> None:
        self._require_up()
        if any(r[0] == "COMMIT" and r[1] == tx for r in self.log):
            return
        rows = self.staged.pop(tx, {})
        if rows:
            db_tx = self.db.tx_begin(user=f"2pc:{tx}")
            for media_id, row in rows.items():
                if row is None:
                    self.db.tx_delete(db_tx, media_id)
                else:
                    self.db.tx_write(db_tx, row)
            self.db.tx_commit(db_tx)
        self._append_log(("COMMIT", tx))
        self._unlock(tx)

    def abort(self, tx: str) -> None:
        self._require_up()
        if any(r[0] == "ABORT" and r[1] == tx for r in self.log):
            return
        self.staged.pop(tx, None)
        self._append_log(("ABORT", tx))
        self._unlock(tx)

    def _unlock(self, tx: str) -> None:
        self.locks = {k: h for k, h in self.locks.items() if h != tx}

    def in_doubt(self) -> list[str]:
        prepared = [r[1] for r in self.log if r[0] == "PREPARED"]
        decided = {r[1] for r in self.log if r[0] in ("COMMIT", "ABORT")}
        return [tx for tx in prepared if tx not in decided]

    def crash(self) -> None:
        self.up = False
        self.locks.clear()
        self.staged.clear()

    def restart(self) -> list[str]:
        self.up = True
        doubt = set(self.in_doubt())
        for rec in self.log:
            if rec[0] == "PREPARED" and rec[1] in doubt:
                self.staged[rec[1]] = dict(rec[2])
                for media_id in rec[2]:
                    self.locks[media_id] = rec[1]
        return self.in_doubt()

    def ask_coordinator(self, coordinator: TwoPhaseCommitCoordinator) -> dict[str, str]:
        outcomes: dict[str, str] = {}
        for tx in self.in_doubt():
            decision = coordinator.decision(tx)
            (self.commit if decision == "COMMIT" else self.abort)(tx)
            outcomes[tx] = decision
        return outcomes


# ---------------------------------------------------------------------------
# 6. Integrated Sharded & Replicated MediaDB Cluster (M1-M5 together)
# ---------------------------------------------------------------------------

class ShardedMediaCluster:
    """Runs multiple real MediaDatabase shards with consistent hashing, replication, Raft, 2PC & vectors."""

    def __init__(
        self,
        root: str | Path,
        shard_names: list[str] | None = None,
        *,
        replication_factor: int = 2,
        vector_dim: int = 8,
        seed: int = 302,
    ) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.shard_names = list(shard_names or ["shard_0", "shard_1", "shard_2"])
        if not 1 <= replication_factor <= len(self.shard_names):
            raise ValueError("replication_factor must be in [1, num_shards]")
        self.replication_factor = replication_factor
        self.ring = ConsistentHashRing(self.shard_names, vnodes=64)
        self.shards: dict[str, MediaDatabase] = {}
        self.participants: dict[str, MediaDBShardParticipant] = {}
        self.vectors: dict[str, VectorStore] = {}
        self.online: dict[str, bool] = {}
        for name in self.shard_names:
            db = MediaDatabase(self.root / name, cache_pages=8, policy="LRU")
            if "media_id" not in db.indexes:
                db.create_index("media_id", "bplus")
            self.shards[name] = db
            self.participants[name] = MediaDBShardParticipant(name, db)
            self.vectors[name] = VectorStore(vector_dim, path=self.root / name / "vectors.json")
            self.online[name] = True
        self.coordinator = TwoPhaseCommitCoordinator(self.participants)  # type: ignore[arg-type]
        self.raft = RaftCluster(tuple(self.shard_names), seed=seed)
        self.raft.run_until(lambda: len(self.raft.leaders()) == 1)

    def insert(self, row: dict[str, Any], vector: list[float] | None = None) -> list[str]:
        """Insert a record onto its consistent-hash replica set and replicate metadata via Raft."""
        key = row["media_id"]
        targets = self.ring.preference_list(key, self.replication_factor)
        written: list[str] = []
        for shard in targets:
            if not self.online[shard]:
                continue
            self.shards[shard].insert(row)
            if vector is not None:
                self.vectors[shard].add(key, vector, {"category": row.get("category")})
            written.append(shard)
        if not written:
            raise RuntimeError(f"no online replicas available for key {key!r}")
        leaders = self.raft.leaders()
        if leaders:
            leader = leaders[0]
            idx = self.raft.write(leader, f"loc:{key}", written)
            if idx is not None:
                term = self.raft.nodes[leader].current_term
                self.raft.run_until(lambda: self.raft.is_committed(leader, idx, term), limit=500)
        return written

    def execute_2pc(self, tx_id: str, plan: dict[str, dict[str, Any]]) -> str:
        """Execute a real atomic cross-shard 2PC transaction over MediaDatabase shard records."""
        return self.coordinator.run(tx_id, plan)  # type: ignore[arg-type]

    def transfer_field_2pc(
        self,
        tx_id: str,
        src_shard: str,
        src_media_id: str,
        dst_shard: str,
        dst_media_id: str,
        field: str,
        amount: int,
    ) -> str:
        """Atomically debit an integer field on src_shard and credit it on dst_shard via 2PC."""
        plan = {
            src_shard: {"delta": {src_media_id: {field: -amount}}},
            dst_shard: {"delta": {dst_media_id: {field: amount}}},
        }
        return self.execute_2pc(tx_id, plan)

    def get(self, media_id: str) -> dict[str, Any] | None:
        """Read from first available online replica (survives single-node failures)."""
        for shard in self.ring.preference_list(media_id, self.replication_factor):
            if self.online[shard]:
                rows = self.shards[shard].select("media_id", media_id, use_index=True)
                if rows:
                    return rows[0]
        return None

    def fail_node(self, shard_name: str) -> None:
        if shard_name not in self.online:
            raise KeyError(shard_name)
        self.online[shard_name] = False
        self.participants[shard_name].crash()
        self.raft.stop(shard_name)

    def recover_node(self, shard_name: str) -> None:
        if shard_name not in self.online:
            raise KeyError(shard_name)
        self.online[shard_name] = True
        self.participants[shard_name].restart()
        self.raft.start(shard_name)

    def search_vectors_exact(
        self,
        query: list[float],
        k: int = 5,
        metric: str = "cosine",
    ) -> list[tuple[str, float]]:
        """Scatter-gather exact top-k vector search across online shards, deduplicated by record ID."""
        best: dict[str, float] = {}
        for name in self.shard_names:
            if not self.online[name]:
                continue
            for rec_id, score in self.vectors[name].search_exact(query, k=max(k, len(self.vectors[name])), metric=metric):
                if rec_id not in best:
                    best[rec_id] = score
                elif metric == "cosine" and score > best[rec_id]:
                    best[rec_id] = score
                elif metric == "euclidean" and score < best[rec_id]:
                    best[rec_id] = score
        items = list(best.items())
        if metric == "cosine":
            items.sort(key=lambda pair: (-pair[1], pair[0]))
        else:
            items.sort(key=lambda pair: (pair[1], pair[0]))
        return items[:k]

    def close(self) -> None:
        for name in self.shard_names:
            self.vectors[name].save()
            self.shards[name].close()
