"""Optional Bonus (M7): Embedding pipeline, IVF ANN index, and hybrid search.

Aligned with CSAI 302 Lab 9 (vector_search.py IVFIndex) and Course Project PDF p. 6 & p. 12.
Uses only the Python standard library (zero external dependencies, runs completely offline).

Disclosed embedding model:
  `mediadb-hash-ngram-v1` — deterministic L2-normalized signed feature-hashing over
  lowercased word unigrams and character trigrams (fixed dimension). This is a
  lightweight local lexical-embedding pipeline, NOT a neural transformer model.
  Embedding-generation time is always measured separately from retrieval time.
"""
from __future__ import annotations

import hashlib
import json
import math
import random
import re
from pathlib import Path
from typing import Any, Callable, Iterable

MODEL_NAME = "mediadb-hash-ngram-v1"
_TOKEN_RE = re.compile(r"[a-z0-9]+")


def normalize_vec(vec: Iterable[float]) -> list[float]:
    vals = [float(x) for x in vec]
    norm = math.sqrt(sum(x * x for x in vals))
    if norm == 0.0:
        raise ValueError("cannot normalize zero vector")
    return [x / norm for x in vals]


def dot(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


# ---------------------------------------------------------------------------
# 1. Documented Embedding Pipeline (metadata tracked per record)
# ---------------------------------------------------------------------------

def embed_text(text: str, dim: int = 32) -> list[float]:
    """Deterministic signed feature-hashing embedding over words + char trigrams."""
    if dim < 2:
        raise ValueError("dim must be >= 2")
    tokens = _TOKEN_RE.findall(text.lower())
    features = list(tokens)
    for tok in tokens:
        padded = f"<{tok}>"
        if len(padded) >= 3:
            features.extend(padded[i:i + 3] for i in range(len(padded) - 2))
    if not features:
        features = ["<empty>"]
    vec = [0.0] * dim
    for feat in features:
        digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        h = int.from_bytes(digest[:4], "big")
        sign = 1.0 if (digest[4] & 1) == 0 else -1.0
        vec[h % dim] += sign
    if all(x == 0.0 for x in vec):
        vec[0] = 1.0
    return normalize_vec(vec)


def embed_record(row: dict[str, Any], dim: int = 32) -> dict[str, Any]:
    """Generate an embedding plus full provenance metadata for a MediaDB record."""
    text = f"{row.get('title', '')} {row.get('media_type', '')} {row.get('category', '')} {row.get('creator', '')}"
    return {
        "source_record_id": str(row["media_id"]),
        "model": MODEL_NAME,
        "dim": dim,
        "vector": embed_text(text, dim=dim),
    }


def recall_at_k(found_ids: Iterable[str], truth_ids: Iterable[str]) -> float:
    truth = set(truth_ids)
    if not truth:
        return 1.0
    return len(set(found_ids) & truth) / len(truth)


# ---------------------------------------------------------------------------
# 2. Persistent IVF Approximate Nearest-Neighbor Index (Lab 9 spherical k-means)
# ---------------------------------------------------------------------------

class IVFIndex:
    """Inverted File (IVF) ANN index with spherical k-means and hybrid filtering."""

    def __init__(self, dim: int, nlist: int = 8, iterations: int = 10, seed: int = 302) -> None:
        if dim < 1 or nlist < 1 or iterations < 1:
            raise ValueError("invalid IVF parameters")
        self.dim = dim
        self.nlist = nlist
        self.iterations = iterations
        self.seed = seed
        self.model = MODEL_NAME
        self.ids: list[str] = []
        self.vectors: dict[str, list[float]] = {}
        self.metadata: dict[str, dict[str, Any]] = {}
        self.centroids: list[list[float]] = []
        self.lists: list[list[str]] = []
        self.distance_count = 0

    def _validate(self, vec: Iterable[float]) -> list[float]:
        out = [float(x) for x in vec]
        if len(out) != self.dim:
            raise ValueError(f"expected dim {self.dim}, got {len(out)}")
        return normalize_vec(out)

    def build(
        self,
        records: dict[str, list[float]],
        metadata: dict[str, dict[str, Any]] | None = None,
    ) -> "IVFIndex":
        """Build IVF centroids and inverted posting lists via spherical k-means."""
        self.vectors = {str(k): self._validate(v) for k, v in records.items()}
        self.metadata = {str(k): dict(v) for k, v in (metadata or {}).items()}
        self.ids = sorted(self.vectors.keys())
        n = len(self.ids)
        if n == 0:
            self.centroids = []
            self.lists = []
            return self
        k_clusters = min(self.nlist, n)
        rng = random.Random(self.seed)
        chosen_ids = rng.sample(self.ids, k_clusters)
        centroids = [list(self.vectors[cid]) for cid in chosen_ids]
        for _ in range(self.iterations):
            buckets: list[list[str]] = [[] for _ in range(k_clusters)]
            for rid in self.ids:
                v = self.vectors[rid]
                best_c = max(range(k_clusters), key=lambda c: dot(v, centroids[c]))
                buckets[best_c].append(rid)
            for c in range(k_clusters):
                if buckets[c]:
                    acc = [0.0] * self.dim
                    for rid in buckets[c]:
                        vec = self.vectors[rid]
                        for d in range(self.dim):
                            acc[d] += vec[d]
                    try:
                        centroids[c] = normalize_vec(acc)
                    except ValueError:
                        pass
        self.centroids = centroids
        final_lists: list[list[str]] = [[] for _ in range(k_clusters)]
        for rid in self.ids:
            v = self.vectors[rid]
            best_c = max(range(k_clusters), key=lambda c: dot(v, centroids[c]))
            final_lists[best_c].append(rid)
        self.lists = final_lists
        return self

    def upsert(self, record_id: str, vector: Iterable[float], meta: dict[str, Any] | None = None) -> None:
        """Insert or update a vector and keep its inverted list consistent."""
        rid = str(record_id)
        vec = self._validate(vector)
        self.vectors[rid] = vec
        if meta is not None:
            self.metadata[rid] = dict(meta)
        if rid not in self.ids:
            self.ids.append(rid)
        if not self.centroids:
            self.build(self.vectors, self.metadata)
            return
        for lst in self.lists:
            if rid in lst:
                lst.remove(rid)
        best_c = max(range(len(self.centroids)), key=lambda c: dot(vec, self.centroids[c]))
        self.lists[best_c].append(rid)

    def delete(self, record_id: str) -> None:
        rid = str(record_id)
        self.vectors.pop(rid, None)
        self.metadata.pop(rid, None)
        if rid in self.ids:
            self.ids.remove(rid)
        for lst in self.lists:
            if rid in lst:
                lst.remove(rid)

    def search_exact(
        self,
        query: Iterable[float],
        k: int = 5,
        predicate: Callable[[dict[str, Any]], bool] | None = None,
    ) -> list[tuple[str, float]]:
        q = self._validate(query)
        scored: list[tuple[str, float]] = []
        for rid in self.ids:
            if predicate is not None and not predicate(self.metadata.get(rid, {})):
                continue
            self.distance_count += 1
            scored.append((rid, dot(q, self.vectors[rid])))
        scored.sort(key=lambda pair: (-pair[1], pair[0]))
        return scored[:k]

    def search_ann(
        self,
        query: Iterable[float],
        k: int = 5,
        nprobe: int = 2,
        predicate: Callable[[dict[str, Any]], bool] | None = None,
    ) -> list[tuple[str, float]]:
        """Approximate top-k cosine search probing only the closest `nprobe` IVF clusters."""
        if not self.centroids or k < 1:
            return []
        q = self._validate(query)
        nprobe = max(1, min(nprobe, len(self.centroids)))
        self.distance_count += len(self.centroids)
        ranked_clusters = sorted(
            range(len(self.centroids)),
            key=lambda c: dot(q, self.centroids[c]),
            reverse=True,
        )[:nprobe]
        scored: list[tuple[str, float]] = []
        for c in ranked_clusters:
            for rid in self.lists[c]:
                if predicate is not None and not predicate(self.metadata.get(rid, {})):
                    continue
                self.distance_count += 1
                scored.append((rid, dot(q, self.vectors[rid])))
        scored.sort(key=lambda pair: (-pair[1], pair[0]))
        return scored[:k]

    def hybrid_search(
        self,
        query: Iterable[float],
        k: int = 5,
        nprobe: int = 4,
        *,
        filters: dict[str, Any] | None = None,
        min_size_bytes: int | None = None,
        exact: bool = False,
    ) -> list[tuple[str, float]]:
        """Combine structured attribute filters with semantic cosine similarity ranking."""
        filters = filters or {}

        def pred(meta: dict[str, Any]) -> bool:
            for col, expected in filters.items():
                if meta.get(col) != expected:
                    return False
            if min_size_bytes is not None and meta.get("size_bytes", -1) < min_size_bytes:
                return False
            return True

        if exact:
            return self.search_exact(query, k=k, predicate=pred)
        return self.search_ann(query, k=k, nprobe=nprobe, predicate=pred)

    def save(self, path: str | Path) -> int:
        dest = Path(path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "model": self.model,
            "dim": self.dim,
            "nlist": self.nlist,
            "iterations": self.iterations,
            "seed": self.seed,
            "ids": self.ids,
            "vectors": self.vectors,
            "metadata": self.metadata,
            "centroids": self.centroids,
            "lists": self.lists,
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        tmp = dest.with_suffix(".tmp")
        tmp.write_bytes(data)
        tmp.replace(dest)
        return len(data)

    @classmethod
    def load(cls, path: str | Path) -> "IVFIndex":
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        idx = cls(
            dim=int(raw["dim"]),
            nlist=int(raw["nlist"]),
            iterations=int(raw["iterations"]),
            seed=int(raw["seed"]),
        )
        idx.model = str(raw.get("model", MODEL_NAME))
        idx.ids = list(raw["ids"])
        idx.vectors = {k: [float(x) for x in v] for k, v in raw["vectors"].items()}
        idx.metadata = dict(raw["metadata"])
        idx.centroids = [[float(x) for x in c] for c in raw["centroids"]]
        idx.lists = [list(lst) for lst in raw["lists"]]
        return idx

    def serialized_bytes(self) -> int:
        return len(
            json.dumps(
                {
                    "dim": self.dim,
                    "nlist": self.nlist,
                    "ids": self.ids,
                    "vectors": self.vectors,
                    "centroids": self.centroids,
                    "lists": self.lists,
                },
                separators=(",", ":"),
            ).encode("utf-8")
        )
