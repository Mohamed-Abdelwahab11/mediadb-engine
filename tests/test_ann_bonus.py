import random
import tempfile
import unittest
from pathlib import Path

from mediadb.ann import IVFIndex, MODEL_NAME, embed_record, embed_text, recall_at_k
from mediadb.database import MediaDatabase


def make_media(i: int, title: str | None = None, category: str | None = None) -> dict:
    cats = ["databases", "systems", "ai", "security"]
    cat = category or cats[i % len(cats)]
    topics = {
        "databases": "btree lsm wal aries mvcc query sql join",
        "systems": "buffer pool page disk cache kernel thread",
        "ai": "neural vector embedding matrix gradient model",
        "security": "cipher hash encryption signature audit auth",
    }
    return {
        "media_id": f"M{i:04d}",
        "title": title or f"{topics[cat]} lecture {i}",
        "media_type": "video" if i % 2 == 0 else "audio",
        "category": cat,
        "creator": f"Prof{i % 5}",
        "size_bytes": 1000 + i * 100,
        "duration_seconds": float(30 + i),
        "created_at": "2026-12-23",
    }


class ANNBonusTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_embedding_pipeline_provenance_and_determinism(self):
        rec = make_media(1, category="databases")
        e1 = embed_record(rec, dim=32)
        e2 = embed_record(rec, dim=32)
        self.assertEqual(e1, e2)
        self.assertEqual(e1["model"], MODEL_NAME)
        self.assertEqual(e1["dim"], 32)
        self.assertEqual(e1["source_record_id"], "M0001")
        # L2 normalized
        self.assertAlmostEqual(sum(x * x for x in e1["vector"]), 1.0, places=5)

    def test_ivf_recall_persistence_and_updates(self):
        rows = [make_media(i) for i in range(120)]
        vecs = {r["media_id"]: embed_record(r, dim=24)["vector"] for r in rows}
        meta = {r["media_id"]: r for r in rows}

        ivf = IVFIndex(dim=24, nlist=8, iterations=8, seed=302).build(vecs, meta)
        q = embed_text("wal aries recovery btree sql", dim=24)

        truth = [rid for rid, _ in ivf.search_exact(q, k=10)]
        approx = [rid for rid, _ in ivf.search_ann(q, k=10, nprobe=4)]
        rec = recall_at_k(approx, truth)
        self.assertGreaterEqual(rec, 0.7)

        # Full nprobe == nlist must equal exact search (recall = 1.0)
        full = [rid for rid, _ in ivf.search_ann(q, k=10, nprobe=8)]
        self.assertEqual(recall_at_k(full, truth), 1.0)

        # Save & reload preserves index behavior
        path = self.root / "ivf.json"
        size = ivf.save(path)
        self.assertGreater(size, 0)
        reloaded = IVFIndex.load(path)
        self.assertEqual(reloaded.search_ann(q, k=10, nprobe=4), ivf.search_ann(q, k=10, nprobe=4))

        # Upsert & delete correctness
        new_row = make_media(999, title="wal aries recovery btree sql special", category="databases")
        reloaded.upsert("M0999", embed_record(new_row, dim=24)["vector"], new_row)
        top_after_upsert = [rid for rid, _ in reloaded.search_ann(q, k=5, nprobe=8)]
        self.assertIn("M0999", top_after_upsert)
        reloaded.delete("M0999")
        top_after_del = [rid for rid, _ in reloaded.search_ann(q, k=5, nprobe=8)]
        self.assertNotIn("M0999", top_after_del)

    def test_hybrid_search_filters_and_matches_exact(self):
        with MediaDatabase(self.root / "db") as db:
            for i in range(60):
                db.insert(make_media(i))
            rows = [r for _, r in db.rows.scan()]
            vecs = {r["media_id"]: embed_record(r, dim=24)["vector"] for r in rows}
            meta = {r["media_id"]: r for r in rows}
            ivf = IVFIndex(dim=24, nlist=6, iterations=8, seed=302).build(vecs, meta)
            q = embed_text("neural matrix embedding", dim=24)

            exact_h = ivf.hybrid_search(q, k=5, filters={"category": "ai"}, min_size_bytes=2000, exact=True)
            ann_h = ivf.hybrid_search(q, k=5, nprobe=6, filters={"category": "ai"}, min_size_bytes=2000, exact=False)
            self.assertEqual(exact_h, ann_h)
            self.assertGreater(len(exact_h), 0)
            for rid, _ in exact_h:
                self.assertEqual(meta[rid]["category"], "ai")
                self.assertGreaterEqual(meta[rid]["size_bytes"], 2000)


if __name__ == "__main__":
    unittest.main()
