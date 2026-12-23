"""M6 end-to-end integration test exercising M1 -> M2 -> M3 -> M4 -> M5 together."""
import tempfile
import unittest
from pathlib import Path

from mediadb import (
    ConsistentHashRing,
    MediaAsset,
    MediaDatabase,
    Participant,
    ShardedMediaCluster,
    TPCHDataset,
    TwoPhaseCommitCoordinator,
    hash_join,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
)
from mediadb.transactions import REPEATABLE_READ


def make_media(i: int) -> dict:
    return {
        "media_id": f"M{i:04d}",
        "title": f"Lecture {i}",
        "media_type": "video" if i % 2 == 0 else "audio",
        "category": ["cs", "ai", "db"][i % 3],
        "creator": f"Prof{i % 4}",
        "size_bytes": 500 + i * 100,
        "duration_seconds": float(i * 15),
        "created_at": "2026-12-10",
    }


class EndToEndIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_full_pipeline_m1_through_m6(self):
        db_dir = self.root / "integrated_db"
        # M1 + M2: persistent page storage, buffer pool, row/column, B+ tree, LSM tree, object store
        with MediaDatabase(db_dir, cache_pages=8, policy="LRU", lsm_threshold=8) as db:
            for i in range(150):
                db.insert(make_media(i))
            self.assertEqual(db.create_index("media_id", "bplus"), "bplus")
            self.assertEqual(db.create_index("category", "auto", read_fraction=0.3), "lsm")
            blob_key = db.objects.put(b"thumbnail-bytes-for-M0001")
            self.assertEqual(db.objects.get(blob_key), b"thumbnail-bytes-for-M0001")

            # M3: ORM + safe parameterized SQL + vectorized filter + join + optimizer + plan visualization
            sess = db.session("admin")
            found_orm = sess.query(MediaAsset, MediaAsset.col("media_id") == "M0012")
            self.assertEqual(len(found_orm), 1)
            vec_res = db.query_safe("SELECT media_id, category FROM media WHERE size_bytes >= :sz", {"sz": 14500}, vectorized=True)
            self.assertEqual(len(vec_res), 10)
            creators = [{"creator": f"Prof{i}", "dept": f"D{i}"} for i in range(4)]
            joined = hash_join([r for _, r in db.rows.scan()], creators, "creator", "creator")
            self.assertEqual(len(joined), 150)
            plan_txt = db.explain_select("media_id", "=", "M0012")
            self.assertIn("IndexScan", plan_txt)

            # M4: Integrated MVCC + LockManager + persistent WAL / ARIES recovery on same engine
            tx = db.tx_begin(REPEATABLE_READ, user="admin")
            updated = dict(found_orm[0], size_bytes=9999)
            db.tx_write(tx, updated)
            db.tx_commit(tx)
            # Immediately visible through indexed, SQL, and query_safe paths
            self.assertEqual(db.select("media_id", "M0012")[0]["size_bytes"], 9999)
            self.assertEqual(db.sql("SELECT * FROM media WHERE media_id = M0012")[0]["size_bytes"], 9999)

            # Inject stolen uncommitted write + crash + ARIES recovery
            _, _, wal = db.open_tx_layer()
            w_loser = db.tx_begin(REPEATABLE_READ, user="ghost")
            db.tx_write(w_loser, dict(make_media(13), size_bytes=77777))
            wal.flush_page("M0013")
            db.tx_crash()
            rep = db.tx_recover()
            self.assertTrue(rep.complete)

        # Reopen database from disk and verify committed update survived & loser was undone
        with MediaDatabase(db_dir, cache_pages=8, policy="LRU", lsm_threshold=8) as reopened:
            self.assertEqual(reopened.select("media_id", "M0012", use_index=True)[0]["size_bytes"], 9999)
            self.assertEqual(reopened.sql("SELECT * FROM media WHERE media_id = M0012")[0]["size_bytes"], 9999)
            self.assertEqual(reopened.select("media_id", "M0013", use_index=True)[0]["size_bytes"], 1800)

        # M3: TPC-H declared subset sanity
        ds = TPCHDataset.generate(n_orders=100, items_per_order=3, seed=302)
        self.assertGreater(len(run_tpch_q1(ds)), 0)
        self.assertGreater(len(run_tpch_q3(ds)), 0)
        self.assertGreaterEqual(run_tpch_q6(ds), 0.0)

        # M5: Sharded cluster + Raft + real 2PC on MediaDatabase shards + exact vector search + failover
        cluster = ShardedMediaCluster(self.root / "cluster", replication_factor=2, vector_dim=4, seed=302)
        try:
            for i in range(12):
                cluster.insert(make_media(i), vector=[float(i + 1), 1.0, 0.0, float(i % 2)])
            # Seed dedicated records on shard_0 and shard_2 for real cross-shard 2PC transfer
            cluster.shards["shard_0"].insert(dict(make_media(900), size_bytes=1000))
            cluster.shards["shard_2"].insert(dict(make_media(901), size_bytes=500))
            self.assertEqual(cluster.transfer_field_2pc("TX_QUOTA", "shard_0", "M0900", "shard_2", "M0901", "size_bytes", 200), "COMMIT")
            self.assertEqual(cluster.shards["shard_0"].select("media_id", "M0900")[0]["size_bytes"], 800)
            self.assertEqual(cluster.shards["shard_2"].select("media_id", "M0901")[0]["size_bytes"], 700)

            cluster.fail_node("shard_1")
            self.assertEqual(cluster.get("M0007")["media_id"], "M0007")
            self.assertTrue(cluster.raft.election_safety())
            self.assertEqual(len(cluster.search_vectors_exact([12.0, 1.0, 0.0, 1.0], k=3)), 3)
        finally:
            cluster.close()


if __name__ == "__main__":
    unittest.main()
