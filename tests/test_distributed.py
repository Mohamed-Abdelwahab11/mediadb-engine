import math
import random
import tempfile
import unittest
from pathlib import Path

from mediadb.distributed import (
    ConsistentHashRing,
    HashPartitioner,
    Participant,
    RaftCluster,
    RangePartitioner,
    ShardedMediaCluster,
    TwoPCSimulatedCrash,
    TwoPhaseCommitCoordinator,
    VectorStore,
    cosine_similarity,
    distribution_load,
    distribution_skew,
    euclidean_distance,
    moved_fraction,
)


def make_row(i: int) -> dict:
    return {
        "media_id": f"M{i:04d}",
        "title": f"Asset {i}",
        "media_type": "video" if i % 2 == 0 else "audio",
        "category": "science" if i % 3 == 0 else "art",
        "creator": f"C{i % 5}",
        "size_bytes": 1000 + i * 10,
        "duration_seconds": float(i),
        "created_at": "2026-12-01",
    }


class DistributedTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_sharding_strategies_and_replication_preference_list(self):
        names = ["s1", "s2", "s3", "s4"]
        keys = list(range(1000))
        rp = RangePartitioner([250, 500, 750], names)
        self.assertEqual(rp.shard_for(100), "s1")
        self.assertEqual(rp.shards_for_range(200, 300), ["s1", "s2"])
        hp = HashPartitioner(names)
        self.assertEqual(hp.shards_for_range(200, 300), names)

        ring4 = ConsistentHashRing(names, vnodes=100)
        ring5 = ConsistentHashRing(names, vnodes=100)
        ring5.add("s5")
        skew_val = distribution_skew(distribution_load(keys, ring4), names)
        self.assertLess(skew_val, 1.5)
        moved = moved_fraction(keys, ring4, ring5)
        self.assertLess(moved, 0.35)  # ideal ~20%, far below hash mod re-hash (~80%)
        prefs = ring4.preference_list("M0042", 3)
        self.assertEqual(len(prefs), 3)
        self.assertEqual(len(set(prefs)), 3)

    def test_raft_election_replication_failover_and_partition(self):
        cluster = RaftCluster(seed=9)
        self.assertTrue(cluster.run_until(lambda: len(cluster.leaders()) == 1))
        leader = cluster.leaders()[0]
        idx = cluster.write(leader, "x", 42)
        term = cluster.nodes[leader].current_term
        self.assertTrue(cluster.run_until(lambda: cluster.is_committed(leader, idx, term)))
        self.assertEqual(cluster.read(leader, "x", linearizable=True), 42)

        # Fail leader -> new leader elected, committed data preserved and applied
        cluster.stop(leader)
        self.assertTrue(cluster.run_until(lambda: any(l != leader for l in cluster.leaders())))
        new_leader = [l for l in cluster.leaders() if l != leader][0]
        self.assertTrue(cluster.run_until(lambda: cluster.nodes[new_leader].kv.get("x") == 42))
        self.assertEqual(cluster.nodes[new_leader].kv.get("x"), 42)

        # Restart old leader and test minority/majority partition
        cluster.start(leader)
        cluster.run(200)
        others = [n for n in cluster.nodes if n != new_leader]
        cluster.partition([new_leader, others[0]], others[1:])
        cluster.run(400)
        # Election safety guarantees at most one leader per term
        self.assertTrue(cluster.election_safety())
        cluster.heal()
        cluster.run(400)
        self.assertTrue(cluster.election_safety())

    def test_two_phase_commit_and_crash_scenarios(self):
        def make_bank():
            s1 = Participant("s1", {"alice": 100})
            s2 = Participant("s2", {"carol": 50})
            return TwoPhaseCommitCoordinator({"s1": s1, "s2": s2}), s1, s2

        # 1. Normal commit
        c, s1, s2 = make_bank()
        self.assertEqual(c.run("T1", {"s1": {"alice": -30}, "s2": {"carol": 30}}), "COMMIT")
        self.assertEqual((s1.data["alice"], s2.data["carol"]), (70, 80))

        # 2. Vote NO (overdraft) -> abort cleanly
        c, s1, s2 = make_bank()
        self.assertEqual(c.run("T2", {"s1": {"alice": -500}, "s2": {"carol": 500}}), "ABORT")
        self.assertEqual((s1.data["alice"], s2.data["carol"]), (100, 50))
        self.assertEqual(s1.locks, {})

        # 3. Coordinator crash before decision -> presumed abort after restart
        c, s1, s2 = make_bank()
        c.crash_at = "after-prepare"
        with self.assertRaises(TwoPCSimulatedCrash):
            c.run("T3", {"s1": {"alice": -20}, "s2": {"carol": 20}})
        self.assertEqual(s1.in_doubt(), ["T3"])
        c.restart()
        self.assertEqual(s1.ask_coordinator(c), {"T3": "ABORT"})
        self.assertEqual(s2.ask_coordinator(c), {"T3": "ABORT"})
        self.assertEqual((s1.data["alice"], s2.data["carol"]), (100, 50))

        # 4. Coordinator crash after decision & first commit -> replay commits remaining shard
        c, s1, s2 = make_bank()
        c.crash_at = "after-first-commit"
        with self.assertRaises(TwoPCSimulatedCrash):
            c.run("T4", {"s1": {"alice": -25}, "s2": {"carol": 25}})
        self.assertEqual(s1.data["alice"], 75)
        self.assertEqual(s2.data["carol"], 50)
        c.restart()
        self.assertEqual((s1.data["alice"], s2.data["carol"]), (75, 75))

    def test_exact_vector_search_baseline_and_persistence(self):
        rng = random.Random(302)
        dim = 8
        path = self.root / "vecs.json"
        vs = VectorStore(dim=dim, path=path)
        for i in range(100):
            vs.add(f"V{i:03d}", [rng.gauss(0, 1) for _ in range(dim)], {"group": i % 3})
        query = [rng.gauss(0, 1) for _ in range(dim)]

        # Compare cosine and euclidean exact top-k against independent brute-force scan
        brute_cos = sorted(
            ((k, cosine_similarity(query, v)) for k, v in vs.vectors.items()),
            key=lambda p: (-p[1], p[0]),
        )[:5]
        self.assertEqual(vs.search_exact(query, k=5, metric="cosine"), brute_cos)

        brute_l2 = sorted(
            ((k, euclidean_distance(query, v)) for k, v in vs.vectors.items()),
            key=lambda p: (p[1], p[0]),
        )[:5]
        self.assertEqual(vs.search_exact(query, k=5, metric="euclidean"), brute_l2)

        vs.save()
        reloaded = VectorStore(dim=dim, path=path)
        self.assertEqual(len(reloaded), 100)
        self.assertEqual(reloaded.search_exact(query, k=5, metric="cosine"), brute_cos)

        with self.assertRaises(ValueError):
            vs.add("bad", [1.0, 2.0])

    def test_sharded_media_cluster_replication_and_failover(self):
        cluster = ShardedMediaCluster(self.root / "cluster", replication_factor=2, vector_dim=4, seed=302)
        try:
            for i in range(15):
                cluster.insert(make_row(i), vector=[float(i + 1), float(i % 3), 0.5, 1.0])
            # Fail one shard -> reads still succeed from replica!
            cluster.fail_node("shard_0")
            for i in range(15):
                found = cluster.get(f"M{i:04d}")
                self.assertIsNotNone(found)
                self.assertEqual(found["media_id"], f"M{i:04d}")
            top = cluster.search_vectors_exact([15.0, 2.0, 0.5, 1.0], k=3, metric="cosine")
            self.assertEqual(len(top), 3)
            self.assertTrue(all(isinstance(score, float) and math.isfinite(score) for _, score in top))
        finally:
            cluster.close()

    def test_real_mediadb_shard_2pc_commit_abort_crash_and_restart(self):
        cdir = self.root / "real_2pc_cluster"
        cluster = ShardedMediaCluster(cdir, shard_names=["s0", "s1"], replication_factor=1, vector_dim=4, seed=302)
        try:
            cluster.shards["s0"].insert(dict(make_row(1), size_bytes=1000))
            cluster.shards["s1"].insert(dict(make_row(2), size_bytes=500))

            # 1. Normal atomic cross-shard transfer commits to real MediaDatabase records
            res = cluster.transfer_field_2pc("TX1", "s0", "M0001", "s1", "M0002", "size_bytes", 250)
            self.assertEqual(res, "COMMIT")
            self.assertEqual(cluster.shards["s0"].select("media_id", "M0001")[0]["size_bytes"], 750)
            self.assertEqual(cluster.shards["s1"].select("media_id", "M0002")[0]["size_bytes"], 750)

            # 2. Constraint violation (negative size_bytes) -> ABORT, neither shard modified
            res_no = cluster.transfer_field_2pc("TX2", "s0", "M0001", "s1", "M0002", "size_bytes", 5000)
            self.assertEqual(res_no, "ABORT")
            self.assertEqual(cluster.shards["s0"].select("media_id", "M0001")[0]["size_bytes"], 750)
            self.assertEqual(cluster.shards["s1"].select("media_id", "M0002")[0]["size_bytes"], 750)

            # 3. Coordinator crash after committing first shard -> replay finishes second shard
            cluster.coordinator.crash_at = "after-first-commit"
            with self.assertRaises(TwoPCSimulatedCrash):
                cluster.transfer_field_2pc("TX3", "s0", "M0001", "s1", "M0002", "size_bytes", 100)
            self.assertEqual(cluster.shards["s0"].select("media_id", "M0001")[0]["size_bytes"], 650)
            self.assertEqual(cluster.shards["s1"].select("media_id", "M0002")[0]["size_bytes"], 750)
            cluster.coordinator.restart()
            self.assertEqual(cluster.shards["s0"].select("media_id", "M0001")[0]["size_bytes"], 650)
            self.assertEqual(cluster.shards["s1"].select("media_id", "M0002")[0]["size_bytes"], 850)
        finally:
            cluster.close()

        # Reopen shards from disk and verify via normal SQL & indexed queries
        reopened = ShardedMediaCluster(cdir, shard_names=["s0", "s1"], replication_factor=1, vector_dim=4, seed=302)
        try:
            self.assertEqual(reopened.shards["s0"].sql("SELECT * FROM media WHERE media_id = M0001")[0]["size_bytes"], 650)
            self.assertEqual(reopened.shards["s1"].sql("SELECT * FROM media WHERE media_id = M0002")[0]["size_bytes"], 850)
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()
