import tempfile
import threading
import unittest
from pathlib import Path

from mediadb.transactions import (
    DeadlockError,
    LockManager,
    MVCCStore,
    READ_COMMITTED,
    REPEATABLE_READ,
    SERIALIZABLE,
    WALRecoveryEngine,
    WriteConflict,
    find_cycle,
    has_cycle,
)


class TransactionAndRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_mvcc_isolation_levels(self):
        # REPEATABLE READ: snapshot frozen at begin(), no dirty reads
        store = MVCCStore({"A": 100, "B": 50})
        t1 = store.begin(REPEATABLE_READ)
        t2 = store.begin(REPEATABLE_READ)
        store.write(t1, "A", 80)
        self.assertEqual(store.read(t1, "A"), 80)    # read-your-own-writes
        self.assertEqual(store.read(t2, "A"), 100)   # no dirty read
        store.commit(t1)
        self.assertEqual(store.read(t2, "A"), 100)   # repeatable read sees old snapshot
        t3 = store.begin(REPEATABLE_READ)
        self.assertEqual(store.read(t3, "A"), 80)
        store.abort(t2)
        store.commit(t3)

        # READ COMMITTED: sees commits made after begin()
        rc = store.begin(READ_COMMITTED)
        self.assertEqual(store.read(rc, "A"), 80)
        w = store.begin(READ_COMMITTED)
        store.write(w, "A", 120)
        self.assertEqual(store.read(rc, "A"), 80)    # uncommitted still invisible
        store.commit(w)
        self.assertEqual(store.read(rc, "A"), 120)   # committed now visible
        store.commit(rc)

    def test_mvcc_first_committer_wins_and_serializable_write_skew(self):
        # First-committer-wins prevents lost update under REPEATABLE READ
        s = MVCCStore({"A": 100})
        t1 = s.begin(REPEATABLE_READ)
        t2 = s.begin(REPEATABLE_READ)
        s.write(t1, "A", 90)
        s.write(t2, "A", 80)
        s.commit(t1)
        with self.assertRaises(WriteConflict):
            s.commit(t2)
        self.assertEqual(s.committed_snapshot()["A"], 90)

        # SERIALIZABLE catches write skew (disjoint writes overlapping read sets)
        s2 = MVCCStore({"oncall_1": 1, "oncall_2": 1})
        u1 = s2.begin(SERIALIZABLE)
        u2 = s2.begin(SERIALIZABLE)
        s2.read(u1, "oncall_2")
        s2.read(u2, "oncall_1")
        s2.write(u1, "oncall_1", 0)
        s2.write(u2, "oncall_2", 0)
        s2.commit(u1)
        with self.assertRaises(WriteConflict):
            s2.commit(u2)

    def test_mvcc_delete_tombstone_and_rollback(self):
        s = MVCCStore({"A": 10})
        r = s.begin(REPEATABLE_READ)
        d = s.begin(REPEATABLE_READ)
        s.delete(d, "A")
        self.assertIsNone(s.read(d, "A"))
        self.assertEqual(s.read(r, "A"), 10)
        s.commit(d)
        self.assertEqual(s.read(r, "A"), 10)
        r2 = s.begin(REPEATABLE_READ)
        self.assertIsNone(s.read(r2, "A"))
        s.commit(r)
        s.commit(r2)

    def test_wait_for_graph_cycle_detection(self):
        self.assertFalse(has_cycle({1: {2}, 2: {3}, 3: set()}))
        self.assertTrue(has_cycle({1: {2}, 2: {1}}))
        self.assertTrue(has_cycle({1: {2}, 2: {3}, 3: {1}}))
        self.assertEqual(find_cycle({1: {2}, 2: {3}, 3: {1}}), [1, 2, 3])
        self.assertTrue(has_cycle({7: {7}}))

    def test_lock_manager_deadlock_victim_abort(self):
        lm = LockManager(timeout=3.0)
        barrier = threading.Barrier(2)
        outcomes: list[str] = []
        guard = threading.Lock()

        def worker(tx_id: int, first: str, second: str):
            try:
                lm.acquire(tx_id, first, "X")
                barrier.wait(timeout=2.0)
                lm.acquire(tx_id, second, "X")
                with guard:
                    outcomes.append(f"T{tx_id}:committed")
            except DeadlockError:
                with guard:
                    outcomes.append(f"T{tx_id}:deadlock_aborted")
            finally:
                lm.release_all(tx_id)

        th1 = threading.Thread(target=worker, args=(1, "R1", "R2"))
        th2 = threading.Thread(target=worker, args=(2, "R2", "R1"))
        th1.start()
        th2.start()
        th1.join(timeout=5.0)
        th2.join(timeout=5.0)

        self.assertEqual(sorted(outcomes), ["T1:committed", "T2:deadlock_aborted"])
        self.assertGreaterEqual(lm.deadlocks_detected, 1)

    def test_concurrent_mvcc_updates_preserve_total(self):
        store = MVCCStore({"acct_0": 100, "acct_1": 100})
        errors = []

        def transfer(n: int):
            for i in range(n):
                src, dst = ("acct_0", "acct_1") if i % 2 == 0 else ("acct_1", "acct_0")
                for _ in range(50):
                    tx = store.begin(REPEATABLE_READ)
                    try:
                        b1 = store.read(tx, src)
                        b2 = store.read(tx, dst)
                        store.write(tx, src, b1 - 1)
                        store.write(tx, dst, b2 + 1)
                        store.commit(tx)
                        break
                    except WriteConflict:
                        continue
                    except Exception as exc:
                        errors.append(exc)
                        break

        threads = [threading.Thread(target=transfer, args=(20,)) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        snap = store.committed_snapshot()
        self.assertEqual(snap["acct_0"] + snap["acct_1"], 200)

    def test_aries_steal_no_force_crash_recovery_and_persistence(self):
        wal_dir = self.root / "wal_db"
        engine = WALRecoveryEngine({"A": 100, "B": 200, "C": 300}, directory=wal_dir)
        t1 = engine.begin("alice")
        t2 = engine.begin("bob")
        engine.write(t1, "A", 80)
        engine.write(t2, "B", 250)
        engine.flush_page("B")  # steal uncommitted page B (WAL forced first)
        engine.write(t1, "C", 320)
        engine.commit(t1)       # no-force: A and C not flushed to disk
        engine.crash()
        report = engine.recover()
        self.assertTrue(report.complete)
        self.assertEqual(report.winners, [])
        self.assertEqual(report.losers, [t2])
        self.assertEqual(engine.current_values(), {"A": 80, "B": 200, "C": 320})
        self.assertIsNone(engine.audit.verify())

        # Reload from disk and verify durability survives restart
        reloaded = WALRecoveryEngine(directory=wal_dir)
        self.assertEqual(reloaded.disk_values(), {"A": 80, "B": 200, "C": 320})
        self.assertIsNone(reloaded.audit.verify())

    def test_aries_checkpoint_and_crash_during_recovery(self):
        engine = WALRecoveryEngine({"A": 10, "B": 20, "C": 30})
        t1 = engine.begin("alice")
        engine.write(t1, "A", 11)
        engine.commit(t1)
        engine.checkpoint()
        t2 = engine.begin("bob")
        engine.write(t2, "B", 22)
        engine.write(t2, "C", 33)
        engine.flush_page("B")
        engine.crash()
        # First recovery crashes after writing 1 CLR
        r1 = engine.recover(undo_limit=1)
        self.assertFalse(r1.complete)
        self.assertEqual(len(r1.clrs_written), 1)
        # Second recovery finishes cleanly without redoing already-compensated undo
        r2 = engine.recover()
        self.assertTrue(r2.complete)
        self.assertEqual(engine.current_values(), {"A": 11, "B": 20, "C": 30})


if __name__ == "__main__":
    unittest.main()
