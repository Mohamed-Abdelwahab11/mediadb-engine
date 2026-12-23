import random
import tempfile
import unittest

from mediadb.database import MediaDatabase
from mediadb.query import (
    ColumnStats,
    CostParameters,
    Filter,
    MediaAsset,
    MediaSession,
    Predicate,
    Project,
    Scan,
    TableStats,
    TPCHDataset,
    VectorFilter,
    VectorProject,
    VectorScan,
    choose_join_plan,
    choose_scan_plan,
    collect,
    collect_batches,
    collect_table_stats,
    estimate_equality_selectivity,
    format_plan,
    hash_join,
    nested_loop_join,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
    sort_merge_join,
)


def make_media(i: int) -> dict:
    return {
        "media_id": f"M{i:04d}",
        "title": f"Clip {i}",
        "media_type": "video" if i % 4 else "audio",
        "category": "education" if i % 5 else "science",
        "creator": f"C{i % 10:02d}",
        "size_bytes": 100 + i * 50,
        "duration_seconds": float(i),
        "created_at": "2026-12-01",
    }


class QueryProcessingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_orm_safe_queries_and_roles(self):
        with MediaDatabase(self.temp.name) as db:
            viewer = MediaSession(db, role="viewer")
            admin = MediaSession(db, role="admin")
            for i in range(25):
                admin.add(MediaAsset(**make_media(i)))
            db.create_index("media_id", "bplus")

            res = viewer.query(MediaAsset, MediaAsset.col("media_id") == "M0010")
            self.assertEqual([r["media_id"] for r in res], ["M0010"])

            # Injection-shaped string is treated strictly as bound literal data
            inj = viewer.query(MediaAsset, MediaAsset.col("media_id") == "' OR 1=1 --")
            self.assertEqual(inj, [])
            self.assertEqual(
                db.query_safe("SELECT media_id FROM media WHERE media_id = :id", {"id": "' OR 1=1 --"}),
                [],
            )

            # Role enforcement
            with self.assertRaises(PermissionError):
                viewer.add(MediaAsset(**make_media(99)))
            with self.assertRaises(PermissionError):
                viewer.query_report(500)
            self.assertGreater(len(MediaSession(db, role="analyst").query_report(500)), 0)

    def test_safe_sql_rejects_injection_payloads(self):
        with MediaDatabase(self.temp.name) as db:
            db.insert(make_media(1))
            for bad in (
                "SELECT * FROM media; DROP TABLE media",
                "SELECT * FROM media WHERE media_id = M0001 -- comment",
                "SELECT * FROM media WHERE media_id = M0001 /* x */",
                "DELETE FROM media WHERE media_id = M0001",
                "SELECT secret FROM media WHERE media_id = M0001",
            ):
                with self.assertRaises(ValueError):
                    db.query_safe(bad)

            # Parameterized projection + AND conjunction
            rows = db.query_safe(
                "SELECT media_id, size_bytes FROM media WHERE media_type = :mt AND size_bytes >= :min_sz",
                {"mt": "video", "min_sz": 100},
                vectorized=True,
            )
            self.assertEqual(rows, [{"media_id": "M0001", "size_bytes": 150}])

    def test_vectorized_matches_volcano_row_execution(self):
        rows = [make_media(i) for i in range(120)]
        cols = {k: [r[k] for r in rows] for k in rows[0]}
        row_out = collect(Project(Filter(Scan(rows), lambda r: r["size_bytes"] >= 3000 and r["category"] == "education"), ["media_id", "size_bytes"]))
        vec_out = collect_batches(
            VectorProject(
                VectorFilter(
                    VectorScan(cols, batch_size=17),
                    lambda b: [s >= 3000 and c == "education" for s, c in zip(b["size_bytes"], b["category"])],
                ),
                ["media_id", "size_bytes"],
            )
        )
        self.assertEqual(row_out, vec_out)
        self.assertGreater(len(vec_out), 0)

    def test_all_three_joins_agree_including_duplicates(self):
        rng = random.Random(302)
        left = [{"id": rng.randint(0, 15), "lv": i} for i in range(60)]
        right = [{"rid": rng.randint(0, 15), "rv": j} for j in range(50)]
        norm = lambda res: sorted((r["id"], r["lv"], r["right_rid"], r["right_rv"]) for r in res)
        nlj = norm(nested_loop_join(left, right, "id", "rid"))
        hj = norm(hash_join(left, right, "id", "rid"))
        smj = norm(sort_merge_join(left, right, "id", "rid"))
        self.assertEqual(nlj, hj)
        self.assertEqual(hj, smj)
        self.assertGreater(len(hj), 0)

    def test_cost_based_optimizer_and_plan_visualization(self):
        stats = TableStats(
            rows=10000,
            pages=200,
            columns={"status": ColumnStats(null_frac=0.05, n_distinct=12, most_common={"hot": 0.60, "warm": 0.20})},
            indexed_columns=frozenset({"status"}),
            table_name="orders",
        )
        params = CostParameters()
        # Matches Lab 6 manual calculation!
        self.assertAlmostEqual(estimate_equality_selectivity(stats.columns["status"], "hot"), 0.60)
        self.assertAlmostEqual(estimate_equality_selectivity(stats.columns["status"], "rare"), 0.015)

        rare_plan = choose_scan_plan(stats, Predicate("status", "=", "rare"), params)
        hot_plan = choose_scan_plan(stats, Predicate("status", "=", "hot"), params)
        self.assertEqual(rare_plan.kind, "IndexScan")
        self.assertEqual(hot_plan.kind, "SeqScan")

        left_s = TableStats(5000, 100, {}, table_name="orders")
        right_s = TableStats(200, 10, {}, table_name="customers")
        jplan = choose_join_plan(left_s, right_s, "o_custkey", "c_custkey", cost_params=params)
        self.assertEqual(jplan.kind, "HashJoin")
        rendered = format_plan(jplan)
        self.assertIn("HashJoin", rendered)
        self.assertIn("SeqScan", rendered)

    def test_tpch_subset_reproducible_and_consistent(self):
        from collections import defaultdict

        ds = TPCHDataset.generate(n_orders=120, items_per_order=3, seed=302)

        # Independent naive oracle for Q1
        q1_groups = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0, 0])
        for li in ds.lineitem:
            if li["l_shipdate"] <= "1996-09-02":
                g = q1_groups[(li["l_returnflag"], li["l_linestatus"])]
                dp = li["l_extendedprice"] * (1.0 - li["l_discount"])
                g[0] += li["l_quantity"]
                g[1] += li["l_extendedprice"]
                g[2] += dp
                g[3] += dp * (1.0 + li["l_tax"])
                g[4] += 1
        expected_q1 = [
            {
                "l_returnflag": rf, "l_linestatus": ls,
                "sum_qty": round(g[0], 2), "sum_base_price": round(g[1], 2),
                "sum_disc_price": round(g[2], 2), "sum_charge": round(g[3], 2),
                "count_order": g[4],
            }
            for (rf, ls), g in sorted(q1_groups.items())
        ]
        self.assertEqual(run_tpch_q1(ds), expected_q1)

        # Independent naive oracle for Q3
        q3_rev = defaultdict(float)
        for c in ds.customer:
            if c["c_mktsegment"] != "BUILDING":
                continue
            for o in ds.orders:
                if o["o_custkey"] == c["c_custkey"] and o["o_orderdate"] < "1995-03-15":
                    for li in ds.lineitem:
                        if li["l_orderkey"] == o["o_orderkey"] and li["l_shipdate"] > "1995-03-15":
                            q3_rev[(o["o_orderkey"], o["o_orderdate"], o["o_shippriority"])] += (
                                li["l_extendedprice"] * (1.0 - li["l_discount"])
                            )
        expected_q3 = [
            {"o_orderkey": k[0], "revenue": round(v, 2), "o_orderdate": k[1], "o_shippriority": k[2]}
            for k, v in sorted(q3_rev.items(), key=lambda kv: (-kv[1], kv[0][1], kv[0][0]))[:10]
        ]
        self.assertEqual(run_tpch_q3(ds, join_algo="nested_loop"), expected_q3)
        self.assertEqual(run_tpch_q3(ds, join_algo="hash"), expected_q3)
        self.assertEqual(run_tpch_q3(ds, join_algo="sort_merge"), expected_q3)

        # Independent naive oracle for Q6
        expected_q6 = round(
            sum(
                li["l_extendedprice"] * li["l_discount"]
                for li in ds.lineitem
                if "1995-01-01" <= li["l_shipdate"] < "1996-01-01"
                and 0.05 <= li["l_discount"] <= 0.07
                and li["l_quantity"] < 24
            ),
            2,
        )
        self.assertEqual(run_tpch_q6(ds), expected_q6)

        with MediaDatabase(self.temp.name) as db:
            for i in range(40):
                db.insert(make_media(i))
            db.create_index("media_id", "bplus")
            plan_txt = db.explain_select("media_id", "=", "M0010")
            self.assertIn("media", plan_txt)


if __name__ == "__main__":
    unittest.main()
