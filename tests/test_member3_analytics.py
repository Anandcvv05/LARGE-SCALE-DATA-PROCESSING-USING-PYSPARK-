"""Automated unit and integration tests for Member 3 PySpark analytics pipeline.

Uses Python's built-in unittest module (matching Member 1 & Member 2 conventions).
Verifies Missions 4 & 5:
  1. Line-level gross_amount, discount_amount, and net_sales calculations
  2. Daily and monthly revenue aggregations + MoM growth
  3. Category-wise (incl. Unknown for unmatched products) & channel-wise revenue
  4. Customer lifetime spend & repeat customer identification
  5. Order-level delivery duration calculation (no multi-line skew)
  6. Window: Top 10 products per category
  7. Window: Top 10 customers per city
  8. Window: Each customer's latest order
  9. Window: Running daily revenue & day-over-day change
 10. End-to-end pipeline outputs, reconciliation, Parquet read-back & idempotency
"""

from __future__ import annotations

import csv
import shutil
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import member3_analytics as m3


def _integrated_schema() -> StructType:
    return StructType([
        StructField("order_id", StringType(), False),
        StructField("order_date", DateType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", DoubleType(), False),
        StructField("discount", DoubleType(), False),
        StructField("channel", StringType(), False),
        StructField("city", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("registration_date", DateType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("list_price", DoubleType(), True),
        StructField("active_flag", BooleanType(), True),
        StructField("payment_status", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_amount", DoubleType(), True),
        StructField("delivery_status", StringType(), True),
        StructField("dispatch_date", DateType(), True),
        StructField("delivery_date", DateType(), True),
        StructField("courier_partner", StringType(), True),
        StructField("payment_date", DateType(), True),
        StructField("payment_count", IntegerType(), False),
        StructField("payment_success_amount", DoubleType(), True),
        StructField("payment_methods_all", StringType(), True),
        StructField("payment_statuses_all", StringType(), True),
        StructField("delivery_count", IntegerType(), False),
        StructField("order_line_count", IntegerType(), False),
        StructField("customer_matched", BooleanType(), False),
        StructField("product_matched", BooleanType(), False),
        StructField("payment_matched", BooleanType(), False),
        StructField("delivery_matched", BooleanType(), False),
        StructField("has_multiple_payments", BooleanType(), False),
        StructField("has_multiple_deliveries", BooleanType(), False),
        StructField("integration_timestamp", TimestampType(), False),
    ])


class TestMember3AnalyticsPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        m3.configure_logging(log_file=None)
        cls.spark = m3.create_spark_session(
            app_name="QuickCart-Member3-UnitTests",
            master="local[2]",
            driver_memory="1024m",
            shuffle_partitions=4,
            ui_enabled=False,
        )
        cls.tmp_root = Path(tempfile.mkdtemp(prefix="quickcart_m3_test_"))
        cls.integrated_dir = cls.tmp_root / "integrated_orders"
        cls.output_dir = cls.tmp_root / "outputs" / "analytics"
        cls.reports_dir = cls.tmp_root / "reports"
        cls._build_fixture_parquet()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        shutil.rmtree(cls.tmp_root, ignore_errors=True)

    @classmethod
    def _build_fixture_parquet(cls) -> None:
        ts = datetime(2026, 12, 25, 0, 0, 0)
        rows = [
            # ORD-001 (2 lines, CUST-001 repeat, Bengaluru, Website, 2025-05-01, DELIVERED in 3 days)
            ("ORD-001", date(2025, 5, 1), "CUST-001", "P1", 2, 500.0, 100.0, "Website", "Bengaluru",
             "Aarav", "aarav@test.in", "VIP", date(2024, 1, 1), "Headphones", "Electronics", "Volt", 550.0, True,
             "SUCCESS", "UPI", 1200.0, "DELIVERED", date(2025, 5, 2), date(2025, 5, 5), "BlueDart",
             date(2025, 5, 1), 1, 1200.0, "UPI", "SUCCESS", 1, 2, True, True, True, True, False, False, ts),
            ("ORD-001", date(2025, 5, 1), "CUST-001", "P2", 1, 300.0, 0.0, "Website", "Bengaluru",
             "Aarav", "aarav@test.in", "VIP", date(2024, 1, 1), "Shirt", "Fashion", "Loom", 350.0, True,
             "SUCCESS", "UPI", 1200.0, "DELIVERED", date(2025, 5, 2), date(2025, 5, 5), "BlueDart",
             date(2025, 5, 1), 1, 1200.0, "UPI", "SUCCESS", 1, 2, True, True, True, True, False, False, ts),
            # ORD-002 (1 line, CUST-002 one-time, Mumbai, Mobile App, 2025-05-02, DELIVERED in 4 days)
            ("ORD-002", date(2025, 5, 2), "CUST-002", "P1", 1, 1000.0, 50.0, "Mobile App", "Mumbai",
             "Priya", "priya@test.in", "Regular", date(2024, 2, 1), "Headphones", "Electronics", "Volt", 550.0, True,
             "SUCCESS", "UPI", 950.0, "DELIVERED", date(2025, 5, 3), date(2025, 5, 7), "Delhivery",
             date(2025, 5, 2), 1, 950.0, "UPI", "SUCCESS", 1, 1, True, True, True, True, False, False, ts),
            # ORD-003 (1 line, CUST-001 repeat latest order, Bengaluru, In-Store, 2025-06-03, IN_TRANSIT -> null duration)
            ("ORD-003", date(2025, 6, 3), "CUST-001", "P3", 1, 400.0, 40.0, "In-Store", "Bengaluru",
             "Aarav", "aarav@test.in", "VIP", date(2024, 1, 1), "Mouse", "Electronics", "Volt", 450.0, True,
             "PENDING", "Card", 360.0, "IN_TRANSIT", date(2025, 6, 4), None, "DTDC",
             date(2025, 6, 3), 1, 0.0, "Card", "PENDING", 1, 1, True, True, True, True, False, False, ts),
            # ORD-004 (1 line, UNMATCHED customer & product, Mumbai, Website, 2025-06-05, no delivery)
            ("ORD-004", date(2025, 6, 5), "CUST-999", "P999", 2, 200.0, 0.0, "Website", "Mumbai",
             None, None, None, None, None, None, None, None, None,
             None, None, None, None, None, None, None,
             None, 0, None, None, None, 0, 1, False, False, False, False, False, False, ts),
        ]
        # Gross: 1000 + 300 + 1000 + 400 + 400 = 3100
        # Discount: 100 + 0 + 50 + 40 + 0 = 190
        # Net: 900 + 300 + 950 + 360 + 400 = 2910
        df = cls.spark.createDataFrame(rows, schema=_integrated_schema())
        df.write.mode("overwrite").parquet(str(cls.integrated_dir))

    def test_01_sales_metrics_and_revenue_aggregations(self) -> None:
        df = m3.load_integrated_orders(self.spark, self.integrated_dir)
        sales = m3.add_sales_metrics(df)

        totals = sales.agg(
            F.sum("gross_amount").alias("gross"),
            F.sum("discount_amount").alias("disc"),
            F.sum("net_sales").alias("net"),
        ).collect()[0]
        self.assertAlmostEqual(float(totals["gross"]), 3100.0, places=2)
        self.assertAlmostEqual(float(totals["disc"]), 190.0, places=2)
        self.assertAlmostEqual(float(totals["net"]), 2910.0, places=2)

        daily = m3.compute_daily_revenue(sales).collect()
        self.assertEqual(len(daily), 4)
        self.assertAlmostEqual(sum(float(r["net_sales"]) for r in daily), 2910.0, places=2)

        monthly = m3.compute_monthly_revenue(sales).collect()
        self.assertEqual([r["order_month"] for r in monthly], ["2025-05", "2025-06"])
        self.assertAlmostEqual(float(monthly[0]["net_sales"]), 2150.0, places=2)
        self.assertAlmostEqual(float(monthly[1]["net_sales"]), 760.0, places=2)

        cats = {r["category"]: float(r["net_sales"]) for r in m3.compute_category_revenue(sales).collect()}
        self.assertAlmostEqual(cats["Electronics"], 2210.0, places=2)
        self.assertAlmostEqual(cats["Fashion"], 300.0, places=2)
        self.assertAlmostEqual(cats["Unknown"], 400.0, places=2)

        channels = {r["channel"]: float(r["net_sales"]) for r in m3.compute_channel_revenue(sales).collect()}
        self.assertAlmostEqual(channels["Website"], 1600.0, places=2)
        self.assertAlmostEqual(channels["Mobile App"], 950.0, places=2)
        self.assertAlmostEqual(channels["In-Store"], 360.0, places=2)
        df.unpersist()

    def test_02_customer_ltv_repeat_customers_and_delivery_duration(self) -> None:
        df = m3.load_integrated_orders(self.spark, self.integrated_dir)
        sales = m3.add_sales_metrics(df)

        ltv, repeat_df, repeat_summary = m3.compute_customer_lifetime_spend(sales)
        self.assertEqual(ltv.count(), 3)
        self.assertEqual(repeat_df.count(), 1)
        rep_row = repeat_df.collect()[0]
        self.assertEqual(rep_row["customer_id"], "CUST-001")
        self.assertEqual(rep_row["total_orders"], 2)
        self.assertAlmostEqual(float(rep_row["lifetime_net_sales"]), 1560.0, places=2)
        self.assertEqual(sum(r["customer_count"] for r in repeat_summary), 3)

        del_df, del_sum = m3.compute_delivery_duration(sales)
        # Strictly 4 distinct orders (NOT 5 order-lines!)
        self.assertEqual(del_df.count(), 4)
        del_map = {r["order_id"]: r["delivery_duration_days"] for r in del_df.collect()}
        self.assertEqual(del_map["ORD-001"], 3)
        self.assertEqual(del_map["ORD-002"], 4)
        self.assertIsNone(del_map["ORD-003"])
        self.assertIsNone(del_map["ORD-004"])
        self.assertGreaterEqual(del_sum.count(), 3)
        df.unpersist()

    def test_03_window_functions(self) -> None:
        df = m3.load_integrated_orders(self.spark, self.integrated_dir)
        sales = m3.add_sales_metrics(df)

        top_prod = m3.compute_top_10_products_by_category(sales).collect()
        elec_top = [r["product_id"] for r in top_prod if r["category"] == "Electronics"]
        self.assertEqual(elec_top, ["P1", "P3"])  # P1=1850, P3=360

        top_cust = m3.compute_top_10_customers_by_city(sales).collect()
        blr_top = [r["customer_id"] for r in top_cust if r["city"] == "Bengaluru"]
        self.assertEqual(blr_top, ["CUST-001"])
        # Unmatched CUST-999 excluded from city customer ranking
        mum_top = [r["customer_id"] for r in top_cust if r["city"] == "Mumbai"]
        self.assertEqual(mum_top, ["CUST-002"])

        latest = {r["customer_id"]: r["order_id"] for r in m3.compute_customer_latest_order(sales).collect()}
        self.assertEqual(latest["CUST-001"], "ORD-003")
        self.assertEqual(latest["CUST-002"], "ORD-002")
        self.assertEqual(latest["CUST-999"], "ORD-004")

        daily = m3.compute_daily_revenue(sales)
        running = m3.compute_running_daily_revenue(daily).collect()
        self.assertEqual([float(r["running_net_sales"]) for r in running], [1200.0, 2150.0, 2510.0, 2910.0])
        df.unpersist()

    def test_04_end_to_end_pipeline_and_idempotency(self) -> None:
        res1 = m3.run_pipeline(
            spark=self.spark,
            integrated_dir=self.integrated_dir,
            output_dir=self.output_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res1["parquet_verified"])

        for folder in m3.OUTPUT_PARQUET_FOLDERS:
            self.assertTrue((self.output_dir / folder).is_dir())

        recon_csv = self.reports_dir / "member3_reconciliation_report.csv"
        self.assertTrue(recon_csv.is_file())
        with open(recon_csv, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            self.assertEqual(r["status"], "PASS", f"Reconciliation failed: {r}")

        # Re-run to verify overwrite idempotency
        res2 = m3.run_pipeline(
            spark=self.spark,
            integrated_dir=self.integrated_dir,
            output_dir=self.output_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res2["parquet_verified"])
        self.assertEqual(res1["expected_counts"], res2["expected_counts"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
