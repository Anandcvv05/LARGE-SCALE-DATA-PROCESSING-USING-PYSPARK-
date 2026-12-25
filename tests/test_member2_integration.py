"""Automated unit and integration tests for Member 2 PySpark integration pipeline.

Uses Python's built-in unittest module (matching Member 1's test convention).
Covers all 12 verification checks required for Mission 3:
  1. All five cleaned datasets load successfully (and missing paths fail clearly)
  2. Customer LEFT JOIN preserves orders & captures unmatched customer_id
  3. Product LEFT JOIN preserves orders & captures unmatched product_id
  4. Payment integration pre-aggregates 1:N split/mixed-status payments safely
  5. Delivery integration resolves 1:N multiple deliveries deterministically
  6. Unmatched records identified via LEFT ANTI JOIN across all sources
  7. Multiple payment records detected & preserved verbatim
  8. Multiple delivery records detected & preserved verbatim
  9. Zero unexpected row multiplication across every join
 10. All 7 Parquet folders & 3 CSV reports saved and read back accurately
 11. Input/output counts and payment amounts reconciled end-to-end
 12. Order-line revenue is NOT duplicated by one-to-many joins (plus idempotency)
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

from src import member2_integration as m2


def _schemas() -> dict[str, StructType]:
    return {
        "orders": StructType([
            StructField("order_id", StringType(), False),
            StructField("order_date", DateType(), False),
            StructField("customer_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("unit_price", DoubleType(), False),
            StructField("discount", DoubleType(), False),
            StructField("channel", StringType(), False),
            StructField("city", StringType(), False),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]),
        "customers": StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), False),
            StructField("email", StringType(), False),
            StructField("city", StringType(), False),
            StructField("customer_segment", StringType(), False),
            StructField("registration_date", DateType(), False),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]),
        "products": StructType([
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False),
            StructField("brand", StringType(), False),
            StructField("list_price", DoubleType(), False),
            StructField("active_flag", BooleanType(), False),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]),
        "payments": StructType([
            StructField("payment_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("payment_date", DateType(), False),
            StructField("payment_method", StringType(), False),
            StructField("payment_amount", DoubleType(), False),
            StructField("payment_status", StringType(), False),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]),
        "deliveries": StructType([
            StructField("delivery_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("dispatch_date", DateType(), False),
            StructField("delivery_date", DateType(), True),
            StructField("delivery_status", StringType(), False),
            StructField("courier_partner", StringType(), False),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]),
    }


class TestMember2IntegrationPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        m2.configure_logging(log_file=None)
        cls.spark = m2.create_spark_session(
            app_name="QuickCart-Member2-UnitTests",
            master="local[2]",
            driver_memory="1024m",
            shuffle_partitions=4,
            ui_enabled=False,
        )
        cls.tmp_root = Path(tempfile.mkdtemp(prefix="quickcart_m2_test_"))
        cls.clean_dir = cls.tmp_root / "clean"
        cls.output_dir = cls.tmp_root / "outputs" / "integration"
        cls.reports_dir = cls.tmp_root / "reports"
        cls._build_fixture_parquets()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        shutil.rmtree(cls.tmp_root, ignore_errors=True)

    @classmethod
    def _build_fixture_parquets(cls) -> None:
        ts = datetime(2026, 12, 25, 0, 0, 0)
        schemas = _schemas()

        # 6 order-lines across 5 distinct orders:
        #   ORD-001: 2 lines (multi-line order), valid cust/prod, 2 split payments (UPI+Wallet SUCCESS), 2 deliveries (re-dispatch!)
        #   ORD-002: 1 line, valid cust/prod, 2 mixed-status payments (FAILED + SUCCESS), 1 delivery
        #   ORD-003: 1 line, UNMATCHED customer_id (CUST-999), valid prod, NO payment, NO delivery
        #   ORD-004: 1 line, valid cust, UNMATCHED product_id (PROD-999), 1 payment (PENDING), 1 delivery (IN_TRANSIT, null date)
        #   ORD-005: 1 line, valid cust/prod, 1 payment (REFUNDED), NO delivery
        orders_rows = [
            ("ORD-001", date(2025, 5, 1), "CUST-001", "PROD-001", 2, 500.0, 100.0, "Website", "Bengaluru", ts),      # net=900
            ("ORD-001", date(2025, 5, 1), "CUST-001", "PROD-002", 1, 300.0, 0.0, "Website", "Bengaluru", ts),        # net=300
            ("ORD-002", date(2025, 5, 2), "CUST-002", "PROD-001", 1, 1000.0, 50.0, "Mobile App", "Mumbai", ts),      # net=950
            ("ORD-003", date(2025, 5, 3), "CUST-999", "PROD-002", 3, 200.0, 60.0, "In-Store", "New Delhi", ts),      # net=540
            ("ORD-004", date(2025, 5, 4), "CUST-001", "PROD-999", 1, 400.0, 0.0, "Website", "Bengaluru", ts),        # net=400
            ("ORD-005", date(2025, 5, 5), "CUST-002", "PROD-001", 2, 250.0, 100.0, "Mobile App", "Mumbai", ts),      # net=400
        ]
        # Total gross = 1000+300+1000+600+400+500 = 3800; disc = 100+0+50+60+0+100 = 310; net = 3490

        customers_rows = [
            ("CUST-001", "Aarav Sharma", "aarav@test.in", "Bengaluru", "VIP", date(2024, 1, 10), ts),
            ("CUST-002", "Priya Nair", "priya@test.in", "Mumbai", "Regular", date(2024, 2, 15), ts),
        ]

        products_rows = [
            ("PROD-001", "Headphones", "Electronics", "VoltEdge", 550.0, True, ts),
            ("PROD-002", "Shirt", "Fashion", "UrbanLoom", 350.0, True, ts),
        ]

        # 7 payments:
        #   ORD-001: 2 split SUCCESS payments (700 + 500 = 1200)
        #   ORD-002: 2 mixed-status payments (FAILED 950 + SUCCESS 950 = 1900 total; success=950)
        #   ORD-004: 1 PENDING (400)
        #   ORD-005: 1 REFUNDED (400)
        #   ORD-999: 1 UNMATCHED orphan payment (250)
        payments_rows = [
            ("PAY-001", "ORD-001", date(2025, 5, 1), "UPI", 700.0, "SUCCESS", ts),
            ("PAY-002", "ORD-001", date(2025, 5, 1), "Wallet", 500.0, "SUCCESS", ts),
            ("PAY-003", "ORD-002", date(2025, 5, 2), "Credit Card", 950.0, "FAILED", ts),
            ("PAY-004", "ORD-002", date(2025, 5, 2), "UPI", 950.0, "SUCCESS", ts),
            ("PAY-005", "ORD-004", date(2025, 5, 4), "Cash on Delivery", 400.0, "PENDING", ts),
            ("PAY-006", "ORD-005", date(2025, 5, 5), "Debit Card", 400.0, "REFUNDED", ts),
            ("PAY-007", "ORD-999", date(2025, 5, 6), "UPI", 250.0, "SUCCESS", ts),
        ]

        # 5 deliveries:
        #   ORD-001: 2 deliveries (FAILED on 05-02, then DELIVERED on 05-04 -> latest should win!)
        #   ORD-002: 1 DELIVERED
        #   ORD-004: 1 IN_TRANSIT (null delivery_date)
        #   ORD-888: 1 UNMATCHED orphan delivery
        deliveries_rows = [
            ("DEL-001", "ORD-001", date(2025, 5, 2), date(2025, 5, 3), "FAILED", "BlueDart", ts),
            ("DEL-002", "ORD-001", date(2025, 5, 4), date(2025, 5, 6), "DELIVERED", "Delhivery", ts),
            ("DEL-003", "ORD-002", date(2025, 5, 3), date(2025, 5, 5), "DELIVERED", "DTDC", ts),
            ("DEL-004", "ORD-004", date(2025, 5, 5), None, "IN_TRANSIT", "XpressBees", ts),
            ("DEL-005", "ORD-888", date(2025, 5, 7), date(2025, 5, 9), "DELIVERED", "Shadowfax", ts),
        ]

        fixture_map = {
            "orders": orders_rows,
            "customers": customers_rows,
            "products": products_rows,
            "payments": payments_rows,
            "deliveries": deliveries_rows,
        }
        for name, rows in fixture_map.items():
            df = cls.spark.createDataFrame(rows, schema=schemas[name])
            df.write.mode("overwrite").parquet(str(cls.clean_dir / f"{name}_clean"))

    def test_01_load_clean_datasets_and_missing_path_error(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        self.assertEqual(set(dfs.keys()), set(m2.CLEAN_DATASETS))
        self.assertEqual(dfs["orders"].count(), 6)
        self.assertEqual(dfs["customers"].count(), 2)
        self.assertEqual(dfs["products"].count(), 2)
        self.assertEqual(dfs["payments"].count(), 7)
        self.assertEqual(dfs["deliveries"].count(), 5)
        for df in dfs.values():
            df.unpersist()

        with self.assertRaises(FileNotFoundError):
            m2.load_clean_datasets(self.spark, self.tmp_root / "nonexistent_dir")

    def test_02_customer_and_product_left_joins_and_unmatched(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        try:
            ord_c, c_metrics = m2.integrate_customers(dfs["orders"], dfs["customers"])
            self.assertEqual(c_metrics["validation_status"], "PASS")
            self.assertEqual(c_metrics["input_left_rows"], 6)
            self.assertEqual(c_metrics["output_rows"], 6)
            self.assertEqual(c_metrics["left_unmatched_rows"], 1)
            self.assertEqual(c_metrics["inner_join_matched_rows"], 5)
            self.assertEqual(ord_c.filter(~F.col("customer_matched")).collect()[0]["customer_id"], "CUST-999")
            # Ensure order city ('New Delhi') preserved without collision
            self.assertEqual(ord_c.filter(F.col("order_id") == "ORD-003").collect()[0]["city"], "New Delhi")

            ord_cp, p_metrics = m2.integrate_products(ord_c, dfs["products"])
            self.assertEqual(p_metrics["validation_status"], "PASS")
            self.assertEqual(p_metrics["output_rows"], 6)
            self.assertEqual(p_metrics["left_unmatched_rows"], 1)
            self.assertEqual(ord_cp.filter(~F.col("product_matched")).collect()[0]["product_id"], "PROD-999")
        finally:
            for df in dfs.values():
                df.unpersist()

    def test_03_payments_multi_split_mixed_status_and_no_revenue_multiplication(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        try:
            joined, multi_pay, pay_summary, metrics = m2.integrate_payments(dfs["orders"], dfs["payments"])
            self.assertEqual(metrics["validation_status"], "PASS")
            self.assertEqual(metrics["output_rows"], 6)  # ZERO multiplication!
            self.assertEqual(metrics["row_delta"], 0)
            self.assertEqual(metrics["right_unmatched_original_rows"], 1)  # PAY-007 / ORD-999
            self.assertEqual(metrics["orders_without_payment_distinct_orders"], 1)  # ORD-003
            self.assertEqual(metrics["multiple_payment_distinct_orders"], 2)  # ORD-001, ORD-002
            self.assertEqual(multi_pay.count(), 4)  # 2 for ORD-001 + 2 for ORD-002

            # Verify split SUCCESS order (ORD-001)
            ord1_rows = joined.filter(F.col("order_id") == "ORD-001").collect()
            self.assertEqual(len(ord1_rows), 2)
            self.assertEqual(ord1_rows[0]["payment_status"], "SUCCESS")
            self.assertEqual(ord1_rows[0]["payment_method"], "MULTIPLE")
            self.assertEqual(ord1_rows[0]["payment_methods_all"], "UPI | Wallet")
            self.assertAlmostEqual(ord1_rows[0]["payment_amount"], 1200.0, places=2)
            self.assertAlmostEqual(ord1_rows[0]["payment_success_amount"], 1200.0, places=2)
            self.assertTrue(ord1_rows[0]["has_multiple_payments"])
            self.assertEqual(ord1_rows[0]["payment_count"], 2)

            # Verify mixed status order (ORD-002: FAILED + SUCCESS)
            ord2 = joined.filter(F.col("order_id") == "ORD-002").collect()[0]
            self.assertEqual(ord2["payment_status"], "MIXED")
            self.assertEqual(ord2["payment_statuses_all"], "FAILED | SUCCESS")
            self.assertAlmostEqual(ord2["payment_amount"], 1900.0, places=2)
            self.assertAlmostEqual(ord2["payment_success_amount"], 950.0, places=2)

            # Verify missing payment order (ORD-003)
            ord3 = joined.filter(F.col("order_id") == "ORD-003").collect()[0]
            self.assertFalse(ord3["payment_matched"])
            self.assertEqual(ord3["payment_count"], 0)
            self.assertIsNone(ord3["payment_amount"])

            # Verify net revenue is strictly preserved (3490.00, NOT inflated!)
            net_rev = joined.agg(F.sum(F.col("quantity") * F.col("unit_price") - F.col("discount"))).collect()[0][0]
            self.assertAlmostEqual(float(net_rev), 3490.0, places=2)

            # Verify payment status summary covers all 7 rows
            total_status_rows = sum(r["payment_count"] for r in pay_summary.collect())
            self.assertEqual(total_status_rows, 7)
        finally:
            for df in dfs.values():
                df.unpersist()

    def test_04_deliveries_multiple_resolution_and_unmatched(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        try:
            joined, multi_del, metrics = m2.integrate_deliveries(dfs["orders"], dfs["deliveries"])
            self.assertEqual(metrics["validation_status"], "PASS")
            self.assertEqual(metrics["output_rows"], 6)  # ZERO multiplication!
            self.assertEqual(metrics["right_unmatched_original_rows"], 1)  # DEL-005 / ORD-888
            self.assertEqual(metrics["orders_without_delivery_distinct_orders"], 2)  # ORD-003, ORD-005
            self.assertEqual(metrics["multiple_delivery_distinct_orders"], 1)  # ORD-001
            self.assertEqual(multi_del.count(), 2)  # Both DEL-001 & DEL-002 preserved!

            # Verify latest delivery wins deterministically for ORD-001
            ord1_rows = joined.filter(F.col("order_id") == "ORD-001").collect()
            self.assertEqual(len(ord1_rows), 2)
            self.assertEqual(ord1_rows[0]["delivery_status"], "DELIVERED")
            self.assertEqual(ord1_rows[0]["courier_partner"], "Delhivery")
            self.assertEqual(ord1_rows[0]["delivery_date"], date(2025, 5, 6))
            self.assertEqual(ord1_rows[0]["delivery_count"], 2)
            self.assertTrue(ord1_rows[0]["has_multiple_deliveries"])

            # Verify IN_TRANSIT null delivery_date preserved
            ord4 = joined.filter(F.col("order_id") == "ORD-004").collect()[0]
            self.assertEqual(ord4["delivery_status"], "IN_TRANSIT")
            self.assertIsNone(ord4["delivery_date"])
            self.assertTrue(ord4["delivery_matched"])
        finally:
            for df in dfs.values():
                df.unpersist()

    def test_05_detect_duplicate_keys_and_identify_unmatched_anti_joins(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        try:
            dup_pay_order = m2.detect_duplicate_keys(dfs["payments"], ["order_id"], "payments_test")
            self.assertTrue(dup_pay_order["has_duplicates"])
            self.assertEqual(dup_pay_order["duplicate_key_groups"], 2)
            self.assertEqual(dup_pay_order["extra_duplicate_rows"], 2)

            dup_ord_pk = m2.detect_duplicate_keys(dfs["orders"], ["order_id", "product_id"], "orders_pk")
            self.assertFalse(dup_ord_pk["has_duplicates"])

            unm = m2.identify_unmatched_records(
                dfs["orders"], dfs["customers"], dfs["products"], dfs["payments"], dfs["deliveries"]
            )
            self.assertEqual(unm["unmatched_customers"].count(), 1)
            self.assertEqual(unm["unmatched_products"].count(), 1)
            self.assertEqual(unm["orders_without_payments"].count(), 1)
            self.assertEqual(unm["unmatched_payments"].count(), 1)
            self.assertEqual(unm["orders_without_deliveries"].count(), 2)
            self.assertEqual(unm["unmatched_deliveries"].count(), 1)
        finally:
            for df in dfs.values():
                df.unpersist()

    def test_06_validate_join_counts_flags_multiplication(self) -> None:
        dfs = m2.load_clean_datasets(self.spark, self.clean_dir)
        try:
            # Intentionally create a bad unaggregated 1:N join to verify validator catches it!
            bad_joined = dfs["orders"].join(dfs["payments"].select("order_id", "payment_id"), on="order_id", how="left")
            bad_metrics = m2.validate_join_counts(
                join_name="bad_naive_payments",
                left_df=dfs["orders"],
                right_df=dfs["payments"],
                joined_df=bad_joined,
                join_key="order_id",
                left_business_keys=["order_id", "product_id"],
                right_business_keys=["payment_id"],
                join_type="LEFT JOIN (naive)",
                join_rationale="Negative test verifying multiplication detection",
            )
            self.assertEqual(bad_metrics["validation_status"], "FAIL")
            self.assertTrue(bad_metrics["unexpected_row_multiplication"])
            self.assertGreater(bad_metrics["row_delta"], 0)
        finally:
            for df in dfs.values():
                df.unpersist()

    def test_07_end_to_end_pipeline_outputs_reconciliation_and_idempotency(self) -> None:
        res1 = m2.run_pipeline(
            spark=self.spark,
            clean_dir=self.clean_dir,
            output_dir=self.output_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res1["parquet_verified"])

        # Confirm all 7 Parquet folders exist and all 3 CSV reports exist
        for folder in m2.OUTPUT_PARQUET_FOLDERS:
            self.assertTrue((self.output_dir / folder).is_dir())
        for csv_name in (
            "member2_join_summary.csv",
            "member2_unmatched_records.csv",
            "member2_reconciliation_report.csv",
        ):
            self.assertTrue((self.reports_dir / csv_name).is_file())

        # Check all required columns exist in saved integrated_orders
        saved_int = self.spark.read.parquet(str(self.output_dir / "integrated_orders"))
        for col in m2.INTEGRATED_REQUIRED_COLUMNS:
            self.assertIn(col, saved_int.columns)
        self.assertEqual(saved_int.count(), 6)

        # Check naive vs safe proof recorded in reconciliation CSV
        with open(self.reports_dir / "member2_reconciliation_report.csv", encoding="utf-8") as f:
            recon_rows = list(csv.DictReader(f))
        for r in recon_rows:
            self.assertNotEqual(r["status"], "FAIL")
        naive_rev_info = next(r for r in recon_rows if r["check_name"] == "naive_payment_join_avoided_revenue_info")
        self.assertGreater(float(naive_rev_info["difference"]), 0.0)

        # Re-run to verify overwrite idempotency
        res2 = m2.run_pipeline(
            spark=self.spark,
            clean_dir=self.clean_dir,
            output_dir=self.output_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res2["parquet_verified"])
        self.assertEqual(res1["expected_counts"], res2["expected_counts"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
