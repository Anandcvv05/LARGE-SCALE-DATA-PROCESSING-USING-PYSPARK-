"""Automated unit and integration tests for Member 1 PySpark ingestion & DQ pipeline.

Uses Python's built-in unittest module so tests run cleanly without extra dependencies.
Covers:
  - Loading all five CSV datasets with explicit schemas
  - Exact clean schema verification
  - Required business key & null detection
  - Numeric rules (qty > 0 int, unit_price > 0, 0 <= discount <= qty * unit_price)
  - Date parsing across supported formats + strict rollover rejection (2025-02-30)
  - Delivery date ordering (delivery_date >= dispatch_date) & DELIVERED date requirement
  - Duplicate business key quarantine (never blindly dropped)
  - Preservation of split payments (distinct payment_id, same order_id)
  - Category standardisation and unexpected-category rejection preserving raw values
  - Zero double-counting reconciliation (accepted + rejected == source, sum(primary) == rejected)
  - End-to-end pipeline save + Parquet read-back + rerun idempotency
"""

from __future__ import annotations

import csv
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, DoubleType, IntegerType, StringType

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import member1_ingestion as m1


def _write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


class TestMember1IngestionPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        m1.configure_logging(log_file=None)
        cls.spark = m1.create_spark_session(
            app_name="QuickCart-Member1-UnitTests",
            master="local[2]",
            driver_memory="1024m",
            shuffle_partitions=4,
            ui_enabled=False,
        )
        cls.tmp_root = Path(tempfile.mkdtemp(prefix="quickcart_m1_test_"))
        cls.raw_dir = cls.tmp_root / "raw"
        cls.clean_dir = cls.tmp_root / "clean"
        cls.rejected_dir = cls.tmp_root / "rejected"
        cls.reports_dir = cls.tmp_root / "reports"
        cls._build_fixture_csvs()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        shutil.rmtree(cls.tmp_root, ignore_errors=True)

    @classmethod
    def _build_fixture_csvs(cls) -> None:
        # 1. orders.csv: 4 valid (incl. synonym standardisation + multi-line order + multi-date format) + 10 invalid
        _write_csv(
            cls.raw_dir / "orders.csv",
            m1.RAW_COLUMNS["orders"],
            [
                # Valid rows
                ["ORD-001", "2025-05-01", "CUST-001", "PROD-001", "2", "500.00", "100.00", "Website", "Bengaluru"],
                ["ORD-001", "01-05-2025", "CUST-001", "PROD-002", "1", "300.00", "0.00", "web", "bangalore"],
                ["ORD-002", "02/05/2025", "CUST-002", "PROD-001", "3", "400.00", "1200.00", "mobile_app", "delhi"],  # discount == gross (valid)
                ["ORD-003", "2025/05/03", "CUST-003", "PROD-003", "1", "1000.00", "50.00", "store", "Mumbai"],
                # Duplicate order-line (ORD-001, PROD-001)
                ["ORD-001", "2025-05-01", "CUST-001", "PROD-001", "2", "500.00", "100.00", "Website", "Bengaluru"],
                # Missing business keys
                ["", "2025-05-01", "CUST-001", "PROD-001", "1", "100.00", "0.00", "Website", "Mumbai"],
                ["ORD-004", "2025-05-01", "", "PROD-001", "1", "100.00", "0.00", "Website", "Mumbai"],
                ["ORD-005", "2025-05-01", "CUST-001", "", "1", "100.00", "0.00", "Website", "Mumbai"],
                # Invalid numerics
                ["ORD-006", "2025-05-01", "CUST-001", "PROD-001", "0", "100.00", "0.00", "Website", "Mumbai"],
                ["ORD-007", "2025-05-01", "CUST-001", "PROD-001", "1.5", "100.00", "0.00", "Website", "Mumbai"],
                ["ORD-008", "2025-05-01", "CUST-001", "PROD-001", "2", "-50.00", "0.00", "Website", "Mumbai"],
                ["ORD-009", "2025-05-01", "CUST-001", "PROD-001", "1", "100.00", "150.00", "Website", "Mumbai"],  # discount > gross
                # Malformed dates (incl. calendar rollover trap 2025-02-30)
                ["ORD-010", "2025-02-30", "CUST-001", "PROD-001", "1", "100.00", "0.00", "Website", "Mumbai"],
                # Unexpected channel
                ["ORD-011", "2025-05-01", "CUST-001", "PROD-001", "1", "100.00", "0.00", "CarrierPigeon", "Mumbai"],
                # Missing city (null_required_field)
                ["ORD-012", "2025-05-01", "CUST-001", "PROD-001", "1", "100.00", "0.00", "Website", ""],
            ],
        )

        # 2. customers.csv: 2 valid + 4 invalid
        _write_csv(
            cls.raw_dir / "customers.csv",
            m1.RAW_COLUMNS["customers"],
            [
                ["CUST-001", "Aarav Sharma", "aarav@test.in", "bangalore", "vip", "2024-01-10"],
                ["CUST-002", "Priya Nair", "priya@test.in", "Mumbai", "Regular", "15/02/2024"],
                ["CUST-001", "Aarav Dup", "dup@test.in", "Mumbai", "Regular", "2024-01-10"],  # duplicate
                ["", "NoKey", "nokey@test.in", "Pune", "New", "2024-01-10"],  # missing key
                ["CUST-003", "BadDate", "bd@test.in", "Pune", "New", "2025-13-45"],  # invalid date
                ["CUST-004", "", "noname@test.in", "Pune", "New", "2024-03-01"],  # null required field
            ],
        )

        # 3. products.csv: 2 valid + 4 invalid
        _write_csv(
            cls.raw_dir / "products.csv",
            m1.RAW_COLUMNS["products"],
            [
                ["PROD-001", "Headphones", "elec", "VoltEdge", "1999.00", "Y"],
                ["PROD-002", "Shirt", "apparel", "UrbanLoom", "799.00", "false"],
                ["PROD-001", "Headphones Dup", "Electronics", "VoltEdge", "1999.00", "Y"],  # duplicate
                ["", "NoPID", "Books", "QuillPress", "299.00", "Y"],  # missing key
                ["PROD-003", "NegPrice", "Books", "QuillPress", "-10.00", "Y"],  # invalid numeric
                ["PROD-004", "BadCat", "Spaceships", "X", "500.00", "Y"],  # unexpected category
            ],
        )

        # 4. payments.csv: 3 valid (incl. 2 split payments for ORD-001) + 4 invalid
        _write_csv(
            cls.raw_dir / "payments.csv",
            m1.RAW_COLUMNS["payments"],
            [
                ["PAY-001", "ORD-001", "2025-05-01", "upi", "600.00", "success"],
                ["PAY-002", "ORD-001", "2025-05-01", "Wallet", "600.00", "SUCCESS"],  # split payment (valid!)
                ["PAY-003", "ORD-002", "2025-05-02", "cod", "100.00", "PENDING"],
                ["PAY-001", "ORD-001", "2025-05-01", "upi", "600.00", "success"],  # duplicate payment_id
                ["", "ORD-002", "2025-05-02", "UPI", "100.00", "SUCCESS"],  # missing payment_id
                ["PAY-004", "ORD-002", "2025-05-02", "UPI", "0", "SUCCESS"],  # invalid amount
                ["PAY-005", "ORD-002", "not-a-date", "UPI", "50.00", "SUCCESS"],  # invalid date
            ],
        )

        # 5. deliveries.csv: 2 valid (incl. IN_TRANSIT with blank delivery_date) + 4 invalid
        _write_csv(
            cls.raw_dir / "deliveries.csv",
            m1.RAW_COLUMNS["deliveries"],
            [
                ["DEL-001", "ORD-001", "2025-05-02", "2025-05-05", "DELIVERED", "BlueDart"],
                ["DEL-002", "ORD-002", "2025-05-03", "", "IN_TRANSIT", "Delhivery"],  # valid blank delivery_date
                ["DEL-001", "ORD-001", "2025-05-02", "2025-05-05", "DELIVERED", "BlueDart"],  # duplicate
                ["DEL-003", "ORD-003", "2025-05-10", "2025-05-08", "DELIVERED", "DTDC"],  # delivery before dispatch
                ["DEL-004", "ORD-004", "2025-05-04", "", "DELIVERED", "Shadowfax"],  # missing delivered date
                ["DEL-005", "ORD-005", "2025-05-04", "2025-05-07", "UNKNOWN_STAT", "DTDC"],  # unexpected status
            ],
        )

    def test_01_define_and_load_all_five_datasets(self) -> None:
        target_schemas = m1.define_schemas()
        self.assertEqual(set(target_schemas.keys()), set(m1.DATASETS))
        raw_dfs = m1.load_datasets(self.spark, self.raw_dir)
        self.assertEqual(set(raw_dfs.keys()), set(m1.DATASETS))
        self.assertEqual(raw_dfs["orders"].count(), 15)
        self.assertEqual(raw_dfs["customers"].count(), 6)
        self.assertEqual(raw_dfs["products"].count(), 6)
        self.assertEqual(raw_dfs["payments"].count(), 7)
        self.assertEqual(raw_dfs["deliveries"].count(), 6)
        for df in raw_dfs.values():
            df.unpersist()

    def test_02_orders_validation_rules_and_standardisation(self) -> None:
        raw = m1.load_datasets(self.spark, self.raw_dir)["orders"]
        try:
            validated = m1.validate_orders(raw, run_ts="2026-12-25 00:00:00")
            clean_df, rej_df = m1.separate_clean_and_rejected(validated, "orders")

            # Verify exact counts: 4 clean, 11 rejected
            self.assertEqual(clean_df.count(), 4)
            self.assertEqual(rej_df.count(), 11)

            # Verify clean data types
            schema_map = {f.name: f.dataType for f in clean_df.schema.fields}
            self.assertIsInstance(schema_map["order_date"], DateType)
            self.assertIsInstance(schema_map["quantity"], IntegerType)
            self.assertIsInstance(schema_map["unit_price"], DoubleType)
            self.assertIsInstance(schema_map["discount"], DoubleType)
            self.assertIsInstance(schema_map["channel"], StringType)

            # Verify standardisation on clean rows
            channels = {r["channel"] for r in clean_df.select("channel").collect()}
            cities = {r["city"] for r in clean_df.select("city").collect()}
            self.assertEqual(channels, {"Website", "Mobile App", "In-Store"})
            self.assertEqual(cities, {"Bengaluru", "New Delhi", "Mumbai"})

            # Verify rejected reasons preserve raw values & assign mutually exclusive issues
            issue_counts = {
                r["quality_issue"]: r["count"]
                for r in rej_df.groupBy("quality_issue").count().collect()
            }
            self.assertEqual(issue_counts["duplicate_record"], 1)
            self.assertEqual(issue_counts["missing_business_key"], 3)
            self.assertEqual(issue_counts["invalid_numeric"], 4)
            self.assertEqual(issue_counts["invalid_date"], 1)
            self.assertEqual(issue_counts["unexpected_category"], 1)
            self.assertEqual(issue_counts["null_required_field"], 1)
            self.assertEqual(sum(issue_counts.values()), 11)

            # Check raw bad date and unexpected category were preserved verbatim
            bad_date_row = rej_df.filter(F.col("order_id") == "ORD-010").collect()[0]
            self.assertEqual(bad_date_row["order_date"], "2025-02-30")
            bad_cat_row = rej_df.filter(F.col("order_id") == "ORD-011").collect()[0]
            self.assertEqual(bad_cat_row["channel"], "CarrierPigeon")

            validated.unpersist()
        finally:
            raw.unpersist()

    def test_03_split_payments_preserved_and_products_bool_flag(self) -> None:
        raw_dfs = m1.load_datasets(self.spark, self.raw_dir)
        try:
            v_pay = m1.validate_payments(raw_dfs["payments"])
            c_pay, r_pay = m1.separate_clean_and_rejected(v_pay, "payments")
            self.assertEqual(c_pay.count(), 3)
            self.assertEqual(r_pay.count(), 4)
            # Both split payments for ORD-001 must remain accepted
            self.assertEqual(c_pay.filter(F.col("order_id") == "ORD-001").count(), 2)
            v_pay.unpersist()

            v_prod = m1.validate_products(raw_dfs["products"])
            c_prod, r_prod = m1.separate_clean_and_rejected(v_prod, "products")
            self.assertEqual(c_prod.count(), 2)
            self.assertEqual(r_prod.count(), 4)
            self.assertIsInstance(
                {f.name: f.dataType for f in c_prod.schema.fields}["active_flag"],
                BooleanType,
            )
            cats = {r["category"] for r in c_prod.select("category").collect()}
            self.assertEqual(cats, {"Electronics", "Fashion"})
            v_prod.unpersist()
        finally:
            for df in raw_dfs.values():
                df.unpersist()

    def test_04_deliveries_date_logic_and_customers_validation(self) -> None:
        raw_dfs = m1.load_datasets(self.spark, self.raw_dir)
        try:
            v_del = m1.validate_deliveries(raw_dfs["deliveries"])
            c_del, r_del = m1.separate_clean_and_rejected(v_del, "deliveries")
            self.assertEqual(c_del.count(), 2)
            self.assertEqual(r_del.count(), 4)
            v_del.unpersist()

            v_cust = m1.validate_customers(raw_dfs["customers"])
            c_cust, r_cust = m1.separate_clean_and_rejected(v_cust, "customers")
            self.assertEqual(c_cust.count(), 2)
            self.assertEqual(r_cust.count(), 4)
            v_cust.unpersist()
        finally:
            for df in raw_dfs.values():
                df.unpersist()

    def test_05_end_to_end_reconciliation_and_rerun_idempotency(self) -> None:
        # First run
        res1 = m1.run_pipeline(
            spark=self.spark,
            input_dir=self.raw_dir,
            clean_dir=self.clean_dir,
            rejected_dir=self.rejected_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res1["parquet_verified"])

        # Confirm CSV reports exist and TOTAL reconciles identically
        dq_csv = self.reports_dir / "member1_data_quality_report.csv"
        recon_csv = self.reports_dir / "member1_reconciliation_report.csv"
        self.assertTrue(dq_csv.exists())
        self.assertTrue(recon_csv.exists())

        with open(recon_csv, encoding="utf-8") as f:
            rows1 = list(csv.DictReader(f))
        total1 = next(r for r in rows1 if r["dataset"] == "TOTAL")
        self.assertEqual(total1["reconciliation_status"], "PASS")
        self.assertEqual(int(total1["reconciliation_diff"]), 0)
        self.assertEqual(int(total1["sum_primary_issues"]), int(total1["rejected_records"]))

        # Second run (idempotency check — outputs must not duplicate!)
        res2 = m1.run_pipeline(
            spark=self.spark,
            input_dir=self.raw_dir,
            clean_dir=self.clean_dir,
            rejected_dir=self.rejected_dir,
            reports_dir=self.reports_dir,
            show_samples=False,
            verify_outputs=True,
        )
        self.assertTrue(res2["parquet_verified"])

        with open(recon_csv, encoding="utf-8") as f:
            rows2 = list(csv.DictReader(f))
        total2 = next(r for r in rows2 if r["dataset"] == "TOTAL")
        self.assertEqual(total1["accepted_records"], total2["accepted_records"])
        self.assertEqual(total1["rejected_records"], total2["rejected_records"])

        # Verify saved Parquet clean orders has zero duplicate business keys
        orders_clean = self.spark.read.parquet(str(self.clean_dir / "orders_clean"))
        self.assertEqual(orders_clean.count(), 4)
        self.assertEqual(orders_clean.select("order_id", "product_id").distinct().count(), 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
