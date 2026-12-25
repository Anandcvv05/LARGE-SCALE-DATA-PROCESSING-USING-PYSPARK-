"""QuickCart Day 05 PySpark Hackathon — Member 1 Implementation.

Role: Member 1 – Data Ingestion and Data Quality Engineer
Scope:
  - Mission 1: Distributed Data Ingestion (SparkSession, explicit schemas,
    schema inspection, sample display, null/malformed inspection, profiling).
  - Mission 2: Data Quality and Cleansing (business key, numeric, date,
    duplicate, and category validations; clean/rejected separation with
    non-double-counted reconciliation & quality reports; Parquet + CSV outputs).

Note: Member 2 (Mission 3 multi-source joins) and Member 3 (analytics) are
intentionally out of scope. Clean outputs are handed over via Parquet files
documented in docs/member1_handover.md.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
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

# ---------------------------------------------------------------------------
# Constants & Domain Rules
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_CLEAN_DIR = PROJECT_ROOT / "data" / "clean"
DEFAULT_REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"

DATASETS: Tuple[str, ...] = ("orders", "customers", "products", "payments", "deliveries")

BUSINESS_KEYS: Dict[str, List[str]] = {
    "orders": ["order_id", "product_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "payments": ["payment_id"],
    "deliveries": ["delivery_id"],
}

REQUIRED_KEYS: Dict[str, List[str]] = {
    "orders": ["order_id", "customer_id", "product_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "payments": ["payment_id", "order_id"],
    "deliveries": ["delivery_id", "order_id"],
}

RAW_COLUMNS: Dict[str, List[str]] = {
    "orders": [
        "order_id", "order_date", "customer_id", "product_id",
        "quantity", "unit_price", "discount", "channel", "city",
    ],
    "customers": [
        "customer_id", "customer_name", "email", "city",
        "customer_segment", "registration_date",
    ],
    "products": [
        "product_id", "product_name", "category", "brand",
        "list_price", "active_flag",
    ],
    "payments": [
        "payment_id", "order_id", "payment_date", "payment_method",
        "payment_amount", "payment_status",
    ],
    "deliveries": [
        "delivery_id", "order_id", "dispatch_date", "delivery_date",
        "delivery_status", "courier_partner",
    ],
}

# Mutually exclusive primary issue priority order (prevents double-counting)
ISSUE_PRIORITY: List[str] = [
    "corrupt_record",
    "missing_business_key",
    "invalid_numeric",
    "invalid_date",
    "unexpected_category",
    "null_required_field",
    "duplicate_record",
]

# Standardisation / synonym lookup maps (lowercased trimmed key -> canonical value)
CHANNEL_MAP: Dict[str, str] = {
    "website": "Website",
    "web": "Website",
    "mobile app": "Mobile App",
    "mobile_app": "Mobile App",
    "mobile": "Mobile App",
    "app": "Mobile App",
    "in-store": "In-Store",
    "in store": "In-Store",
    "instore": "In-Store",
    "store": "In-Store",
    "retail": "In-Store",
}

CITY_MAP: Dict[str, str] = {
    "bengaluru": "Bengaluru",
    "bangalore": "Bengaluru",
    "mumbai": "Mumbai",
    "bombay": "Mumbai",
    "new delhi": "New Delhi",
    "delhi": "New Delhi",
    "hyderabad": "Hyderabad",
    "chennai": "Chennai",
    "madras": "Chennai",
    "pune": "Pune",
    "kolkata": "Kolkata",
    "calcutta": "Kolkata",
    "ahmedabad": "Ahmedabad",
    "jaipur": "Jaipur",
    "kochi": "Kochi",
    "cochin": "Kochi",
}

SEGMENT_MAP: Dict[str, str] = {
    "regular": "Regular",
    "premium": "Premium",
    "vip": "VIP",
    "new": "New",
    "corporate": "Corporate",
}

CATEGORY_MAP: Dict[str, str] = {
    "electronics": "Electronics",
    "elec": "Electronics",
    "fashion": "Fashion",
    "apparel": "Fashion",
    "clothing": "Fashion",
    "home & kitchen": "Home & Kitchen",
    "home and kitchen": "Home & Kitchen",
    "home": "Home & Kitchen",
    "beauty": "Beauty",
    "sports": "Sports",
    "grocery": "Grocery",
    "groceries": "Grocery",
    "books": "Books",
    "toys": "Toys",
}

ACTIVE_FLAG_MAP: Dict[str, bool] = {
    "y": True,
    "yes": True,
    "true": True,
    "1": True,
    "n": False,
    "no": False,
    "false": False,
    "0": False,
}

PAYMENT_METHOD_MAP: Dict[str, str] = {
    "upi": "UPI",
    "credit card": "Credit Card",
    "credit_card": "Credit Card",
    "debit card": "Debit Card",
    "debit_card": "Debit Card",
    "net banking": "Net Banking",
    "net_banking": "Net Banking",
    "cash on delivery": "Cash on Delivery",
    "cod": "Cash on Delivery",
    "wallet": "Wallet",
}

PAYMENT_STATUS_MAP: Dict[str, str] = {
    "success": "SUCCESS",
    "failed": "FAILED",
    "pending": "PENDING",
    "refunded": "REFUNDED",
}

DELIVERY_STATUS_MAP: Dict[str, str] = {
    "delivered": "DELIVERED",
    "in_transit": "IN_TRANSIT",
    "in transit": "IN_TRANSIT",
    "dispatched": "DISPATCHED",
    "cancelled": "CANCELLED",
    "canceled": "CANCELLED",
    "returned": "RETURNED",
    "failed": "FAILED",
}

MIN_VALID_DATE = "2010-01-01"
MAX_VALID_DATE = "2030-12-31"

logger = logging.getLogger("quickcart.member1")


# ---------------------------------------------------------------------------
# Logging Helper
# ---------------------------------------------------------------------------

def configure_logging(log_file: Optional[Path] = None, level: int = logging.INFO) -> None:
    """Configure console and optional file logging for pipeline observability."""
    logger.setLevel(level)
    logger.handlers.clear()
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, mode="w", encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)


# ---------------------------------------------------------------------------
# Mission 1: SparkSession, Schemas, Ingestion, Inspection, Profiling
# ---------------------------------------------------------------------------

def create_spark_session(
    app_name: str = "QuickCart-Member1-Ingestion-DQ",
    master: str = "local[4]",
    driver_memory: str = "1536m",
    shuffle_partitions: int = 8,
    ui_enabled: bool = False,
) -> SparkSession:
    """Create and configure a SparkSession suitable for local or cluster runs."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # CORRECTED policy prevents silent rollover of invalid dates (e.g. 2025-02-30)
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.ui.enabled", "true" if ui_enabled else "false")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "SparkSession created | app=%s | version=%s | master=%s | driver_memory=%s | shuffle_partitions=%d | timeParserPolicy=CORRECTED",
        spark.sparkContext.appName,
        spark.version,
        spark.sparkContext.master,
        driver_memory,
        shuffle_partitions,
    )
    return spark


def define_schemas() -> Dict[str, StructType]:
    """Define explicit target PySpark schemas for all five cleaned datasets.

    Using explicit schemas prevents slow extra inference passes, avoids silent
    type drift across batches, and guarantees strict downstream contracts for
    Member 2's integration stage.
    """
    return {
        "orders": StructType([
            StructField("order_id", StringType(), nullable=False),
            StructField("order_date", DateType(), nullable=False),
            StructField("customer_id", StringType(), nullable=False),
            StructField("product_id", StringType(), nullable=False),
            StructField("quantity", IntegerType(), nullable=False),
            StructField("unit_price", DoubleType(), nullable=False),
            StructField("discount", DoubleType(), nullable=False),
            StructField("channel", StringType(), nullable=False),
            StructField("city", StringType(), nullable=False),
            StructField("ingestion_timestamp", TimestampType(), nullable=False),
        ]),
        "customers": StructType([
            StructField("customer_id", StringType(), nullable=False),
            StructField("customer_name", StringType(), nullable=False),
            StructField("email", StringType(), nullable=False),
            StructField("city", StringType(), nullable=False),
            StructField("customer_segment", StringType(), nullable=False),
            StructField("registration_date", DateType(), nullable=False),
            StructField("ingestion_timestamp", TimestampType(), nullable=False),
        ]),
        "products": StructType([
            StructField("product_id", StringType(), nullable=False),
            StructField("product_name", StringType(), nullable=False),
            StructField("category", StringType(), nullable=False),
            StructField("brand", StringType(), nullable=False),
            StructField("list_price", DoubleType(), nullable=False),
            StructField("active_flag", BooleanType(), nullable=False),
            StructField("ingestion_timestamp", TimestampType(), nullable=False),
        ]),
        "payments": StructType([
            StructField("payment_id", StringType(), nullable=False),
            StructField("order_id", StringType(), nullable=False),
            StructField("payment_date", DateType(), nullable=False),
            StructField("payment_method", StringType(), nullable=False),
            StructField("payment_amount", DoubleType(), nullable=False),
            StructField("payment_status", StringType(), nullable=False),
            StructField("ingestion_timestamp", TimestampType(), nullable=False),
        ]),
        "deliveries": StructType([
            StructField("delivery_id", StringType(), nullable=False),
            StructField("order_id", StringType(), nullable=False),
            StructField("dispatch_date", DateType(), nullable=False),
            StructField("delivery_date", DateType(), nullable=True),
            StructField("delivery_status", StringType(), nullable=False),
            StructField("courier_partner", StringType(), nullable=False),
            StructField("ingestion_timestamp", TimestampType(), nullable=False),
        ]),
    }


def define_raw_schemas() -> Dict[str, StructType]:
    """Define explicit all-String staging schemas + _corrupt_record for lossless CSV reads.

    Reading CSV fields as StringType first ensures malformed numbers/dates (e.g.
    'two', '2025-13-45') are preserved verbatim for investigation instead of being
    silently coerced to NULL during CSV parsing.
    """
    raw_schemas: Dict[str, StructType] = {}
    for name, cols in RAW_COLUMNS.items():
        fields = [StructField(col_name, StringType(), nullable=True) for col_name in cols]
        fields.append(StructField("_corrupt_record", StringType(), nullable=True))
        raw_schemas[name] = StructType(fields)
    return raw_schemas


def load_datasets(
    spark: SparkSession,
    input_dir: Path | str,
    raw_schemas: Optional[Dict[str, StructType]] = None,
) -> Dict[str, DataFrame]:
    """Read all five CSV datasets using explicit staging schemas and PERMISSIVE mode."""
    input_path = Path(input_dir)
    schemas = raw_schemas if raw_schemas is not None else define_raw_schemas()
    datasets: Dict[str, DataFrame] = {}

    for name in DATASETS:
        file_path = input_path / f"{name}.csv"
        if not file_path.exists():
            raise FileNotFoundError(f"Required input dataset not found: {file_path}")

        df = (
            spark.read
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("emptyValue", None)
            .option("nullValue", None)
            .option("multiLine", "false")
            .schema(schemas[name])
            .csv(str(file_path))
        )
        # Materialize corrupt flag alongside real columns to satisfy Spark 3.x restriction
        df = df.withColumn("_is_corrupt", F.col("_corrupt_record").isNotNull())
        df = df.cache()
        row_count = df.count()
        datasets[name] = df
        logger.info("Loaded %-10s from %s | source_rows=%s", name, file_path.name, f"{row_count:,}")

    return datasets


def inspect_schemas(
    datasets: Dict[str, DataFrame],
    target_schemas: Optional[Dict[str, StructType]] = None,
    sample_rows: int = 5,
) -> None:
    """Print staging schema, target contract schema, and sample records for each dataset."""
    logger.info("=== Schema Inspection & Sample Records ===")
    for name, df in datasets.items():
        print(f"\n{'=' * 72}")
        print(f"DATASET: {name}.csv")
        print(f"{'=' * 72}")
        print("--- Raw Ingestion Schema (Explicit Lossless Staging) ---")
        df.drop("_is_corrupt").printSchema()
        if target_schemas and name in target_schemas:
            print("--- Target Clean Contract Schema (Explicit Typed Output) ---")
            target_cols = ", ".join(
                f"{f.name}: {f.dataType.simpleString()}"
                f"{'' if f.nullable else ' (NOT NULL)'}"
                for f in target_schemas[name].fields
            )
            print(f"  {target_cols}")
        print(f"--- Sample Records (top {sample_rows}) ---")
        df.drop("_corrupt_record", "_is_corrupt").show(sample_rows, truncate=False)


def profile_datasets(datasets: Dict[str, DataFrame]) -> Dict[str, Dict[str, object]]:
    """Compute source row counts, corrupt-row counts, and per-column null/blank counts."""
    logger.info("=== Data Profiling Summaries ===")
    profiles: Dict[str, Dict[str, object]] = {}

    for name, df in datasets.items():
        source_cols = RAW_COLUMNS[name]
        agg_exprs = [
            F.count(F.lit(1)).alias("__row_count"),
            F.sum(F.when(F.col("_is_corrupt"), 1).otherwise(0)).alias("__corrupt_count"),
        ]
        for col_name in source_cols:
            agg_exprs.append(
                F.sum(
                    F.when(F.col(col_name).isNull() | (F.trim(F.col(col_name)) == ""), 1).otherwise(0)
                ).alias(f"__null_{col_name}")
            )
            agg_exprs.append(F.countDistinct(F.col(col_name)).alias(f"__distinct_{col_name}"))

        stats = df.agg(*agg_exprs).collect()[0].asDict()
        row_count = int(stats["__row_count"] or 0)
        corrupt_count = int(stats["__corrupt_count"] or 0)

        null_summary: Dict[str, int] = {}
        distinct_summary: Dict[str, int] = {}
        for col_name in source_cols:
            null_summary[col_name] = int(stats[f"__null_{col_name}"] or 0)
            distinct_summary[col_name] = int(stats[f"__distinct_{col_name}"] or 0)

        profiles[name] = {
            "row_count": row_count,
            "corrupt_count": corrupt_count,
            "null_counts": null_summary,
            "distinct_counts": distinct_summary,
        }

        print(f"\n[Profile] {name}.csv | rows={row_count:,} | corrupt_csv_rows={corrupt_count:,}")
        for col_name in source_cols:
            n_cnt = null_summary[col_name]
            d_cnt = distinct_summary[col_name]
            pct = (n_cnt / row_count * 100.0) if row_count > 0 else 0.0
            print(f"  - {col_name:<20} null/blank={n_cnt:>7,} ({pct:5.2f}%) | distinct={d_cnt:>8,}")

        if corrupt_count > 0:
            logger.warning("%s contains %d malformed CSV record(s); sample below:", name, corrupt_count)
            df.filter(F.col("_is_corrupt")).select("_corrupt_record").show(5, truncate=False)

    return profiles


# ---------------------------------------------------------------------------
# Validation Helpers
# ---------------------------------------------------------------------------

def _is_blank(col_name: str) -> Column:
    return F.col(col_name).isNull() | (F.trim(F.col(col_name)) == "")


def _trimmed(col_name: str) -> Column:
    return F.trim(F.col(col_name))


def _parse_strict_int(col_name: str) -> Column:
    t = _trimmed(col_name)
    return F.when(t.rlike(r"^[+-]?\d+$"), t.cast(IntegerType())).otherwise(F.lit(None).cast(IntegerType()))


def _parse_strict_double(col_name: str) -> Column:
    t = _trimmed(col_name)
    return F.when(
        t.rlike(r"^[+-]?(\d+(\.\d+)?|\.\d+)$"),
        t.cast(DoubleType()),
    ).otherwise(F.lit(None).cast(DoubleType()))


def _parse_multi_format_date(col_name: str) -> Column:
    """Parse supported calendar date formats strictly under CORRECTED policy."""
    t = _trimmed(col_name)
    parsed = (
        F.when(t.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(t, "yyyy-MM-dd"))
        .when(t.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(t, "yyyy/MM/dd"))
        .when(t.rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(t, "dd-MM-yyyy"))
        .when(t.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(t, "dd/MM/yyyy"))
        .otherwise(F.lit(None).cast(DateType()))
    )
    return F.when(
        parsed.isNotNull() & (parsed >= F.lit(MIN_VALID_DATE).cast(DateType())) & (parsed <= F.lit(MAX_VALID_DATE).cast(DateType())),
        parsed,
    ).otherwise(F.lit(None).cast(DateType()))


def _map_lookup(col_name: str, mapping: Dict[str, str]) -> Column:
    """Build a Spark map expression for case-insensitive trimmed standardisation."""
    kv_literals: List[Column] = []
    for k, v in mapping.items():
        kv_literals.extend([F.lit(k), F.lit(v)])
    map_expr = F.create_map(*kv_literals)
    return map_expr.getItem(F.lower(_trimmed(col_name)))


def _map_bool_lookup(col_name: str, mapping: Dict[str, bool]) -> Column:
    kv_literals: List[Column] = []
    for k, v in mapping.items():
        kv_literals.extend([F.lit(k), F.lit(v)])
    map_expr = F.create_map(*kv_literals)
    return map_expr.getItem(F.lower(_trimmed(col_name)))


def _build_reason_and_primary(
    df: DataFrame,
    flag_to_reason: Dict[str, Column],
    issue_flags: Dict[str, Column],
) -> DataFrame:
    """Attach primary quality_issue, all_issues list, and detailed rejection_reason."""
    # Evaluate individual issue flags as boolean columns
    for issue_name, cond in issue_flags.items():
        df = df.withColumn(f"_flag_{issue_name}", F.coalesce(cond, F.lit(False)))

    # Construct semicolon-joined human-readable rejection reason from all triggered rules
    reason_exprs = [expr for expr in flag_to_reason.values()]
    df = df.withColumn(
        "rejection_reason",
        F.nullif(F.concat_ws("; ", *reason_exprs), F.lit("")),
    )

    # Construct comma-separated list of all distinct issue categories hit on this row
    all_issue_exprs = [
        F.when(F.col(f"_flag_{issue_name}"), F.lit(issue_name))
        for issue_name in ISSUE_PRIORITY
        if issue_name in issue_flags
    ]
    df = df.withColumn(
        "all_issues",
        F.nullif(F.concat_ws(",", *all_issue_exprs), F.lit("")),
    )

    # Assign single mutually exclusive primary quality_issue by documented priority
    primary_expr = F.lit(None).cast(StringType())
    for issue_name in reversed(ISSUE_PRIORITY):
        if issue_name in issue_flags:
            primary_expr = F.when(F.col(f"_flag_{issue_name}"), F.lit(issue_name)).otherwise(primary_expr)
    df = df.withColumn("quality_issue", primary_expr)

    return df


def _apply_duplicate_check(
    df: DataFrame,
    dataset_name: str,
    raw_cols: List[str],
    key_cols: List[str],
    non_dup_error_col: Column,
) -> DataFrame:
    """Flag duplicate business keys deterministically without blindly deleting records.

    Clean/valid records sort ahead of row-error records sharing the same business key;
    ties break deterministically by SHA-256 hash of all raw column values so reruns
    always quarantine the exact same duplicate rows.
    """
    has_all_keys = F.lit(True)
    for k in key_cols:
        has_all_keys = has_all_keys & (~_is_blank(k))

    key_trimmed_cols = [_trimmed(k) for k in key_cols]
    row_hash = F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<NULL>")) for c in raw_cols]),
        256,
    )
    df = df.withColumn("_has_all_bkeys", has_all_keys).withColumn("_row_hash", row_hash)

    win = Window.partitionBy(*key_trimmed_cols).orderBy(
        F.when(non_dup_error_col, F.lit(1)).otherwise(F.lit(0)).asc(),
        F.col("_row_hash").asc(),
    )
    df = df.withColumn(
        "_bkey_rn",
        F.when(F.col("_has_all_bkeys"), F.row_number().over(win)).otherwise(F.lit(1)),
    )
    df = df.withColumn("_is_duplicate", F.col("_has_all_bkeys") & (F.col("_bkey_rn") > 1))
    df = df.withColumn(
        "business_key",
        F.concat_ws("|", *[F.coalesce(_trimmed(k), F.lit("<MISSING>")) for k in key_cols]),
    )
    logger.debug("Applied deterministic duplicate check on %s using key %s", dataset_name, key_cols)
    return df


def _attach_timestamp(df: DataFrame, run_ts: str) -> DataFrame:
    return df.withColumn("ingestion_timestamp", F.to_timestamp(F.lit(run_ts)))


# ---------------------------------------------------------------------------
# Mission 2: Dataset-Specific Validators
# ---------------------------------------------------------------------------

def validate_orders(df: DataFrame, run_ts: Optional[str] = None) -> DataFrame:
    """Validate and standardise orders.csv; flag every rule violation without dropping rows."""
    ts = run_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw_cols = RAW_COLUMNS["orders"]

    work = (
        df
        .withColumn("_order_id_c", _trimmed("order_id"))
        .withColumn("_customer_id_c", _trimmed("customer_id"))
        .withColumn("_product_id_c", _trimmed("product_id"))
        .withColumn("_order_date_c", _parse_multi_format_date("order_date"))
        .withColumn("_quantity_c", _parse_strict_int("quantity"))
        .withColumn("_unit_price_c", _parse_strict_double("unit_price"))
        .withColumn("_discount_c", _parse_strict_double("discount"))
        .withColumn("_channel_c", _map_lookup("channel", CHANNEL_MAP))
        .withColumn("_city_c", _map_lookup("city", CITY_MAP))
    )

    corrupt = F.col("_is_corrupt")
    miss_order_id = _is_blank("order_id")
    miss_cust_id = _is_blank("customer_id")
    miss_prod_id = _is_blank("product_id")
    miss_key = miss_order_id | miss_cust_id | miss_prod_id

    bad_qty = F.col("_quantity_c").isNull() | (F.col("_quantity_c") <= 0)
    bad_price = F.col("_unit_price_c").isNull() | (F.col("_unit_price_c") <= 0.0)
    bad_disc_neg = F.col("_discount_c").isNull() | (F.col("_discount_c") < 0.0)
    bad_disc_gt_gross = (
        F.col("_quantity_c").isNotNull() & (F.col("_quantity_c") > 0)
        & F.col("_unit_price_c").isNotNull() & (F.col("_unit_price_c") > 0.0)
        & F.col("_discount_c").isNotNull() & (F.col("_discount_c") >= 0.0)
        & (F.col("_discount_c") > (F.col("_quantity_c") * F.col("_unit_price_c") + F.lit(1e-9)))
    )
    bad_numeric = bad_qty | bad_price | bad_disc_neg | bad_disc_gt_gross

    bad_date = F.col("_order_date_c").isNull()
    bad_channel = F.col("_channel_c").isNull()
    bad_city = F.col("_city_c").isNull() & (~_is_blank("city"))
    null_city = _is_blank("city")
    bad_category = bad_channel | bad_city

    has_non_dup_error = corrupt | miss_key | bad_numeric | bad_date | bad_category | null_city
    work = _apply_duplicate_check(work, "orders", raw_cols, BUSINESS_KEYS["orders"], has_non_dup_error)

    flag_to_reason = {
        "corrupt": F.when(corrupt, F.lit("Malformed CSV row structure (_corrupt_record)")),
        "miss_oid": F.when(miss_order_id, F.lit("Missing required business key: order_id")),
        "miss_cid": F.when(miss_cust_id, F.lit("Missing required business key: customer_id")),
        "miss_pid": F.when(miss_prod_id, F.lit("Missing required business key: product_id")),
        "bad_qty": F.when(bad_qty, F.concat(F.lit("Invalid quantity '"), F.coalesce(F.col("quantity"), F.lit("NULL")), F.lit("' (must be positive integer)"))),
        "bad_price": F.when(bad_price, F.concat(F.lit("Invalid unit_price '"), F.coalesce(F.col("unit_price"), F.lit("NULL")), F.lit("' (must be > 0)"))),
        "bad_disc_neg": F.when(bad_disc_neg, F.concat(F.lit("Invalid discount '"), F.coalesce(F.col("discount"), F.lit("NULL")), F.lit("' (must be >= 0)"))),
        "bad_disc_gross": F.when(bad_disc_gt_gross, F.concat(F.lit("Discount "), F.col("discount"), F.lit(" exceeds gross amount (quantity * unit_price)"))),
        "bad_date": F.when(bad_date, F.concat(F.lit("Malformed or missing order_date '"), F.coalesce(F.col("order_date"), F.lit("NULL")), F.lit("'"))),
        "bad_channel": F.when(bad_channel, F.concat(F.lit("Unexpected or missing channel '"), F.coalesce(F.col("channel"), F.lit("NULL")), F.lit("'"))),
        "bad_city": F.when(bad_city, F.concat(F.lit("Unexpected city '"), F.coalesce(F.col("city"), F.lit("NULL")), F.lit("'"))),
        "null_city": F.when(null_city, F.lit("Missing required field: city")),
        "dup": F.when(F.col("_is_duplicate"), F.lit("Duplicate order-line business key (order_id, product_id)")),
    }

    issue_flags = {
        "corrupt_record": corrupt,
        "missing_business_key": miss_key,
        "invalid_numeric": bad_numeric,
        "invalid_date": bad_date,
        "unexpected_category": bad_category,
        "null_required_field": null_city,
        "duplicate_record": F.col("_is_duplicate"),
    }

    work = _build_reason_and_primary(work, flag_to_reason, issue_flags)
    return _attach_timestamp(work, ts)


def validate_customers(df: DataFrame, run_ts: Optional[str] = None) -> DataFrame:
    """Validate and standardise customers.csv."""
    ts = run_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw_cols = RAW_COLUMNS["customers"]

    work = (
        df
        .withColumn("_customer_id_c", _trimmed("customer_id"))
        .withColumn("_customer_name_c", _trimmed("customer_name"))
        .withColumn("_email_c", F.lower(_trimmed("email")))
        .withColumn("_city_c", _map_lookup("city", CITY_MAP))
        .withColumn("_customer_segment_c", _map_lookup("customer_segment", SEGMENT_MAP))
        .withColumn("_registration_date_c", _parse_multi_format_date("registration_date"))
    )

    corrupt = F.col("_is_corrupt")
    miss_key = _is_blank("customer_id")
    bad_date = F.col("_registration_date_c").isNull()
    bad_seg = F.col("_customer_segment_c").isNull()
    bad_city = F.col("_city_c").isNull() & (~_is_blank("city"))
    bad_category = bad_seg | bad_city
    null_name = _is_blank("customer_name")
    null_email = _is_blank("email")
    null_city = _is_blank("city")
    null_req = null_name | null_email | null_city

    has_non_dup_error = corrupt | miss_key | bad_date | bad_category | null_req
    work = _apply_duplicate_check(work, "customers", raw_cols, BUSINESS_KEYS["customers"], has_non_dup_error)

    flag_to_reason = {
        "corrupt": F.when(corrupt, F.lit("Malformed CSV row structure (_corrupt_record)")),
        "miss_cid": F.when(miss_key, F.lit("Missing required business key: customer_id")),
        "bad_date": F.when(bad_date, F.concat(F.lit("Malformed or missing registration_date '"), F.coalesce(F.col("registration_date"), F.lit("NULL")), F.lit("'"))),
        "bad_seg": F.when(bad_seg, F.concat(F.lit("Unexpected or missing customer_segment '"), F.coalesce(F.col("customer_segment"), F.lit("NULL")), F.lit("'"))),
        "bad_city": F.when(bad_city, F.concat(F.lit("Unexpected city '"), F.coalesce(F.col("city"), F.lit("NULL")), F.lit("'"))),
        "null_name": F.when(null_name, F.lit("Missing required field: customer_name")),
        "null_email": F.when(null_email, F.lit("Missing required field: email")),
        "null_city": F.when(null_city, F.lit("Missing required field: city")),
        "dup": F.when(F.col("_is_duplicate"), F.lit("Duplicate customer business key (customer_id)")),
    }

    issue_flags = {
        "corrupt_record": corrupt,
        "missing_business_key": miss_key,
        "invalid_date": bad_date,
        "unexpected_category": bad_category,
        "null_required_field": null_req,
        "duplicate_record": F.col("_is_duplicate"),
    }

    work = _build_reason_and_primary(work, flag_to_reason, issue_flags)
    return _attach_timestamp(work, ts)


def validate_products(df: DataFrame, run_ts: Optional[str] = None) -> DataFrame:
    """Validate and standardise products.csv."""
    ts = run_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw_cols = RAW_COLUMNS["products"]

    work = (
        df
        .withColumn("_product_id_c", _trimmed("product_id"))
        .withColumn("_product_name_c", _trimmed("product_name"))
        .withColumn("_category_c", _map_lookup("category", CATEGORY_MAP))
        .withColumn("_brand_c", _trimmed("brand"))
        .withColumn("_list_price_c", _parse_strict_double("list_price"))
        .withColumn("_active_flag_c", _map_bool_lookup("active_flag", ACTIVE_FLAG_MAP))
    )

    corrupt = F.col("_is_corrupt")
    miss_key = _is_blank("product_id")
    bad_price = F.col("_list_price_c").isNull() | (F.col("_list_price_c") <= 0.0)
    bad_cat = F.col("_category_c").isNull()
    bad_flag = F.col("_active_flag_c").isNull()
    bad_category = bad_cat | bad_flag
    null_name = _is_blank("product_name")
    null_brand = _is_blank("brand")
    null_req = null_name | null_brand

    has_non_dup_error = corrupt | miss_key | bad_price | bad_category | null_req
    work = _apply_duplicate_check(work, "products", raw_cols, BUSINESS_KEYS["products"], has_non_dup_error)

    flag_to_reason = {
        "corrupt": F.when(corrupt, F.lit("Malformed CSV row structure (_corrupt_record)")),
        "miss_pid": F.when(miss_key, F.lit("Missing required business key: product_id")),
        "bad_price": F.when(bad_price, F.concat(F.lit("Invalid list_price '"), F.coalesce(F.col("list_price"), F.lit("NULL")), F.lit("' (must be > 0)"))),
        "bad_cat": F.when(bad_cat, F.concat(F.lit("Unexpected or missing category '"), F.coalesce(F.col("category"), F.lit("NULL")), F.lit("'"))),
        "bad_flag": F.when(bad_flag, F.concat(F.lit("Invalid active_flag '"), F.coalesce(F.col("active_flag"), F.lit("NULL")), F.lit("' (expected Y/N/TRUE/FALSE/1/0)"))),
        "null_name": F.when(null_name, F.lit("Missing required field: product_name")),
        "null_brand": F.when(null_brand, F.lit("Missing required field: brand")),
        "dup": F.when(F.col("_is_duplicate"), F.lit("Duplicate product business key (product_id)")),
    }

    issue_flags = {
        "corrupt_record": corrupt,
        "missing_business_key": miss_key,
        "invalid_numeric": bad_price,
        "unexpected_category": bad_category,
        "null_required_field": null_req,
        "duplicate_record": F.col("_is_duplicate"),
    }

    work = _build_reason_and_primary(work, flag_to_reason, issue_flags)
    return _attach_timestamp(work, ts)


def validate_payments(df: DataFrame, run_ts: Optional[str] = None) -> DataFrame:
    """Validate and standardise payments.csv.

    Note: Business key for duplicate detection is payment_id. Multiple payments
    with distinct payment_ids for the same order_id are preserved for Member 2
    so split/retry payments are handled properly during integration.
    """
    ts = run_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw_cols = RAW_COLUMNS["payments"]

    work = (
        df
        .withColumn("_payment_id_c", _trimmed("payment_id"))
        .withColumn("_order_id_c", _trimmed("order_id"))
        .withColumn("_payment_date_c", _parse_multi_format_date("payment_date"))
        .withColumn("_payment_method_c", _map_lookup("payment_method", PAYMENT_METHOD_MAP))
        .withColumn("_payment_amount_c", _parse_strict_double("payment_amount"))
        .withColumn("_payment_status_c", _map_lookup("payment_status", PAYMENT_STATUS_MAP))
    )

    corrupt = F.col("_is_corrupt")
    miss_pay_id = _is_blank("payment_id")
    miss_ord_id = _is_blank("order_id")
    miss_key = miss_pay_id | miss_ord_id
    bad_amount = F.col("_payment_amount_c").isNull() | (F.col("_payment_amount_c") <= 0.0)
    bad_date = F.col("_payment_date_c").isNull()
    bad_method = F.col("_payment_method_c").isNull()
    bad_status = F.col("_payment_status_c").isNull()
    bad_category = bad_method | bad_status

    has_non_dup_error = corrupt | miss_key | bad_amount | bad_date | bad_category
    work = _apply_duplicate_check(work, "payments", raw_cols, BUSINESS_KEYS["payments"], has_non_dup_error)

    flag_to_reason = {
        "corrupt": F.when(corrupt, F.lit("Malformed CSV row structure (_corrupt_record)")),
        "miss_pay": F.when(miss_pay_id, F.lit("Missing required business key: payment_id")),
        "miss_oid": F.when(miss_ord_id, F.lit("Missing required business key: order_id")),
        "bad_amt": F.when(bad_amount, F.concat(F.lit("Invalid payment_amount '"), F.coalesce(F.col("payment_amount"), F.lit("NULL")), F.lit("' (must be > 0)"))),
        "bad_date": F.when(bad_date, F.concat(F.lit("Malformed or missing payment_date '"), F.coalesce(F.col("payment_date"), F.lit("NULL")), F.lit("'"))),
        "bad_method": F.when(bad_method, F.concat(F.lit("Unexpected or missing payment_method '"), F.coalesce(F.col("payment_method"), F.lit("NULL")), F.lit("'"))),
        "bad_status": F.when(bad_status, F.concat(F.lit("Unexpected or missing payment_status '"), F.coalesce(F.col("payment_status"), F.lit("NULL")), F.lit("'"))),
        "dup": F.when(F.col("_is_duplicate"), F.lit("Duplicate payment business key (payment_id)")),
    }

    issue_flags = {
        "corrupt_record": corrupt,
        "missing_business_key": miss_key,
        "invalid_numeric": bad_amount,
        "invalid_date": bad_date,
        "unexpected_category": bad_category,
        "duplicate_record": F.col("_is_duplicate"),
    }

    work = _build_reason_and_primary(work, flag_to_reason, issue_flags)
    return _attach_timestamp(work, ts)


def validate_deliveries(df: DataFrame, run_ts: Optional[str] = None) -> DataFrame:
    """Validate and standardise deliveries.csv.

    delivery_date may legitimately be null when delivery_status is IN_TRANSIT,
    DISPATCHED, CANCELLED, or FAILED. However, a blank delivery_date on a
    DELIVERED shipment, a malformed non-blank date, or delivery_date earlier
    than dispatch_date are quarantined.
    """
    ts = run_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw_cols = RAW_COLUMNS["deliveries"]

    work = (
        df
        .withColumn("_delivery_id_c", _trimmed("delivery_id"))
        .withColumn("_order_id_c", _trimmed("order_id"))
        .withColumn("_dispatch_date_c", _parse_multi_format_date("dispatch_date"))
        .withColumn("_delivery_date_c", _parse_multi_format_date("delivery_date"))
        .withColumn("_delivery_status_c", _map_lookup("delivery_status", DELIVERY_STATUS_MAP))
        .withColumn("_courier_partner_c", _trimmed("courier_partner"))
    )

    corrupt = F.col("_is_corrupt")
    miss_del_id = _is_blank("delivery_id")
    miss_ord_id = _is_blank("order_id")
    miss_key = miss_del_id | miss_ord_id

    bad_dispatch_date = F.col("_dispatch_date_c").isNull()
    bad_delivery_date_syntax = (~_is_blank("delivery_date")) & F.col("_delivery_date_c").isNull()
    missing_delivered_date = (F.col("_delivery_status_c") == "DELIVERED") & _is_blank("delivery_date")
    delivery_before_dispatch = (
        F.col("_dispatch_date_c").isNotNull()
        & F.col("_delivery_date_c").isNotNull()
        & (F.col("_delivery_date_c") < F.col("_dispatch_date_c"))
    )
    bad_date = bad_dispatch_date | bad_delivery_date_syntax | missing_delivered_date | delivery_before_dispatch

    bad_status = F.col("_delivery_status_c").isNull()
    null_courier = _is_blank("courier_partner")

    has_non_dup_error = corrupt | miss_key | bad_date | bad_status | null_courier
    work = _apply_duplicate_check(work, "deliveries", raw_cols, BUSINESS_KEYS["deliveries"], has_non_dup_error)

    flag_to_reason = {
        "corrupt": F.when(corrupt, F.lit("Malformed CSV row structure (_corrupt_record)")),
        "miss_del": F.when(miss_del_id, F.lit("Missing required business key: delivery_id")),
        "miss_oid": F.when(miss_ord_id, F.lit("Missing required business key: order_id")),
        "bad_disp": F.when(bad_dispatch_date, F.concat(F.lit("Malformed or missing dispatch_date '"), F.coalesce(F.col("dispatch_date"), F.lit("NULL")), F.lit("'"))),
        "bad_del_fmt": F.when(bad_delivery_date_syntax, F.concat(F.lit("Malformed delivery_date '"), F.coalesce(F.col("delivery_date"), F.lit("NULL")), F.lit("'"))),
        "miss_del_dt": F.when(missing_delivered_date, F.lit("Missing delivery_date for DELIVERED status")),
        "del_before_disp": F.when(delivery_before_dispatch, F.concat(F.lit("delivery_date '"), F.col("delivery_date"), F.lit("' is earlier than dispatch_date '"), F.col("dispatch_date"), F.lit("'"))),
        "bad_status": F.when(bad_status, F.concat(F.lit("Unexpected or missing delivery_status '"), F.coalesce(F.col("delivery_status"), F.lit("NULL")), F.lit("'"))),
        "null_courier": F.when(null_courier, F.lit("Missing required field: courier_partner")),
        "dup": F.when(F.col("_is_duplicate"), F.lit("Duplicate delivery business key (delivery_id)")),
    }

    issue_flags = {
        "corrupt_record": corrupt,
        "missing_business_key": miss_key,
        "invalid_date": bad_date,
        "unexpected_category": bad_status,
        "null_required_field": null_courier,
        "duplicate_record": F.col("_is_duplicate"),
    }

    work = _build_reason_and_primary(work, flag_to_reason, issue_flags)
    return _attach_timestamp(work, ts)


# ---------------------------------------------------------------------------
# Separate Clean & Rejected DataFrames
# ---------------------------------------------------------------------------

CLEAN_SELECT_MAP: Dict[str, List[Tuple[str, str]]] = {
    "orders": [
        ("_order_id_c", "order_id"),
        ("_order_date_c", "order_date"),
        ("_customer_id_c", "customer_id"),
        ("_product_id_c", "product_id"),
        ("_quantity_c", "quantity"),
        ("_unit_price_c", "unit_price"),
        ("_discount_c", "discount"),
        ("_channel_c", "channel"),
        ("_city_c", "city"),
        ("ingestion_timestamp", "ingestion_timestamp"),
    ],
    "customers": [
        ("_customer_id_c", "customer_id"),
        ("_customer_name_c", "customer_name"),
        ("_email_c", "email"),
        ("_city_c", "city"),
        ("_customer_segment_c", "customer_segment"),
        ("_registration_date_c", "registration_date"),
        ("ingestion_timestamp", "ingestion_timestamp"),
    ],
    "products": [
        ("_product_id_c", "product_id"),
        ("_product_name_c", "product_name"),
        ("_category_c", "category"),
        ("_brand_c", "brand"),
        ("_list_price_c", "list_price"),
        ("_active_flag_c", "active_flag"),
        ("ingestion_timestamp", "ingestion_timestamp"),
    ],
    "payments": [
        ("_payment_id_c", "payment_id"),
        ("_order_id_c", "order_id"),
        ("_payment_date_c", "payment_date"),
        ("_payment_method_c", "payment_method"),
        ("_payment_amount_c", "payment_amount"),
        ("_payment_status_c", "payment_status"),
        ("ingestion_timestamp", "ingestion_timestamp"),
    ],
    "deliveries": [
        ("_delivery_id_c", "delivery_id"),
        ("_order_id_c", "order_id"),
        ("_dispatch_date_c", "dispatch_date"),
        ("_delivery_date_c", "delivery_date"),
        ("_delivery_status_c", "delivery_status"),
        ("_courier_partner_c", "courier_partner"),
        ("ingestion_timestamp", "ingestion_timestamp"),
    ],
}


def separate_clean_and_rejected(
    validated_df: DataFrame,
    dataset_name: str,
) -> Tuple[DataFrame, DataFrame]:
    """Split a validated DataFrame into typed clean and lossless rejected DataFrames."""
    if dataset_name not in CLEAN_SELECT_MAP:
        raise ValueError(f"Unknown dataset name: {dataset_name}")

    validated_df = validated_df.cache()

    clean_select = [F.col(src).alias(dst) for src, dst in CLEAN_SELECT_MAP[dataset_name]]
    clean_df = validated_df.filter(F.col("quality_issue").isNull()).select(*clean_select)

    raw_cols = RAW_COLUMNS[dataset_name]
    rejected_df = (
        validated_df
        .filter(F.col("quality_issue").isNotNull())
        .select(
            *raw_cols,
            "business_key",
            "quality_issue",
            "rejection_reason",
            "all_issues",
            "ingestion_timestamp",
        )
    )
    return clean_df, rejected_df


# ---------------------------------------------------------------------------
# Quality & Reconciliation Reporting (No Double-Counting)
# ---------------------------------------------------------------------------

def generate_quality_report(
    validated_dfs: Dict[str, DataFrame],
    clean_dfs: Dict[str, DataFrame],
    rejected_dfs: Dict[str, DataFrame],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
    """Compute non-double-counted data quality breakdown and reconciliation summary.

    Primary issue counts are mutually exclusive per row (using ISSUE_PRIORITY),
    so their sum equals rejected_records identically. An informational
    `any_occurrence_count` column is also provided in the quality report for rows
    that triggered multiple rules simultaneously.
    """
    quality_rows: List[Dict[str, object]] = []
    reconciliation_rows: List[Dict[str, object]] = []

    totals = {
        "source_records": 0,
        "accepted_records": 0,
        "rejected_records": 0,
        "corrupt_records": 0,
        "missing_business_key_records": 0,
        "invalid_numeric_records": 0,
        "invalid_date_records": 0,
        "unexpected_category_records": 0,
        "null_records": 0,
        "duplicate_records": 0,
        "sum_primary_issues": 0,
    }

    for name in DATASETS:
        v_df = validated_dfs[name]
        source_cnt = v_df.count()
        accepted_cnt = clean_dfs[name].count()
        rejected_cnt = rejected_dfs[name].count()

        # Primary issue breakdown (guaranteed disjoint -> zero double-counting)
        primary_map: Dict[str, int] = {issue: 0 for issue in ISSUE_PRIORITY}
        for row in (
            rejected_dfs[name]
            .groupBy("quality_issue")
            .count()
            .collect()
        ):
            primary_map[row["quality_issue"]] = int(row["count"])

        # Informational any-occurrence counts (may overlap across rows with multiple issues)
        any_agg_exprs = []
        available_flags = [i for i in ISSUE_PRIORITY if f"_flag_{i}" in v_df.columns]
        for issue in available_flags:
            any_agg_exprs.append(F.sum(F.when(F.col(f"_flag_{issue}"), 1).otherwise(0)).alias(issue))
        any_stats = v_df.agg(*any_agg_exprs).collect()[0].asDict() if any_agg_exprs else {}

        for issue in ISSUE_PRIORITY:
            p_cnt = primary_map[issue]
            a_cnt = int(any_stats.get(issue, 0) or 0)
            pct_src = round((p_cnt / source_cnt * 100.0), 4) if source_cnt > 0 else 0.0
            pct_rej = round((p_cnt / rejected_cnt * 100.0), 4) if rejected_cnt > 0 else 0.0
            quality_rows.append({
                "dataset": name,
                "quality_issue": issue,
                "primary_issue_count": p_cnt,
                "any_occurrence_count": a_cnt,
                "pct_of_source": pct_src,
                "pct_of_rejected": pct_rej,
            })

        sum_primary = sum(primary_map.values())
        recon_diff = source_cnt - (accepted_cnt + rejected_cnt)
        status = "PASS" if (recon_diff == 0 and sum_primary == rejected_cnt) else "FAIL"

        rec_row = {
            "dataset": name,
            "source_records": source_cnt,
            "accepted_records": accepted_cnt,
            "rejected_records": rejected_cnt,
            "corrupt_records": primary_map["corrupt_record"],
            "missing_business_key_records": primary_map["missing_business_key"],
            "invalid_numeric_records": primary_map["invalid_numeric"],
            "invalid_date_records": primary_map["invalid_date"],
            "unexpected_category_records": primary_map["unexpected_category"],
            "null_records": primary_map["null_required_field"],
            "duplicate_records": primary_map["duplicate_record"],
            "sum_primary_issues": sum_primary,
            "reconciliation_diff": recon_diff,
            "reconciliation_status": status,
        }
        reconciliation_rows.append(rec_row)

        for k in totals:
            totals[k] += int(rec_row[k])

        logger.info(
            "Reconciliation %-10s | source=%7s | accepted=%7s | rejected=%6s | dup=%4s | diff=%d | status=%s",
            name,
            f"{source_cnt:,}",
            f"{accepted_cnt:,}",
            f"{rejected_cnt:,}",
            f"{primary_map['duplicate_record']:,}",
            recon_diff,
            status,
        )

    total_diff = totals["source_records"] - (totals["accepted_records"] + totals["rejected_records"])
    total_status = (
        "PASS"
        if (total_diff == 0 and totals["sum_primary_issues"] == totals["rejected_records"])
        else "FAIL"
    )
    reconciliation_rows.append({
        "dataset": "TOTAL",
        **totals,
        "reconciliation_diff": total_diff,
        "reconciliation_status": total_status,
    })

    # Print formatted tables to stdout for clear execution logs
    print("\n" + "=" * 96)
    print("MEMBER 1 RECONCILIATION SUMMARY (Primary mutually exclusive counts - NO double-counting)")
    print("=" * 96)
    header = (
        f"{'Dataset':<11} {'Source':>9} {'Accepted':>9} {'Rejected':>8} "
        f"{'MissKey':>7} {'BadNum':>6} {'BadDate':>7} {'BadCat':>6} {'Null':>5} {'Dup':>5} {'Diff':>5} {'Status':>6}"
    )
    print(header)
    print("-" * len(header))
    for r in reconciliation_rows:
        print(
            f"{r['dataset']:<11} {r['source_records']:>9,} {r['accepted_records']:>9,} {r['rejected_records']:>8,} "
            f"{r['missing_business_key_records']:>7,} {r['invalid_numeric_records']:>6,} {r['invalid_date_records']:>7,} "
            f"{r['unexpected_category_records']:>6,} {r['null_records']:>5,} {r['duplicate_records']:>5,} "
            f"{r['reconciliation_diff']:>5} {r['reconciliation_status']:>6}"
        )

    return quality_rows, reconciliation_rows


# ---------------------------------------------------------------------------
# Save Outputs (Idempotent Overwrite)
# ---------------------------------------------------------------------------

def _write_csv_report(rows: List[Dict[str, object]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    fieldnames = list(rows[0].keys())
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    logger.info("Saved CSV report: %s (%d rows)", output_path, len(rows))


def save_outputs(
    clean_dfs: Dict[str, DataFrame],
    rejected_dfs: Dict[str, DataFrame],
    quality_rows: List[Dict[str, object]],
    reconciliation_rows: List[Dict[str, object]],
    clean_dir: Path | str = DEFAULT_CLEAN_DIR,
    rejected_dir: Path | str = DEFAULT_REJECTED_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
) -> Dict[str, Path]:
    """Persist clean/rejected Parquet outputs and CSV reports using idempotent overwrite mode."""
    clean_base = Path(clean_dir)
    rejected_base = Path(rejected_dir)
    reports_base = Path(reports_dir)

    clean_base.mkdir(parents=True, exist_ok=True)
    rejected_base.mkdir(parents=True, exist_ok=True)
    reports_base.mkdir(parents=True, exist_ok=True)

    output_paths: Dict[str, Path] = {}

    for name in DATASETS:
        c_path = clean_base / f"{name}_clean"
        r_path = rejected_base / f"{name}_rejected"

        # Sensible file count: coalesce small dims to 1 file; keep orders/payments/deliveries balanced
        clean_parts = 1 if name in ("customers", "products") else 4
        clean_dfs[name].coalesce(clean_parts).write.mode("overwrite").parquet(str(c_path))
        rejected_dfs[name].coalesce(1).write.mode("overwrite").parquet(str(r_path))

        output_paths[f"{name}_clean"] = c_path
        output_paths[f"{name}_rejected"] = r_path
        logger.info("Saved Parquet outputs for %-10s -> %s | %s", name, c_path.name, r_path.name)

    dq_report_path = reports_base / "member1_data_quality_report.csv"
    recon_report_path = reports_base / "member1_reconciliation_report.csv"
    _write_csv_report(quality_rows, dq_report_path)
    _write_csv_report(reconciliation_rows, recon_report_path)

    output_paths["data_quality_report"] = dq_report_path
    output_paths["reconciliation_report"] = recon_report_path
    return output_paths


def verify_saved_parquet(
    spark: SparkSession,
    clean_dir: Path | str,
    rejected_dir: Path | str,
    expected_counts: Dict[str, Tuple[int, int]],
) -> bool:
    """Read back saved Parquet datasets and verify row counts match reconciliation."""
    all_ok = True
    clean_base = Path(clean_dir)
    rejected_base = Path(rejected_dir)

    print("\n" + "=" * 72)
    print("PARQUET READ-BACK VERIFICATION")
    print("=" * 72)
    for name in DATASETS:
        exp_clean, exp_rej = expected_counts[name]
        got_clean = spark.read.parquet(str(clean_base / f"{name}_clean")).count()
        got_rej = spark.read.parquet(str(rejected_base / f"{name}_rejected")).count()
        ok = (got_clean == exp_clean) and (got_rej == exp_rej)
        all_ok = all_ok and ok
        status = "PASS" if ok else "FAIL"
        print(
            f"  {name:<11} | clean: {got_clean:>7,} (expected {exp_clean:>7,}) "
            f"| rejected: {got_rej:>6,} (expected {exp_rej:>6,}) | {status}"
        )
    return all_ok


# ---------------------------------------------------------------------------
# Pipeline Orchestration
# ---------------------------------------------------------------------------

def run_pipeline(
    spark: SparkSession,
    input_dir: Path | str = DEFAULT_INPUT_DIR,
    clean_dir: Path | str = DEFAULT_CLEAN_DIR,
    rejected_dir: Path | str = DEFAULT_REJECTED_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
    show_samples: bool = True,
    verify_outputs: bool = True,
) -> Dict[str, object]:
    """Execute end-to-end Member 1 ingestion, profiling, validation, reporting, and save."""
    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Starting QuickCart Member 1 Pipeline | run_ts=%s UTC", run_ts)
    logger.info("Input dir    : %s", Path(input_dir))
    logger.info("Clean dir    : %s", Path(clean_dir))
    logger.info("Rejected dir : %s", Path(rejected_dir))
    logger.info("Reports dir  : %s", Path(reports_dir))

    target_schemas = define_schemas()
    raw_schemas = define_raw_schemas()

    raw_dfs = load_datasets(spark, input_dir=input_dir, raw_schemas=raw_schemas)
    if show_samples:
        inspect_schemas(raw_dfs, target_schemas=target_schemas, sample_rows=5)
    profiles = profile_datasets(raw_dfs)

    logger.info("=== Mission 2: Running Data Quality Validations ===")
    validators = {
        "orders": validate_orders,
        "customers": validate_customers,
        "products": validate_products,
        "payments": validate_payments,
        "deliveries": validate_deliveries,
    }

    validated_dfs: Dict[str, DataFrame] = {}
    clean_dfs: Dict[str, DataFrame] = {}
    rejected_dfs: Dict[str, DataFrame] = {}

    for name in DATASETS:
        v_df = validators[name](raw_dfs[name], run_ts=run_ts)
        c_df, r_df = separate_clean_and_rejected(v_df, dataset_name=name)
        validated_dfs[name] = v_df
        clean_dfs[name] = c_df
        rejected_dfs[name] = r_df

    quality_rows, reconciliation_rows = generate_quality_report(validated_dfs, clean_dfs, rejected_dfs)
    output_paths = save_outputs(
        clean_dfs,
        rejected_dfs,
        quality_rows,
        reconciliation_rows,
        clean_dir=clean_dir,
        rejected_dir=rejected_dir,
        reports_dir=reports_dir,
    )

    if show_samples:
        print("\n" + "=" * 72)
        print("SAMPLE REJECTED RECORDS (orders_rejected)")
        print("=" * 72)
        rejected_dfs["orders"].select(
            "order_id", "product_id", "order_date", "quantity",
            "unit_price", "discount", "channel", "quality_issue", "rejection_reason",
        ).show(10, truncate=False)

    parquet_ok = True
    if verify_outputs:
        expected_counts = {
            r["dataset"]: (int(r["accepted_records"]), int(r["rejected_records"]))
            for r in reconciliation_rows
            if r["dataset"] != "TOTAL"
        }
        parquet_ok = verify_saved_parquet(spark, clean_dir, rejected_dir, expected_counts)

    # Free cached DataFrames cleanly
    for df in raw_dfs.values():
        df.unpersist()
    for df in validated_dfs.values():
        df.unpersist()

    total_row = next(r for r in reconciliation_rows if r["dataset"] == "TOTAL")
    if total_row["reconciliation_status"] != "PASS" or not parquet_ok:
        raise RuntimeError(
            f"Pipeline reconciliation/verification failed: "
            f"recon_status={total_row['reconciliation_status']}, parquet_ok={parquet_ok}"
        )

    logger.info("Member 1 Pipeline completed successfully | reconciliation=PASS | parquet_verified=%s", parquet_ok)
    return {
        "profiles": profiles,
        "quality_rows": quality_rows,
        "reconciliation_rows": reconciliation_rows,
        "output_paths": output_paths,
        "parquet_verified": parquet_ok,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="QuickCart Day 05 Hackathon — Member 1 Data Ingestion & Quality Pipeline"
    )
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT_DIR, help="Directory with source CSV files.")
    parser.add_argument("--clean-dir", type=Path, default=DEFAULT_CLEAN_DIR, help="Directory for clean Parquet outputs.")
    parser.add_argument("--rejected-dir", type=Path, default=DEFAULT_REJECTED_DIR, help="Directory for rejected Parquet outputs.")
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR, help="Directory for CSV reports and logs.")
    parser.add_argument("--master", type=str, default="local[4]", help="Spark master URL (default: local[4]).")
    parser.add_argument("--driver-memory", type=str, default="1536m", help="Spark driver memory (default: 1536m).")
    parser.add_argument("--shuffle-partitions", type=int, default=8, help="Spark SQL shuffle partitions (default: 8).")
    parser.add_argument("--no-samples", action="store_true", help="Skip printing schema/sample record previews.")
    parser.add_argument("--log-file", type=Path, default=None, help="Optional execution log path.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    log_path = args.log_file if args.log_file is not None else (args.reports_dir / "member1_execution.log")
    configure_logging(log_file=log_path)

    spark = create_spark_session(
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        run_pipeline(
            spark=spark,
            input_dir=args.input_dir,
            clean_dir=args.clean_dir,
            rejected_dir=args.rejected_dir,
            reports_dir=args.reports_dir,
            show_samples=not args.no_samples,
            verify_outputs=True,
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
