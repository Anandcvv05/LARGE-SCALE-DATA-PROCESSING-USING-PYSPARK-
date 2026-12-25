"""QuickCart Day 05 PySpark Hackathon — Member 2 Implementation.

Role: Member 2 – Data Integration Engineer
Assigned Mission: Mission 3 – Multi-Source Data Integration

Integrates the five cleaned Parquet datasets prepared by Member 1:
  - data/clean/orders_clean       (grain: order_id, product_id)
  - data/clean/customers_clean    (grain: customer_id)
  - data/clean/products_clean     (grain: product_id)
  - data/clean/payments_clean     (grain: payment_id; 1:N with order_id)
  - data/clean/deliveries_clean   (grain: delivery_id; 1:N possible with order_id)

Produces a validated integrated order-line dataset at (order_id, product_id)
grain with pre-aggregated order-level payment and delivery summaries so no
one-to-many join can multiply order-line revenue. Preserves every unmatched
and multi-record exception dataset separately in Parquet plus CSV reports.

Scope boundary: Member 1's ingestion/DQ outputs and Member 3's downstream
analytics/window rankings are intentionally untouched.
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

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Constants & Output Contracts
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CLEAN_DIR = PROJECT_ROOT / "data" / "clean"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "outputs" / "integration"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"

CLEAN_DATASETS: Tuple[str, ...] = (
    "orders",
    "customers",
    "products",
    "payments",
    "deliveries",
)

BUSINESS_KEYS: Dict[str, List[str]] = {
    "orders": ["order_id", "product_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "payments": ["payment_id"],
    "deliveries": ["delivery_id"],
}

REQUIRED_INPUT_COLUMNS: Dict[str, List[str]] = {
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

# Exact required output columns (Section 5) followed by integration metadata
INTEGRATED_REQUIRED_COLUMNS: List[str] = [
    # Order information
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount",
    "channel",
    "city",
    # Customer information
    "customer_name",
    "email",
    "customer_segment",
    "registration_date",
    # Product information
    "product_name",
    "category",
    "brand",
    "list_price",
    "active_flag",
    # Payment information (order-level aggregated to avoid 1:N multiplication)
    "payment_status",
    "payment_method",
    "payment_amount",
    # Delivery information (deterministic latest delivery per order_id)
    "delivery_status",
    "dispatch_date",
    "delivery_date",
    "courier_partner",
]

INTEGRATED_METADATA_COLUMNS: List[str] = [
    "payment_date",
    "payment_count",
    "payment_success_amount",
    "payment_methods_all",
    "payment_statuses_all",
    "delivery_count",
    "order_line_count",
    "customer_matched",
    "product_matched",
    "payment_matched",
    "delivery_matched",
    "has_multiple_payments",
    "has_multiple_deliveries",
    "integration_timestamp",
]

OUTPUT_PARQUET_FOLDERS: Tuple[str, ...] = (
    "integrated_orders",
    "unmatched_customers",
    "unmatched_products",
    "unmatched_payments",
    "unmatched_deliveries",
    "multiple_payment_orders",
    "multiple_delivery_orders",
)

logger = logging.getLogger("quickcart.member2")


# ---------------------------------------------------------------------------
# Logging & SparkSession Helpers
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


def create_spark_session(
    app_name: str = "QuickCart-Member2-Integration",
    master: str = "local[4]",
    driver_memory: str = "1536m",
    shuffle_partitions: int = 8,
    ui_enabled: bool = False,
) -> SparkSession:
    """Create and configure a SparkSession for multi-source data integration."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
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
        "SparkSession created | app=%s | version=%s | master=%s | driver_memory=%s | shuffle_partitions=%d",
        spark.sparkContext.appName,
        spark.version,
        spark.sparkContext.master,
        driver_memory,
        shuffle_partitions,
    )
    return spark


# ---------------------------------------------------------------------------
# Loading, Key Detection & Input Inspection
# ---------------------------------------------------------------------------

def load_clean_datasets(
    spark: SparkSession,
    clean_dir: Path | str = DEFAULT_CLEAN_DIR,
    cache: bool = True,
) -> Dict[str, DataFrame]:
    """Load all five Member 1 cleaned Parquet datasets with contract checks.

    Raises FileNotFoundError clearly listing missing folders rather than
    silently creating replacement data.
    """
    base = Path(clean_dir)
    missing_paths: List[str] = []
    for name in CLEAN_DATASETS:
        folder = base / f"{name}_clean"
        if not folder.exists() or not folder.is_dir():
            missing_paths.append(str(folder))

    if missing_paths:
        raise FileNotFoundError(
            "Missing required Member 1 cleaned Parquet dataset(s): "
            + ", ".join(missing_paths)
            + ". Please obtain the cleaned handover from Member 1 "
            "(see docs/member1_handover.md) or pass --clean-dir."
        )

    datasets: Dict[str, DataFrame] = {}
    for name in CLEAN_DATASETS:
        path = base / f"{name}_clean"
        df = spark.read.parquet(str(path))

        missing_cols = [c for c in REQUIRED_INPUT_COLUMNS[name] if c not in df.columns]
        if missing_cols:
            raise ValueError(
                f"Dataset '{name}_clean' is missing required column(s): {missing_cols}"
            )

        if cache:
            df = df.cache()
        row_count = df.count()
        datasets[name] = df
        logger.info("Loaded %-11s from %s | rows=%s", f"{name}_clean", path, f"{row_count:,}")

    return datasets


def detect_duplicate_keys(
    df: DataFrame,
    key_columns: List[str],
    dataset_name: str = "",
) -> Dict[str, object]:
    """Inspect a DataFrame for duplicate business/join keys."""
    total_rows = df.count()
    distinct_keys = df.select(*key_columns).distinct().count()
    dup_groups_df = (
        df.groupBy(*key_columns)
        .agg(F.count("*").alias("key_count"))
        .filter(F.col("key_count") > 1)
    )
    duplicate_key_groups = dup_groups_df.count()
    extra_duplicate_rows = total_rows - distinct_keys
    has_duplicates = duplicate_key_groups > 0

    if dataset_name:
        logger.info(
            "Key check | dataset=%-18s | keys=%s | rows=%s | distinct=%s | dup_groups=%s | extra_rows=%s",
            dataset_name,
            ",".join(key_columns),
            f"{total_rows:,}",
            f"{distinct_keys:,}",
            f"{duplicate_key_groups:,}",
            f"{extra_duplicate_rows:,}",
        )

    return {
        "dataset": dataset_name,
        "key_columns": list(key_columns),
        "total_rows": total_rows,
        "distinct_keys": distinct_keys,
        "duplicate_key_groups": duplicate_key_groups,
        "extra_duplicate_rows": extra_duplicate_rows,
        "has_duplicates": has_duplicates,
    }


def inspect_input_datasets(
    datasets: Dict[str, DataFrame],
    show_samples: bool = True,
) -> Dict[str, Dict[str, object]]:
    """Inspect schemas, row counts, null counts, and key uniqueness for all inputs."""
    logger.info("=== Inspecting Five Cleaned Input Datasets ===")
    summaries: Dict[str, Dict[str, object]] = {}

    for name in CLEAN_DATASETS:
        df = datasets[name]
        row_count = df.count()
        pk_cols = BUSINESS_KEYS[name]

        null_exprs = [
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
            for c in df.columns
        ]
        null_counts = {k: int(v or 0) for k, v in df.agg(*null_exprs).collect()[0].asDict().items()}
        pk_check = detect_duplicate_keys(df, pk_cols, dataset_name=f"{name}_clean")

        fk_order_check: Optional[Dict[str, object]] = None
        if name in ("orders", "payments", "deliveries"):
            fk_order_check = detect_duplicate_keys(df, ["order_id"], dataset_name=f"{name}_clean[order_id]")

        summaries[name] = {
            "row_count": row_count,
            "schema": [(f.name, f.dataType.simpleString(), f.nullable) for f in df.schema.fields],
            "primary_key_check": pk_check,
            "order_id_check": fk_order_check,
            "null_counts": null_counts,
        }

        if show_samples:
            print(f"\n{'=' * 72}")
            print(f"INPUT DATASET: {name}_clean | rows={row_count:,} | primary_key={pk_cols}")
            print(f"{'=' * 72}")
            df.printSchema()
            non_zero_nulls = {c: n for c, n in null_counts.items() if n > 0}
            print(f"Null counts (non-zero): {non_zero_nulls if non_zero_nulls else 'None (0 nulls)'}")
            df.show(3, truncate=False)

    return summaries


# ---------------------------------------------------------------------------
# Unmatched Record Identification (LEFT ANTI JOIN)
# ---------------------------------------------------------------------------

def identify_unmatched_records(
    orders_df: DataFrame,
    customers_df: DataFrame,
    products_df: DataFrame,
    payments_df: DataFrame,
    deliveries_df: DataFrame,
) -> Dict[str, DataFrame]:
    """Identify every unmatched record across all sources using LEFT ANTI JOIN.

    Never drops unmatched records silently; each returned DataFrame is persisted
    or reconciled in reports for root-cause investigation.
    """
    distinct_order_ids = orders_df.select("order_id").distinct()

    unmatched_customers = orders_df.join(
        F.broadcast(customers_df.select("customer_id").distinct()),
        on="customer_id",
        how="left_anti",
    )
    unmatched_products = orders_df.join(
        F.broadcast(products_df.select("product_id").distinct()),
        on="product_id",
        how="left_anti",
    )
    orders_without_payments = orders_df.join(
        payments_df.select("order_id").distinct(),
        on="order_id",
        how="left_anti",
    )
    unmatched_payments = payments_df.join(
        distinct_order_ids,
        on="order_id",
        how="left_anti",
    )
    orders_without_deliveries = orders_df.join(
        deliveries_df.select("order_id").distinct(),
        on="order_id",
        how="left_anti",
    )
    unmatched_deliveries = deliveries_df.join(
        distinct_order_ids,
        on="order_id",
        how="left_anti",
    )

    return {
        "unmatched_customers": unmatched_customers,
        "unmatched_products": unmatched_products,
        "orders_without_payments": orders_without_payments,
        "unmatched_payments": unmatched_payments,
        "orders_without_deliveries": orders_without_deliveries,
        "unmatched_deliveries": unmatched_deliveries,
    }


# ---------------------------------------------------------------------------
# Join Validation Helper
# ---------------------------------------------------------------------------

def validate_join_counts(
    join_name: str,
    left_df: DataFrame,
    right_df: DataFrame,
    joined_df: DataFrame,
    join_key: str,
    left_business_keys: List[str],
    right_business_keys: List[str],
    join_type: str,
    join_rationale: str,
    right_original_df: Optional[DataFrame] = None,
    right_original_business_keys: Optional[List[str]] = None,
    is_broadcast: bool = False,
) -> Dict[str, object]:
    """Validate row counts, unmatched keys, duplicate keys, and multiplication.

    Cross-checks LEFT JOIN output against INNER JOIN (matched rows) and
    LEFT ANTI JOIN (unmatched left/right rows).
    """
    input_left_rows = left_df.count()
    input_right_rows = right_df.count()
    output_rows = joined_df.count()
    row_delta = output_rows - input_left_rows

    right_orig_rows = right_original_df.count() if right_original_df is not None else input_right_rows

    left_distinct_keys = left_df.select(join_key).distinct().count()
    right_distinct_keys = right_df.select(join_key).distinct().count()

    # Cross-check with INNER JOIN and LEFT ANTI JOIN on the join key
    inner_join_rows = left_df.join(right_df.select(join_key), on=join_key, how="inner").count()
    left_unmatched_rows = left_df.join(right_df.select(join_key).distinct(), on=join_key, how="left_anti").count()
    right_unmatched_rows = right_df.join(left_df.select(join_key).distinct(), on=join_key, how="left_anti").count()

    right_orig_unmatched_rows = right_unmatched_rows
    if right_original_df is not None:
        right_orig_unmatched_rows = right_original_df.join(
            left_df.select(join_key).distinct(),
            on=join_key,
            how="left_anti",
        ).count()

    left_dup_check = detect_duplicate_keys(left_df, left_business_keys)
    right_dup_check = detect_duplicate_keys(right_df, right_business_keys)
    out_dup_check = detect_duplicate_keys(joined_df, left_business_keys)

    right_orig_dup_rows = 0
    if right_original_df is not None and right_original_business_keys is not None:
        right_orig_dup_rows = int(
            detect_duplicate_keys(right_original_df, right_original_business_keys)["extra_duplicate_rows"]
        )

    right_join_key_dup_rows = input_right_rows - right_distinct_keys
    unexpected_multiplication = (row_delta != 0) or (int(out_dup_check["extra_duplicate_rows"]) > 0)
    count_invariant_ok = (inner_join_rows + left_unmatched_rows == input_left_rows)
    no_right_join_dups = (right_join_key_dup_rows == 0)

    status = "PASS" if (not unexpected_multiplication and count_invariant_ok and no_right_join_dups) else "FAIL"

    logger.info(
        "Join validation | %-22s | left=%s | right_in=%s | right_join=%s | out=%s | "
        "delta=%+d | inner=%s | left_unmatched=%s | right_unmatched=%s | out_dups=%d | status=%s",
        join_name,
        f"{input_left_rows:,}",
        f"{right_orig_rows:,}",
        f"{input_right_rows:,}",
        f"{output_rows:,}",
        row_delta,
        f"{inner_join_rows:,}",
        f"{left_unmatched_rows:,}",
        f"{right_orig_unmatched_rows:,}",
        int(out_dup_check["extra_duplicate_rows"]),
        status,
    )

    return {
        "join_name": join_name,
        "join_key": join_key,
        "join_type": join_type,
        "broadcast_used": is_broadcast,
        "input_left_rows": input_left_rows,
        "input_right_original_rows": right_orig_rows,
        "input_right_join_rows": input_right_rows,
        "output_rows": output_rows,
        "row_delta": row_delta,
        "left_distinct_keys": left_distinct_keys,
        "right_distinct_keys": right_distinct_keys,
        "inner_join_matched_rows": inner_join_rows,
        "left_unmatched_rows": left_unmatched_rows,
        "right_unmatched_join_keys": right_unmatched_rows,
        "right_unmatched_original_rows": right_orig_unmatched_rows,
        "left_duplicate_key_rows": int(left_dup_check["extra_duplicate_rows"]),
        "right_original_duplicate_pk_rows": right_orig_dup_rows,
        "right_join_duplicate_key_rows": right_join_key_dup_rows,
        "output_duplicate_key_rows": int(out_dup_check["extra_duplicate_rows"]),
        "unexpected_row_multiplication": unexpected_multiplication,
        "count_invariant_ok": count_invariant_ok,
        "validation_status": status,
        "join_rationale": join_rationale,
    }


# ---------------------------------------------------------------------------
# Mission 3: Multi-Source Join Functions
# ---------------------------------------------------------------------------

def integrate_customers(
    orders_df: DataFrame,
    customers_df: DataFrame,
    use_broadcast: bool = True,
) -> Tuple[DataFrame, Dict[str, object]]:
    """LEFT JOIN orders with customers on customer_id, preserving all orders."""
    cust_right = (
        customers_df.select(
            "customer_id",
            "customer_name",
            "email",
            "customer_segment",
            "registration_date",
        )
        .withColumn("_cust_matched", F.lit(True))
    )
    right_for_join = F.broadcast(cust_right) if use_broadcast else cust_right

    joined_df = (
        orders_df.join(right_for_join, on="customer_id", how="left")
        .withColumn("customer_matched", F.coalesce(F.col("_cust_matched"), F.lit(False)))
        .drop("_cust_matched")
    )

    rationale = (
        "LEFT JOIN preserves every valid order-line (including orphan customer_id values "
        "captured in unmatched_customers via LEFT ANTI JOIN). Broadcast avoids shuffling "
        "the small customers dimension (~10K rows) while keeping customers.city excluded "
        "to preserve order shipping city without column collision."
    )
    metrics = validate_join_counts(
        join_name="orders_customers",
        left_df=orders_df,
        right_df=cust_right.drop("_cust_matched"),
        joined_df=joined_df,
        join_key="customer_id",
        left_business_keys=BUSINESS_KEYS["orders"],
        right_business_keys=BUSINESS_KEYS["customers"],
        join_type="LEFT JOIN" + (" (broadcast)" if use_broadcast else ""),
        join_rationale=rationale,
        is_broadcast=use_broadcast,
    )
    return joined_df, metrics


def integrate_products(
    orders_df: DataFrame,
    products_df: DataFrame,
    use_broadcast: bool = True,
) -> Tuple[DataFrame, Dict[str, object]]:
    """LEFT JOIN orders with products on product_id, preserving all orders."""
    prod_right = (
        products_df.select(
            "product_id",
            "product_name",
            "category",
            "brand",
            "list_price",
            "active_flag",
        )
        .withColumn("_prod_matched", F.lit(True))
    )
    right_for_join = F.broadcast(prod_right) if use_broadcast else prod_right

    joined_df = (
        orders_df.join(right_for_join, on="product_id", how="left")
        .withColumn("product_matched", F.coalesce(F.col("_prod_matched"), F.lit(False)))
        .drop("_prod_matched")
    )

    rationale = (
        "LEFT JOIN preserves every valid order-line (including orphan product_id values "
        "captured in unmatched_products via LEFT ANTI JOIN). Broadcast avoids shuffling "
        "the tiny products dimension (~500 rows) and prevents dropping historical orders."
    )
    metrics = validate_join_counts(
        join_name="orders_products",
        left_df=orders_df,
        right_df=prod_right.drop("_prod_matched"),
        joined_df=joined_df,
        join_key="product_id",
        left_business_keys=BUSINESS_KEYS["orders"],
        right_business_keys=BUSINESS_KEYS["products"],
        join_type="LEFT JOIN" + (" (broadcast)" if use_broadcast else ""),
        join_rationale=rationale,
        is_broadcast=use_broadcast,
    )
    return joined_df, metrics


def summarize_payment_statuses(
    payments_df: DataFrame,
    distinct_order_ids: DataFrame,
) -> DataFrame:
    """Compute transaction-level payment status summary with order-match breakdown."""
    matched_flag_df = distinct_order_ids.withColumn("_order_exists", F.lit(True))
    enriched = (
        payments_df.join(matched_flag_df, on="order_id", how="left")
        .withColumn("_matched", F.coalesce(F.col("_order_exists"), F.lit(False)))
    )
    return (
        enriched.groupBy("payment_status")
        .agg(
            F.count("*").alias("payment_count"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.round(F.sum("payment_amount"), 2).alias("total_amount"),
            F.sum(F.when(F.col("_matched"), 1).otherwise(0)).alias("matched_order_payments"),
            F.sum(F.when(~F.col("_matched"), 1).otherwise(0)).alias("unmatched_order_payments"),
        )
        .orderBy(F.desc("payment_count"))
    )


def integrate_payments(
    orders_df: DataFrame,
    payments_df: DataFrame,
) -> Tuple[DataFrame, DataFrame, DataFrame, Dict[str, object]]:
    """Aggregate payments to 1 row per order_id, then LEFT JOIN onto orders.

    Why pre-aggregate?
      payments_clean is at payment_id grain and contains split/multiple payments
      sharing an order_id. Directly joining orders to unaggregated payments
      creates 1:N row multiplication and inflates order-line revenue.

    Also returns:
      - multiple_payment_orders_df: all original payment rows for order_ids with >1 payment
      - payment_status_summary_df: status-level reconciliation summary
      - metrics: join validation & payment exception counts
    """
    distinct_order_ids = orders_df.select("order_id").distinct()

    # Preserve ALL original payment rows for orders with multiple payment records
    payment_order_stats = payments_df.groupBy("order_id").agg(
        F.count("*").alias("order_payment_count"),
        F.round(F.sum("payment_amount"), 2).alias("order_payment_total"),
    )
    multi_payment_orders_df = (
        payments_df.join(
            payment_order_stats.filter(F.col("order_payment_count") > 1),
            on="order_id",
            how="inner",
        )
        .join(
            distinct_order_ids.withColumn("_in_orders", F.lit(True)),
            on="order_id",
            how="left",
        )
        .withColumn("in_orders_clean", F.coalesce(F.col("_in_orders"), F.lit(False)))
        .drop("_in_orders")
        .orderBy("order_id", "payment_date", "payment_id")
    )

    payment_status_summary_df = summarize_payment_statuses(payments_df, distinct_order_ids)

    # Aggregate payments strictly to 1 row per order_id before LEFT JOIN
    payments_agg_df = (
        payments_df.groupBy("order_id")
        .agg(
            F.count("*").cast("int").alias("payment_count"),
            F.round(F.sum("payment_amount"), 2).alias("payment_amount"),
            F.round(
                F.sum(
                    F.when(F.col("payment_status") == "SUCCESS", F.col("payment_amount")).otherwise(F.lit(0.0))
                ),
                2,
            ).alias("payment_success_amount"),
            F.max("payment_date").alias("payment_date"),
            F.sort_array(F.collect_set("payment_status")).alias("_statuses"),
            F.sort_array(F.collect_set("payment_method")).alias("_methods"),
        )
        .withColumn(
            "payment_status",
            F.when(F.size("_statuses") == 1, F.element_at("_statuses", 1)).otherwise(F.lit("MIXED")),
        )
        .withColumn(
            "payment_method",
            F.when(F.size("_methods") == 1, F.element_at("_methods", 1)).otherwise(F.lit("MULTIPLE")),
        )
        .withColumn("payment_statuses_all", F.concat_ws(" | ", "_statuses"))
        .withColumn("payment_methods_all", F.concat_ws(" | ", "_methods"))
        .withColumn("has_multiple_payments", F.col("payment_count") > 1)
        .withColumn("_pay_matched", F.lit(True))
        .drop("_statuses", "_methods")
    )

    joined_df = (
        orders_df.join(payments_agg_df, on="order_id", how="left")
        .withColumn("payment_matched", F.coalesce(F.col("_pay_matched"), F.lit(False)))
        .withColumn("payment_count", F.coalesce(F.col("payment_count"), F.lit(0)).cast("int"))
        .withColumn(
            "has_multiple_payments",
            F.coalesce(F.col("has_multiple_payments"), F.lit(False)),
        )
        .drop("_pay_matched")
    )

    rationale = (
        "Pre-aggregated payments_clean to exactly 1 row per order_id before LEFT JOIN "
        "so split/multiple payments NEVER multiply order-line rows or inflate order-line "
        "revenue. Original multi-payment rows are preserved in multiple_payment_orders/, "
        "and orphan payments are preserved in unmatched_payments/ via LEFT ANTI JOIN."
    )
    metrics = validate_join_counts(
        join_name="orders_payments",
        left_df=orders_df,
        right_df=payments_agg_df.drop("_pay_matched"),
        joined_df=joined_df,
        join_key="order_id",
        left_business_keys=BUSINESS_KEYS["orders"],
        right_business_keys=["order_id"],
        join_type="LEFT JOIN (pre-aggregated 1:1 per order_id)",
        join_rationale=rationale,
        right_original_df=payments_df,
        right_original_business_keys=BUSINESS_KEYS["payments"],
        is_broadcast=False,
    )

    multi_order_count = multi_payment_orders_df.select("order_id").distinct().count()
    multi_row_count = multi_payment_orders_df.count()
    orders_without_pay_distinct = distinct_order_ids.join(
        payments_df.select("order_id").distinct(), on="order_id", how="left_anti"
    ).count()

    metrics["multiple_payment_distinct_orders"] = multi_order_count
    metrics["multiple_payment_rows"] = multi_row_count
    metrics["orders_without_payment_distinct_orders"] = orders_without_pay_distinct
    metrics["payment_status_summary"] = [
        r.asDict() for r in payment_status_summary_df.collect()
    ]

    logger.info(
        "Payment exceptions | multi_payment_orders=%s (%s rows) | orders_without_payment_distinct=%s | unmatched_payment_rows=%s",
        f"{multi_order_count:,}",
        f"{multi_row_count:,}",
        f"{orders_without_pay_distinct:,}",
        f"{metrics['right_unmatched_original_rows']:,}",
    )

    return joined_df, multi_payment_orders_df, payment_status_summary_df, metrics


def integrate_deliveries(
    orders_df: DataFrame,
    deliveries_df: DataFrame,
) -> Tuple[DataFrame, DataFrame, Dict[str, object]]:
    """Resolve deliveries deterministically to 1 row per order_id, then LEFT JOIN.

    If an order_id has multiple delivery records (e.g. re-dispatch / retry), the
    latest record by (dispatch_date DESC, delivery_date DESC NULLS LAST,
    delivery_id DESC) is attached to the order-line, has_multiple_deliveries is
    flagged True, and ALL original rows are preserved in multiple_delivery_orders/.
    """
    distinct_order_ids = orders_df.select("order_id").distinct()

    delivery_order_stats = deliveries_df.groupBy("order_id").agg(
        F.count("*").alias("order_delivery_count"),
    )
    multi_delivery_orders_df = (
        deliveries_df.join(
            delivery_order_stats.filter(F.col("order_delivery_count") > 1),
            on="order_id",
            how="inner",
        )
        .join(
            distinct_order_ids.withColumn("_in_orders", F.lit(True)),
            on="order_id",
            how="left",
        )
        .withColumn("in_orders_clean", F.coalesce(F.col("_in_orders"), F.lit(False)))
        .drop("_in_orders")
        .orderBy("order_id", "dispatch_date", "delivery_id")
    )

    # Deterministic latest delivery record per order_id
    latest_window = Window.partitionBy("order_id").orderBy(
        F.col("dispatch_date").desc_nulls_last(),
        F.col("delivery_date").desc_nulls_last(),
        F.col("delivery_id").desc_nulls_last(),
    )
    deliveries_agg_df = (
        deliveries_df.withColumn("_rn", F.row_number().over(latest_window))
        .withColumn("delivery_count", F.count("*").over(Window.partitionBy("order_id")).cast("int"))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            "delivery_status",
            "dispatch_date",
            "delivery_date",
            "courier_partner",
            "delivery_count",
        )
        .withColumn("has_multiple_deliveries", F.col("delivery_count") > 1)
        .withColumn("_del_matched", F.lit(True))
    )

    joined_df = (
        orders_df.join(deliveries_agg_df, on="order_id", how="left")
        .withColumn("delivery_matched", F.coalesce(F.col("_del_matched"), F.lit(False)))
        .withColumn("delivery_count", F.coalesce(F.col("delivery_count"), F.lit(0)).cast("int"))
        .withColumn(
            "has_multiple_deliveries",
            F.coalesce(F.col("has_multiple_deliveries"), F.lit(False)),
        )
        .drop("_del_matched")
    )

    rationale = (
        "Pre-resolved deliveries_clean to exactly 1 deterministic latest row per order_id "
        "before LEFT JOIN to prevent row multiplication if re-dispatch/multiple delivery "
        "attempts occur. Unmatched deliveries go to unmatched_deliveries/ and any "
        "multi-delivery orders are preserved verbatim in multiple_delivery_orders/."
    )
    metrics = validate_join_counts(
        join_name="orders_deliveries",
        left_df=orders_df,
        right_df=deliveries_agg_df.drop("_del_matched"),
        joined_df=joined_df,
        join_key="order_id",
        left_business_keys=BUSINESS_KEYS["orders"],
        right_business_keys=["order_id"],
        join_type="LEFT JOIN (deduped latest 1:1 per order_id)",
        join_rationale=rationale,
        right_original_df=deliveries_df,
        right_original_business_keys=BUSINESS_KEYS["deliveries"],
        is_broadcast=False,
    )

    multi_order_count = multi_delivery_orders_df.select("order_id").distinct().count()
    multi_row_count = multi_delivery_orders_df.count()
    orders_without_del_distinct = distinct_order_ids.join(
        deliveries_df.select("order_id").distinct(), on="order_id", how="left_anti"
    ).count()

    metrics["multiple_delivery_distinct_orders"] = multi_order_count
    metrics["multiple_delivery_rows"] = multi_row_count
    metrics["orders_without_delivery_distinct_orders"] = orders_without_del_distinct

    logger.info(
        "Delivery exceptions | multi_delivery_orders=%s (%s rows) | orders_without_delivery_distinct=%s | unmatched_delivery_rows=%s",
        f"{multi_order_count:,}",
        f"{multi_row_count:,}",
        f"{orders_without_del_distinct:,}",
        f"{metrics['right_unmatched_original_rows']:,}",
    )

    return joined_df, multi_delivery_orders_df, metrics


# ---------------------------------------------------------------------------
# Report Generation
# ---------------------------------------------------------------------------

def generate_join_summary(join_validations: List[Dict[str, object]]) -> List[Dict[str, object]]:
    """Build CSV-ready summary rows for reports/member2_join_summary.csv."""
    rows: List[Dict[str, object]] = []
    for m in join_validations:
        rows.append({
            "join_name": m["join_name"],
            "join_key": m["join_key"],
            "join_type": m["join_type"],
            "broadcast_used": m["broadcast_used"],
            "input_left_rows": m["input_left_rows"],
            "input_right_original_rows": m["input_right_original_rows"],
            "input_right_join_rows": m["input_right_join_rows"],
            "output_rows": m["output_rows"],
            "row_delta": m["row_delta"],
            "left_distinct_keys": m["left_distinct_keys"],
            "right_distinct_keys": m["right_distinct_keys"],
            "inner_join_matched_rows": m["inner_join_matched_rows"],
            "left_unmatched_rows": m["left_unmatched_rows"],
            "right_unmatched_original_rows": m["right_unmatched_original_rows"],
            "left_duplicate_key_rows": m["left_duplicate_key_rows"],
            "right_original_duplicate_pk_rows": m["right_original_duplicate_pk_rows"],
            "right_join_duplicate_key_rows": m["right_join_duplicate_key_rows"],
            "output_duplicate_key_rows": m["output_duplicate_key_rows"],
            "unexpected_row_multiplication": m["unexpected_row_multiplication"],
            "validation_status": m["validation_status"],
            "join_rationale": m["join_rationale"],
        })
    return rows


def generate_unmatched_report(
    unmatched_dfs: Dict[str, DataFrame],
    multi_payment_orders_df: DataFrame,
    multi_delivery_orders_df: DataFrame,
    payment_status_summary_df: DataFrame,
) -> List[Dict[str, object]]:
    """Build CSV-ready exception summary for reports/member2_unmatched_records.csv."""
    specs = [
        ("unmatched_customers", "orders_clean", "customer_id", "outputs/integration/unmatched_customers", "Order-lines whose customer_id is absent from customers_clean"),
        ("unmatched_products", "orders_clean", "product_id", "outputs/integration/unmatched_products", "Order-lines whose product_id is absent from products_clean"),
        ("orders_without_payments", "orders_clean", "order_id", "outputs/integration/integrated_orders (payment_matched=false)", "Order-lines with no matching payment record in payments_clean"),
        ("unmatched_payments", "payments_clean", "order_id", "outputs/integration/unmatched_payments", "Payment records whose order_id is absent from orders_clean"),
        ("orders_without_deliveries", "orders_clean", "order_id", "outputs/integration/integrated_orders (delivery_matched=false)", "Order-lines with no matching delivery record in deliveries_clean"),
        ("unmatched_deliveries", "deliveries_clean", "order_id", "outputs/integration/unmatched_deliveries", "Delivery records whose order_id is absent from orders_clean"),
    ]

    rows: List[Dict[str, object]] = []
    for category, source, key_col, destination, note in specs:
        df = unmatched_dfs[category]
        rows.append({
            "exception_category": category,
            "source_dataset": source,
            "join_key": key_col,
            "record_count": df.count(),
            "distinct_key_count": df.select(key_col).distinct().count(),
            "distinct_order_id_count": df.select("order_id").distinct().count(),
            "preserved_in": destination,
            "notes": note,
        })

    rows.append({
        "exception_category": "multiple_payment_orders",
        "source_dataset": "payments_clean",
        "join_key": "order_id",
        "record_count": multi_payment_orders_df.count(),
        "distinct_key_count": multi_payment_orders_df.select("order_id").distinct().count(),
        "distinct_order_id_count": multi_payment_orders_df.select("order_id").distinct().count(),
        "preserved_in": "outputs/integration/multiple_payment_orders",
        "notes": "All original payment rows belonging to order_ids with >1 payment record",
    })
    rows.append({
        "exception_category": "multiple_delivery_orders",
        "source_dataset": "deliveries_clean",
        "join_key": "order_id",
        "record_count": multi_delivery_orders_df.count(),
        "distinct_key_count": multi_delivery_orders_df.select("order_id").distinct().count(),
        "distinct_order_id_count": multi_delivery_orders_df.select("order_id").distinct().count(),
        "preserved_in": "outputs/integration/multiple_delivery_orders",
        "notes": "All original delivery rows belonging to order_ids with >1 delivery record",
    })

    for r in payment_status_summary_df.collect():
        rows.append({
            "exception_category": f"payment_status_{r['payment_status']}",
            "source_dataset": "payments_clean",
            "join_key": "payment_status",
            "record_count": int(r["payment_count"]),
            "distinct_key_count": 1,
            "distinct_order_id_count": int(r["distinct_orders"]),
            "preserved_in": "payments_clean (aggregated into integrated_orders)",
            "notes": (
                f"total_amount={float(r['total_amount']):.2f}; "
                f"matched_order_payments={int(r['matched_order_payments'])}; "
                f"unmatched_order_payments={int(r['unmatched_order_payments'])}"
            ),
        })

    return rows


def generate_reconciliation_report(
    orders_df: DataFrame,
    payments_df: DataFrame,
    deliveries_df: DataFrame,
    integrated_df: DataFrame,
    unmatched_dfs: Dict[str, DataFrame],
) -> List[Dict[str, object]]:
    """Reconcile row counts, key counts, revenue totals, and naive vs safe joins."""
    # Source order-line metrics
    ord_agg = orders_df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("gross_rev"),
        F.round(F.sum("discount"), 2).alias("discount"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price") - F.col("discount")), 2).alias("net_rev"),
    ).collect()[0]

    # Integrated order-line metrics
    int_agg = integrated_df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("gross_rev"),
        F.round(F.sum("discount"), 2).alias("discount"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price") - F.col("discount")), 2).alias("net_rev"),
        F.sum(F.when(F.col("customer_matched"), 1).otherwise(0)).alias("cust_matched"),
        F.sum(F.when(F.col("product_matched"), 1).otherwise(0)).alias("prod_matched"),
        F.sum(F.when(F.col("payment_matched"), 1).otherwise(0)).alias("pay_matched"),
        F.sum(F.when(F.col("delivery_matched"), 1).otherwise(0)).alias("del_matched"),
    ).collect()[0]

    ord_distinct_pk = orders_df.select(*BUSINESS_KEYS["orders"]).distinct().count()
    int_distinct_pk = integrated_df.select(*BUSINESS_KEYS["orders"]).distinct().count()

    # Naive direct join proof (demonstrates why pre-aggregation is mandatory)
    naive_pay_df = orders_df.join(payments_df.select("order_id", "payment_amount"), on="order_id", how="left")
    naive_agg = naive_pay_df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price") - F.col("discount")), 2).alias("net_rev"),
    ).collect()[0]

    # Payments reconciliation (matched + unmatched == total)
    distinct_order_ids = orders_df.select("order_id").distinct()
    pay_total = payments_df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum("payment_amount"), 2).alias("amt"),
    ).collect()[0]
    pay_matched = payments_df.join(distinct_order_ids, on="order_id", how="inner").agg(
        F.count("*").alias("rows"),
        F.round(F.sum("payment_amount"), 2).alias("amt"),
    ).collect()[0]
    pay_unmatched = unmatched_dfs["unmatched_payments"].agg(
        F.count("*").alias("rows"),
        F.round(F.sum("payment_amount"), 2).alias("amt"),
    ).collect()[0]

    # Deliveries reconciliation (matched + unmatched == total)
    del_total_rows = deliveries_df.count()
    del_matched_rows = deliveries_df.join(distinct_order_ids, on="order_id", how="inner").count()
    del_unmatched_rows = unmatched_dfs["unmatched_deliveries"].count()

    def _row(
        check_name: str,
        metric_type: str,
        expected: float,
        actual: float,
        tolerance: float = 0.0,
        notes: str = "",
    ) -> Dict[str, object]:
        diff = round(float(actual) - float(expected), 2)
        status = "PASS" if abs(diff) <= tolerance else "FAIL"
        return {
            "check_name": check_name,
            "metric_type": metric_type,
            "expected_value": round(float(expected), 2),
            "actual_value": round(float(actual), 2),
            "difference": diff,
            "status": status,
            "notes": notes,
        }

    cust_unmatched_n = unmatched_dfs["unmatched_customers"].count()
    prod_unmatched_n = unmatched_dfs["unmatched_products"].count()
    ord_no_pay_n = unmatched_dfs["orders_without_payments"].count()
    ord_no_del_n = unmatched_dfs["orders_without_deliveries"].count()

    pay_total_amt = float(pay_total["amt"] or 0.0)
    pay_matched_amt = float(pay_matched["amt"] or 0.0)
    pay_unmatched_amt = float(pay_unmatched["amt"] or 0.0)

    ord_gross = float(ord_agg["gross_rev"] or 0.0)
    ord_disc = float(ord_agg["discount"] or 0.0)
    ord_net = float(ord_agg["net_rev"] or 0.0)
    int_gross = float(int_agg["gross_rev"] or 0.0)
    int_disc = float(int_agg["discount"] or 0.0)
    int_net = float(int_agg["net_rev"] or 0.0)

    naive_rows = int(naive_agg["rows"])
    naive_net = float(naive_agg["net_rev"] or 0.0)

    checks = [
        _row("orders_row_count_preserved", "count", ord_agg["rows"], int_agg["rows"], 0.0, "integrated_orders row count must equal orders_clean"),
        _row("orders_distinct_pk_preserved", "count", ord_distinct_pk, int_distinct_pk, 0.0, "Distinct (order_id, product_id) count must match orders_clean"),
        _row("gross_revenue_non_multiplied", "amount", ord_gross, int_gross, 0.01, "SUM(quantity * unit_price) before vs after all joins"),
        _row("total_discount_non_multiplied", "amount", ord_disc, int_disc, 0.01, "SUM(discount) before vs after all joins"),
        _row("net_revenue_non_multiplied", "amount", ord_net, int_net, 0.01, "SUM(quantity * unit_price - discount) before vs after all joins"),
        _row(
            "customer_match_reconciliation",
            "count",
            ord_agg["rows"],
            int(int_agg["cust_matched"]) + cust_unmatched_n,
            0.0,
            f"matched={int(int_agg['cust_matched'])}, unmatched={cust_unmatched_n}",
        ),
        _row(
            "product_match_reconciliation",
            "count",
            ord_agg["rows"],
            int(int_agg["prod_matched"]) + prod_unmatched_n,
            0.0,
            f"matched={int(int_agg['prod_matched'])}, unmatched={prod_unmatched_n}",
        ),
        _row(
            "payment_order_line_reconciliation",
            "count",
            ord_agg["rows"],
            int(int_agg["pay_matched"]) + ord_no_pay_n,
            0.0,
            f"matched={int(int_agg['pay_matched'])}, without_payment={ord_no_pay_n}",
        ),
        _row(
            "delivery_order_line_reconciliation",
            "count",
            ord_agg["rows"],
            int(int_agg["del_matched"]) + ord_no_del_n,
            0.0,
            f"matched={int(int_agg['del_matched'])}, without_delivery={ord_no_del_n}",
        ),
        _row(
            "payments_clean_row_reconciliation",
            "count",
            pay_total["rows"],
            int(pay_matched["rows"]) + int(pay_unmatched["rows"]),
            0.0,
            f"matched={int(pay_matched['rows'])}, unmatched={int(pay_unmatched['rows'])}",
        ),
        _row(
            "payments_clean_amount_reconciliation",
            "amount",
            pay_total_amt,
            pay_matched_amt + pay_unmatched_amt,
            0.01,
            f"matched={pay_matched_amt:.2f}, unmatched={pay_unmatched_amt:.2f}",
        ),
        _row(
            "deliveries_clean_row_reconciliation",
            "count",
            del_total_rows,
            del_matched_rows + del_unmatched_rows,
            0.0,
            f"matched={del_matched_rows}, unmatched={del_unmatched_rows}",
        ),
        # Informational comparison proving why naive 1:N join would corrupt revenue
        {
            "check_name": "naive_payment_join_avoided_rows_info",
            "metric_type": "info",
            "expected_value": float(int_agg["rows"]),
            "actual_value": float(naive_rows),
            "difference": float(naive_rows - int(int_agg["rows"])),
            "status": "INFO",
            "notes": f"Naive direct orders LEFT JOIN payments would add {naive_rows - int(int_agg['rows']):,} duplicate order-line rows",
        },
        {
            "check_name": "naive_payment_join_avoided_revenue_info",
            "metric_type": "info",
            "expected_value": round(int_net, 2),
            "actual_value": round(naive_net, 2),
            "difference": round(naive_net - int_net, 2),
            "status": "INFO",
            "notes": f"Prevented revenue overstatement of {naive_net - int_net:,.2f} via order_id pre-aggregation",
        },
    ]

    for row in checks:
        logger.info(
            "Reconciliation | %-40s | expected=%14.2f | actual=%14.2f | diff=%12.2f | %s",
            row["check_name"],
            row["expected_value"],
            row["actual_value"],
            row["difference"],
            row["status"],
        )

    return checks


# ---------------------------------------------------------------------------
# Output Writers & Read-Back Verification
# ---------------------------------------------------------------------------

def _write_csv_report(path: Path, rows: List[Dict[str, object]]) -> Path:
    """Write a list of dictionaries to a UTF-8 CSV report file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        raise ValueError(f"Cannot write empty report: {path}")
    fieldnames = list(rows[0].keys())
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    logger.info("Saved CSV report: %s (%d rows)", path, len(rows))
    return path


def save_integrated_outputs(
    parquet_outputs: Dict[str, DataFrame],
    join_summary_rows: List[Dict[str, object]],
    unmatched_report_rows: List[Dict[str, object]],
    reconciliation_rows: List[Dict[str, object]],
    output_dir: Path | str = DEFAULT_OUTPUT_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
) -> Dict[str, Path]:
    """Persist all integration Parquet datasets (overwrite) and CSV reports."""
    out_base = Path(output_dir)
    rep_base = Path(reports_dir)
    out_base.mkdir(parents=True, exist_ok=True)
    rep_base.mkdir(parents=True, exist_ok=True)

    saved_paths: Dict[str, Path] = {}
    for folder_name in OUTPUT_PARQUET_FOLDERS:
        target = out_base / folder_name
        df = parquet_outputs[folder_name]
        # Single file only for small exception tables; preserve parallelism for integrated_orders
        writer_df = df if folder_name == "integrated_orders" else df.coalesce(1)
        writer_df.write.mode("overwrite").parquet(str(target))
        saved_paths[folder_name] = target
        logger.info("Saved Parquet output: %s -> %s", folder_name, target)

    saved_paths["member2_join_summary"] = _write_csv_report(
        rep_base / "member2_join_summary.csv",
        join_summary_rows,
    )
    saved_paths["member2_unmatched_records"] = _write_csv_report(
        rep_base / "member2_unmatched_records.csv",
        unmatched_report_rows,
    )
    saved_paths["member2_reconciliation_report"] = _write_csv_report(
        rep_base / "member2_reconciliation_report.csv",
        reconciliation_rows,
    )
    return saved_paths


def verify_saved_parquet(
    spark: SparkSession,
    output_dir: Path | str,
    expected_counts: Dict[str, int],
) -> bool:
    """Read back every saved Parquet output and confirm exact row counts."""
    base = Path(output_dir)
    all_ok = True
    print("\n" + "=" * 76)
    print("PARQUET READ-BACK VERIFICATION (outputs/integration/)")
    print("=" * 76)
    for folder_name in OUTPUT_PARQUET_FOLDERS:
        target = base / folder_name
        df = spark.read.parquet(str(target))
        got = df.count()
        exp = expected_counts[folder_name]
        ok = (got == exp)
        if folder_name == "integrated_orders":
            missing_req = [c for c in INTEGRATED_REQUIRED_COLUMNS if c not in df.columns]
            ok = ok and (len(missing_req) == 0)
        all_ok = all_ok and ok
        status = "PASS" if ok else "FAIL"
        print(f"  {folder_name:<26} | rows: {got:>7,} (expected {exp:>7,}) | {status}")
    return all_ok


# ---------------------------------------------------------------------------
# Pipeline Orchestration
# ---------------------------------------------------------------------------

def run_pipeline(
    spark: SparkSession,
    clean_dir: Path | str = DEFAULT_CLEAN_DIR,
    output_dir: Path | str = DEFAULT_OUTPUT_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
    use_broadcast: bool = True,
    show_samples: bool = True,
    verify_outputs: bool = True,
) -> Dict[str, object]:
    """Execute end-to-end Mission 3 multi-source integration and validation."""
    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Starting QuickCart Member 2 Pipeline | run_ts=%s UTC", run_ts)
    logger.info("Clean input dir : %s", Path(clean_dir))
    logger.info("Output dir      : %s", Path(output_dir))
    logger.info("Reports dir     : %s", Path(reports_dir))

    datasets = load_clean_datasets(spark, clean_dir=clean_dir, cache=True)
    input_summaries = inspect_input_datasets(datasets, show_samples=show_samples)

    orders_df = datasets["orders"]
    customers_df = datasets["customers"]
    products_df = datasets["products"]
    payments_df = datasets["payments"]
    deliveries_df = datasets["deliveries"]

    # Step 1: Identify unmatched records via LEFT ANTI JOIN
    logger.info("=== Identifying Unmatched Records (LEFT ANTI JOIN) ===")
    unmatched_dfs = identify_unmatched_records(
        orders_df, customers_df, products_df, payments_df, deliveries_df
    )

    # Step 2: Sequentially integrate dimensions & pre-aggregated child tables
    logger.info("=== Mission 3: Executing Multi-Source Joins ===")
    ord_cust_df, cust_metrics = integrate_customers(orders_df, customers_df, use_broadcast=use_broadcast)
    ord_cust_prod_df, prod_metrics = integrate_products(ord_cust_df, products_df, use_broadcast=use_broadcast)
    ord_pay_df, multi_payment_orders_df, payment_status_summary_df, pay_metrics = integrate_payments(
        ord_cust_prod_df, payments_df
    )
    ord_full_df, multi_delivery_orders_df, del_metrics = integrate_deliveries(
        ord_pay_df, deliveries_df
    )

    # Add order_line_count (helps Member 3 avoid summing order-level payment_amount across lines)
    order_line_counts_df = orders_df.groupBy("order_id").agg(
        F.count("*").cast("int").alias("order_line_count")
    )
    integrated_df = (
        ord_full_df.join(order_line_counts_df, on="order_id", how="left")
        .withColumn("integration_timestamp", F.to_timestamp(F.lit(run_ts), "yyyy-MM-dd HH:mm:ss"))
        .select(*(INTEGRATED_REQUIRED_COLUMNS + INTEGRATED_METADATA_COLUMNS))
        .cache()
    )

    # Materialize integrated_df and confirm no missing required columns
    integrated_count = integrated_df.count()
    logger.info(
        "Integrated dataset materialized | rows=%s | cols=%d | grain=(order_id, product_id)",
        f"{integrated_count:,}",
        len(integrated_df.columns),
    )

    join_validations = [cust_metrics, prod_metrics, pay_metrics, del_metrics]
    join_summary_rows = generate_join_summary(join_validations)
    unmatched_report_rows = generate_unmatched_report(
        unmatched_dfs,
        multi_payment_orders_df,
        multi_delivery_orders_df,
        payment_status_summary_df,
    )
    reconciliation_rows = generate_reconciliation_report(
        orders_df,
        payments_df,
        deliveries_df,
        integrated_df,
        unmatched_dfs,
    )

    parquet_outputs: Dict[str, DataFrame] = {
        "integrated_orders": integrated_df,
        "unmatched_customers": unmatched_dfs["unmatched_customers"],
        "unmatched_products": unmatched_dfs["unmatched_products"],
        "unmatched_payments": unmatched_dfs["unmatched_payments"],
        "unmatched_deliveries": unmatched_dfs["unmatched_deliveries"],
        "multiple_payment_orders": multi_payment_orders_df,
        "multiple_delivery_orders": multi_delivery_orders_df,
    }
    expected_counts = {name: df.count() for name, df in parquet_outputs.items()}

    saved_paths = save_integrated_outputs(
        parquet_outputs,
        join_summary_rows,
        unmatched_report_rows,
        reconciliation_rows,
        output_dir=output_dir,
        reports_dir=reports_dir,
    )

    if show_samples:
        print("\n" + "=" * 92)
        print("JOIN VALIDATION SUMMARY")
        print("=" * 92)
        print(f"{'Join':<20} {'Left':>9} {'RightIn':>9} {'Out':>9} {'Delta':>7} {'Inner':>9} {'UnmL':>7} {'UnmR':>7} {'Status':>7}")
        print("-" * 92)
        for j in join_summary_rows:
            print(
                f"{j['join_name']:<20} {j['input_left_rows']:>9,} {j['input_right_original_rows']:>9,} "
                f"{j['output_rows']:>9,} {j['row_delta']:>+7,} {j['inner_join_matched_rows']:>9,} "
                f"{j['left_unmatched_rows']:>7,} {j['right_unmatched_original_rows']:>7,} {j['validation_status']:>7}"
            )

        print("\n" + "=" * 76)
        print("PAYMENT STATUS SUMMARY (payments_clean)")
        print("=" * 76)
        payment_status_summary_df.show(truncate=False)

        print("\n" + "=" * 76)
        print("INTEGRATED ORDERS SCHEMA & SAMPLE (grain: order_id, product_id)")
        print("=" * 76)
        integrated_df.printSchema()
        integrated_df.select(
            "order_id", "customer_id", "product_id", "quantity", "unit_price", "discount",
            "customer_segment", "category", "payment_status", "payment_method",
            "payment_amount", "delivery_status", "has_multiple_payments",
        ).show(5, truncate=False)

    parquet_ok = True
    if verify_outputs:
        parquet_ok = verify_saved_parquet(spark, output_dir, expected_counts)

    # Free cached DataFrames
    integrated_df.unpersist()
    for df in datasets.values():
        df.unpersist()

    join_failures = [j["join_name"] for j in join_summary_rows if j["validation_status"] != "PASS"]
    recon_failures = [r["check_name"] for r in reconciliation_rows if r["status"] == "FAIL"]

    if join_failures or recon_failures or not parquet_ok:
        raise RuntimeError(
            f"Member 2 validation failed | join_failures={join_failures} | "
            f"recon_failures={recon_failures} | parquet_verified={parquet_ok}"
        )

    logger.info(
        "Member 2 Pipeline completed successfully | joins=PASS | reconciliation=PASS | parquet_verified=%s",
        parquet_ok,
    )
    return {
        "input_summaries": input_summaries,
        "join_summary_rows": join_summary_rows,
        "unmatched_report_rows": unmatched_report_rows,
        "reconciliation_rows": reconciliation_rows,
        "expected_counts": expected_counts,
        "saved_paths": saved_paths,
        "parquet_verified": parquet_ok,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="QuickCart Day 05 Hackathon — Member 2 Multi-Source Data Integration Pipeline"
    )
    parser.add_argument("--clean-dir", type=Path, default=DEFAULT_CLEAN_DIR, help="Directory containing Member 1 *_clean Parquet folders.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Directory for integrated Parquet outputs.")
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR, help="Directory for CSV reports and execution log.")
    parser.add_argument("--master", type=str, default="local[4]", help="Spark master URL (default: local[4]).")
    parser.add_argument("--driver-memory", type=str, default="1536m", help="Spark driver memory (default: 1536m).")
    parser.add_argument("--shuffle-partitions", type=int, default=8, help="Spark SQL shuffle partitions (default: 8).")
    parser.add_argument("--no-broadcast", action="store_true", help="Disable broadcast hints for dimension joins.")
    parser.add_argument("--no-samples", action="store_true", help="Skip printing schemas and sample rows.")
    parser.add_argument("--log-file", type=Path, default=None, help="Optional execution log path.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    log_path = args.log_file if args.log_file is not None else (args.reports_dir / "member2_execution.log")
    configure_logging(log_file=log_path)

    spark = create_spark_session(
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        run_pipeline(
            spark=spark,
            clean_dir=args.clean_dir,
            output_dir=args.output_dir,
            reports_dir=args.reports_dir,
            use_broadcast=not args.no_broadcast,
            show_samples=not args.no_samples,
            verify_outputs=True,
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
