"""QuickCart Day 05 PySpark Hackathon — Member 3 Implementation.

Role: Member 3 – Data Transformation & Analytics Engineer (Tanya)
Assigned Missions:
  - Mission 4: Business Transformations & Revenue Analytics
  - Mission 5: PySpark Window Functions

Consumes Member 2's validated integrated order-line Parquet dataset:
  - outputs/integration/integrated_orders  (grain: order_id, product_id; 39 columns)

Produces:
  - Business KPIs: gross_amount, discount_amount, net_sales
  - Daily & monthly revenue summaries
  - Category-wise & channel-wise revenue breakdowns
  - Customer lifetime spend & repeat customer identification
  - Order-level delivery duration metrics & courier summary
  - Window analytics:
      * Top 10 products within each category
      * Top 10 customers within each city
      * Each customer's latest order
      * Running (cumulative) daily revenue
  - Reconciliation report verifying zero revenue drift across aggregations
  - Curated Parquet outputs in outputs/analytics/ and CSV summaries in reports/

Scope boundary: Member 1's ingestion/DQ files and Member 2's integration files
are intentionally untouched.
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
DEFAULT_INTEGRATED_DIR = PROJECT_ROOT / "outputs" / "integration" / "integrated_orders"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "outputs" / "analytics"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"

REQUIRED_INPUT_COLUMNS: List[str] = [
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount",
    "channel",
    "city",
    "customer_name",
    "email",
    "customer_segment",
    "registration_date",
    "product_name",
    "category",
    "brand",
    "payment_status",
    "delivery_status",
    "dispatch_date",
    "delivery_date",
    "courier_partner",
    "customer_matched",
    "product_matched",
    "delivery_matched",
]

OUTPUT_PARQUET_FOLDERS: Tuple[str, ...] = (
    "order_line_sales",
    "daily_revenue",
    "monthly_revenue",
    "category_revenue",
    "channel_revenue",
    "customer_lifetime_spend",
    "repeat_customers",
    "delivery_duration",
    "delivery_duration_summary",
    "top_10_products_by_category",
    "top_10_customers_by_city",
    "customer_latest_order",
    "running_daily_revenue",
)

logger = logging.getLogger("quickcart.member3")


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
    app_name: str = "QuickCart-Member3-Analytics",
    master: str = "local[4]",
    driver_memory: str = "1536m",
    shuffle_partitions: int = 8,
    ui_enabled: bool = False,
) -> SparkSession:
    """Create and configure a SparkSession for analytics and window functions."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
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
        .getOrCreate()
    )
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
# Loading Integrated Dataset
# ---------------------------------------------------------------------------

def load_integrated_orders(
    spark: SparkSession,
    integrated_dir: Path | str = DEFAULT_INTEGRATED_DIR,
    cache: bool = True,
) -> DataFrame:
    """Load Member 2's integrated_orders Parquet dataset with contract checks."""
    path = Path(integrated_dir)
    if not path.exists() or not path.is_dir():
        raise FileNotFoundError(
            f"Missing Member 2 integrated Parquet dataset: {path}. "
            "Run src/member2_integration.py first or pass --input-dir."
        )

    df = spark.read.parquet(str(path))
    missing_cols = [c for c in REQUIRED_INPUT_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"integrated_orders is missing required column(s): {missing_cols}"
        )

    if cache:
        df = df.cache()
    row_count = df.count()
    logger.info(
        "Loaded integrated_orders from %s | rows=%s | cols=%d",
        path,
        f"{row_count:,}",
        len(df.columns),
    )
    return df


# ---------------------------------------------------------------------------
# Mission 4: Business Transformations & Revenue Analytics
# ---------------------------------------------------------------------------

def add_sales_metrics(df: DataFrame) -> DataFrame:
    """Calculate line-level gross_amount, discount_amount, and net_sales.

    All three metrics are strictly additive at (order_id, product_id) grain.
    NOTE: Do NOT sum order-level payment_amount across order-lines.
    """
    return (
        df.withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("discount_amount", F.round(F.col("discount"), 2))
        .withColumn("net_sales", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
        .withColumn("order_month", F.date_format(F.col("order_date"), "yyyy-MM"))
        .withColumn(
            "delivery_duration_days",
            F.when(
                F.col("delivery_date").isNotNull()
                & F.col("dispatch_date").isNotNull()
                & (F.col("delivery_status") == "DELIVERED"),
                F.datediff(F.col("delivery_date"), F.col("dispatch_date")),
            ).otherwise(F.lit(None).cast("int")),
        )
    )


def compute_daily_revenue(sales_df: DataFrame) -> DataFrame:
    """Generate daily revenue summary ordered by order_date."""
    return (
        sales_df.groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("order_line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn(
            "avg_order_value",
            F.round(F.col("net_sales") / F.col("order_count"), 2),
        )
        .withColumn(
            "avg_discount_rate_pct",
            F.when(
                F.col("gross_amount") > 0,
                F.round((F.col("discount_amount") / F.col("gross_amount")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .orderBy("order_date")
    )


def compute_monthly_revenue(sales_df: DataFrame) -> DataFrame:
    """Generate monthly revenue summary with revenue share and MoM growth."""
    total_window = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    mom_window = Window.orderBy("order_month")

    return (
        sales_df.groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("order_line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn(
            "avg_order_value",
            F.round(F.col("net_sales") / F.col("order_count"), 2),
        )
        .withColumn(
            "revenue_share_pct",
            F.round((F.col("net_sales") / F.sum("net_sales").over(total_window)) * 100.0, 2),
        )
        .withColumn("prev_month_net_sales", F.lag("net_sales", 1).over(mom_window))
        .withColumn(
            "mom_growth_pct",
            F.when(
                F.col("prev_month_net_sales").isNotNull() & (F.col("prev_month_net_sales") > 0),
                F.round(
                    ((F.col("net_sales") - F.col("prev_month_net_sales")) / F.col("prev_month_net_sales")) * 100.0,
                    2,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .orderBy("order_month")
    )


def compute_category_revenue(sales_df: DataFrame) -> DataFrame:
    """Calculate category-wise revenue, explicitly bucketing unmatched products as 'Unknown'."""
    total_window = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    return (
        sales_df.withColumn(
            "category_clean",
            F.when(F.col("product_matched") & F.col("category").isNotNull(), F.col("category")).otherwise(F.lit("Unknown")),
        )
        .groupBy("category_clean")
        .agg(
            F.max(F.col("product_matched")).alias("is_matched_category"),
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("order_line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumnRenamed("category_clean", "category")
        .withColumn(
            "avg_order_value",
            F.round(F.col("net_sales") / F.col("order_count"), 2),
        )
        .withColumn(
            "revenue_share_pct",
            F.round((F.col("net_sales") / F.sum("net_sales").over(total_window)) * 100.0, 2),
        )
        .orderBy(F.desc("net_sales"))
    )


def compute_channel_revenue(sales_df: DataFrame) -> DataFrame:
    """Calculate channel-wise revenue and share of total net sales."""
    total_window = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    return (
        sales_df.groupBy("channel")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("order_line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn(
            "avg_order_value",
            F.round(F.col("net_sales") / F.col("order_count"), 2),
        )
        .withColumn(
            "revenue_share_pct",
            F.round((F.col("net_sales") / F.sum("net_sales").over(total_window)) * 100.0, 2),
        )
        .orderBy(F.desc("net_sales"))
    )


def compute_customer_lifetime_spend(sales_df: DataFrame) -> Tuple[DataFrame, DataFrame, List[Dict[str, object]]]:
    """Calculate customer lifetime spend and identify repeat customers (total_orders > 1)."""
    customer_ltv_df = (
        sales_df.groupBy("customer_id")
        .agg(
            F.first("customer_name", ignorenulls=True).alias("customer_name"),
            F.first("email", ignorenulls=True).alias("email"),
            F.first("customer_segment", ignorenulls=True).alias("customer_segment"),
            F.first("registration_date", ignorenulls=True).alias("registration_date"),
            F.max("customer_matched").alias("customer_matched"),
            F.countDistinct("order_id").alias("total_orders"),
            F.count("*").alias("total_order_lines"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("lifetime_net_sales"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
        .withColumn(
            "avg_order_value",
            F.round(F.col("lifetime_net_sales") / F.col("total_orders"), 2),
        )
        .withColumn(
            "customer_tenure_days",
            F.datediff(F.col("last_order_date"), F.col("first_order_date")),
        )
        .withColumn("is_repeat_customer", F.col("total_orders") > 1)
        .withColumn(
            "customer_order_tier",
            F.when(F.col("total_orders") > 1, F.lit("Repeat")).otherwise(F.lit("One-Time")),
        )
        .orderBy(F.desc("lifetime_net_sales"), F.desc("total_orders"), F.asc("customer_id"))
    )

    repeat_customers_df = customer_ltv_df.filter(F.col("is_repeat_customer"))

    tier_stats = (
        customer_ltv_df.groupBy("customer_order_tier")
        .agg(
            F.count("*").alias("customer_count"),
            F.sum("total_orders").alias("total_orders"),
            F.round(F.sum("lifetime_net_sales"), 2).alias("total_net_sales"),
            F.round(F.avg("lifetime_net_sales"), 2).alias("avg_lifetime_spend"),
        )
        .orderBy(F.desc("total_net_sales"))
        .collect()
    )
    total_customers = sum(int(r["customer_count"]) for r in tier_stats)
    total_rev = sum(float(r["total_net_sales"] or 0.0) for r in tier_stats)

    repeat_summary_rows: List[Dict[str, object]] = []
    for r in tier_stats:
        cnt = int(r["customer_count"])
        rev = float(r["total_net_sales"] or 0.0)
        repeat_summary_rows.append({
            "customer_order_tier": r["customer_order_tier"],
            "customer_count": cnt,
            "customer_share_pct": round((cnt / total_customers) * 100.0, 2) if total_customers else 0.0,
            "total_orders": int(r["total_orders"]),
            "total_net_sales": round(rev, 2),
            "revenue_share_pct": round((rev / total_rev) * 100.0, 2) if total_rev else 0.0,
            "avg_lifetime_spend": round(float(r["avg_lifetime_spend"] or 0.0), 2),
        })

    return customer_ltv_df, repeat_customers_df, repeat_summary_rows


def compute_delivery_duration(sales_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Calculate delivery duration strictly at order_id grain plus courier summary.

    Deduplicating to order_id prevents multi-line orders from skewing average
    delivery times.
    """
    order_delivery_df = (
        sales_df.groupBy("order_id")
        .agg(
            F.first("order_date", ignorenulls=True).alias("order_date"),
            F.first("city", ignorenulls=True).alias("city"),
            F.first("channel", ignorenulls=True).alias("channel"),
            F.first("courier_partner", ignorenulls=True).alias("courier_partner"),
            F.first("delivery_status", ignorenulls=True).alias("delivery_status"),
            F.first("dispatch_date", ignorenulls=True).alias("dispatch_date"),
            F.first("delivery_date", ignorenulls=True).alias("delivery_date"),
            F.max("delivery_matched").alias("delivery_matched"),
        )
        .withColumn(
            "delivery_duration_days",
            F.when(
                F.col("delivery_date").isNotNull()
                & F.col("dispatch_date").isNotNull()
                & (F.col("delivery_status") == "DELIVERED"),
                F.datediff(F.col("delivery_date"), F.col("dispatch_date")),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn(
            "order_to_delivery_days",
            F.when(
                F.col("delivery_date").isNotNull()
                & (F.col("delivery_status") == "DELIVERED"),
                F.datediff(F.col("delivery_date"), F.col("order_date")),
            ).otherwise(F.lit(None).cast("int")),
        )
        .orderBy("order_id")
    )

    delivery_summary_df = (
        order_delivery_df.withColumn(
            "courier_partner_clean",
            F.coalesce(F.col("courier_partner"), F.lit("Unassigned")),
        )
        .withColumn(
            "delivery_status_clean",
            F.coalesce(F.col("delivery_status"), F.lit("NO_DELIVERY_RECORD")),
        )
        .groupBy("courier_partner_clean", "delivery_status_clean")
        .agg(
            F.count("*").alias("order_count"),
            F.count("delivery_duration_days").alias("delivered_with_duration_count"),
            F.round(F.avg("delivery_duration_days"), 2).alias("avg_delivery_days"),
            F.min("delivery_duration_days").alias("min_delivery_days"),
            F.max("delivery_duration_days").alias("max_delivery_days"),
            F.round(F.avg("order_to_delivery_days"), 2).alias("avg_order_to_delivery_days"),
        )
        .withColumnRenamed("courier_partner_clean", "courier_partner")
        .withColumnRenamed("delivery_status_clean", "delivery_status")
        .orderBy(F.desc("order_count"), F.asc("courier_partner"))
    )

    return order_delivery_df, delivery_summary_df


# ---------------------------------------------------------------------------
# Mission 5: PySpark Window Functions
# ---------------------------------------------------------------------------

def compute_top_10_products_by_category(sales_df: DataFrame) -> DataFrame:
    """Find top 10 products within each category by net_sales using Window functions."""
    product_perf_df = (
        sales_df.filter(F.col("product_matched") & F.col("category").isNotNull())
        .groupBy("category", "product_id", "product_name", "brand")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
    )

    rank_window = Window.partitionBy("category").orderBy(
        F.desc("net_sales"),
        F.desc("total_units"),
        F.asc("product_id"),
    )

    return (
        product_perf_df.withColumn("rank_in_category", F.row_number().over(rank_window))
        .withColumn("dense_rank_in_category", F.dense_rank().over(rank_window))
        .filter(F.col("rank_in_category") <= 10)
        .orderBy("category", "rank_in_category")
    )


def compute_top_10_customers_by_city(sales_df: DataFrame) -> DataFrame:
    """Find top 10 customers within each city by net_sales using Window functions."""
    city_cust_df = (
        sales_df.filter(F.col("customer_matched") & F.col("city").isNotNull())
        .groupBy("city", "customer_id", "customer_name", "customer_segment")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
    )

    rank_window = Window.partitionBy("city").orderBy(
        F.desc("net_sales"),
        F.desc("total_orders"),
        F.asc("customer_id"),
    )

    return (
        city_cust_df.withColumn("rank_in_city", F.row_number().over(rank_window))
        .withColumn("dense_rank_in_city", F.dense_rank().over(rank_window))
        .filter(F.col("rank_in_city") <= 10)
        .orderBy("city", "rank_in_city")
    )


def compute_customer_latest_order(sales_df: DataFrame) -> DataFrame:
    """Identify each customer's latest order using row_number() over customer_id."""
    orders_agg_df = (
        sales_df.groupBy("order_id", "customer_id")
        .agg(
            F.first("customer_name", ignorenulls=True).alias("customer_name"),
            F.first("customer_segment", ignorenulls=True).alias("customer_segment"),
            F.first("city", ignorenulls=True).alias("city"),
            F.first("order_date", ignorenulls=True).alias("order_date"),
            F.first("channel", ignorenulls=True).alias("channel"),
            F.count("*").alias("order_line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("order_gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("order_discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("order_net_sales"),
            F.first("payment_status", ignorenulls=True).alias("payment_status"),
            F.first("delivery_status", ignorenulls=True).alias("delivery_status"),
        )
    )

    latest_window = Window.partitionBy("customer_id").orderBy(
        F.col("order_date").desc(),
        F.col("order_id").desc(),
    )

    return (
        orders_agg_df.withColumn("recency_rank", F.row_number().over(latest_window))
        .filter(F.col("recency_rank") == 1)
        .drop("recency_rank")
        .orderBy(F.desc("order_date"), F.asc("customer_id"))
    )


def compute_running_daily_revenue(daily_revenue_df: DataFrame) -> DataFrame:
    """Calculate cumulative (running) daily revenue and day-over-day change."""
    running_window = (
        Window.orderBy("order_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    lag_window = Window.orderBy("order_date")

    return (
        daily_revenue_df.withColumn(
            "running_gross_amount",
            F.round(F.sum("gross_amount").over(running_window), 2),
        )
        .withColumn(
            "running_discount_amount",
            F.round(F.sum("discount_amount").over(running_window), 2),
        )
        .withColumn(
            "running_net_sales",
            F.round(F.sum("net_sales").over(running_window), 2),
        )
        .withColumn(
            "running_order_count",
            F.sum("order_count").over(running_window),
        )
        .withColumn("prev_day_net_sales", F.lag("net_sales", 1).over(lag_window))
        .withColumn(
            "dod_change_pct",
            F.when(
                F.col("prev_day_net_sales").isNotNull() & (F.col("prev_day_net_sales") > 0),
                F.round(
                    ((F.col("net_sales") - F.col("prev_day_net_sales")) / F.col("prev_day_net_sales")) * 100.0,
                    2,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .orderBy("order_date")
    )


# ---------------------------------------------------------------------------
# Reconciliation & Report Helpers
# ---------------------------------------------------------------------------

def generate_reconciliation_report(
    integrated_df: DataFrame,
    sales_df: DataFrame,
    daily_df: DataFrame,
    monthly_df: DataFrame,
    category_df: DataFrame,
    channel_df: DataFrame,
    customer_ltv_df: DataFrame,
    delivery_df: DataFrame,
    latest_order_df: DataFrame,
    running_daily_df: DataFrame,
) -> List[Dict[str, object]]:
    """Verify exact consistency across every Mission 4 and Mission 5 output."""
    int_agg = integrated_df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id").alias("orders"),
        F.countDistinct("customer_id").alias("customers"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("gross"),
        F.round(F.sum("discount"), 2).alias("disc"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price") - F.col("discount")), 2).alias("net"),
    ).collect()[0]

    sales_agg = sales_df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum("gross_amount"), 2).alias("gross"),
        F.round(F.sum("discount_amount"), 2).alias("disc"),
        F.round(F.sum("net_sales"), 2).alias("net"),
    ).collect()[0]

    daily_net = float(daily_df.agg(F.round(F.sum("net_sales"), 2)).collect()[0][0] or 0.0)
    monthly_net = float(monthly_df.agg(F.round(F.sum("net_sales"), 2)).collect()[0][0] or 0.0)
    category_net = float(category_df.agg(F.round(F.sum("net_sales"), 2)).collect()[0][0] or 0.0)
    channel_net = float(channel_df.agg(F.round(F.sum("net_sales"), 2)).collect()[0][0] or 0.0)
    ltv_net = float(customer_ltv_df.agg(F.round(F.sum("lifetime_net_sales"), 2)).collect()[0][0] or 0.0)

    final_running = float(
        running_daily_df.agg(F.round(F.max("running_net_sales"), 2)).collect()[0][0] or 0.0
    )

    latest_order_rows = latest_order_df.count()
    delivery_rows = delivery_df.count()

    base_net = float(sales_agg["net"] or 0.0)

    def _row(
        check_name: str,
        metric_type: str,
        expected: float,
        actual: float,
        tolerance: float = 0.05,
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

    checks = [
        _row("row_count_preserved", "count", int_agg["rows"], sales_agg["rows"], 0.0, "order_line_sales rows == integrated_orders rows"),
        _row("gross_amount_reconciled", "amount", float(int_agg["gross"]), float(sales_agg["gross"]), 0.05, "SUM(gross_amount) vs SUM(quantity * unit_price)"),
        _row("discount_amount_reconciled", "amount", float(int_agg["disc"]), float(sales_agg["disc"]), 0.05, "SUM(discount_amount) vs SUM(discount)"),
        _row("net_sales_reconciled", "amount", float(int_agg["net"]), base_net, 0.05, "SUM(net_sales) vs raw formula"),
        _row("daily_revenue_reconciled", "amount", base_net, daily_net, 0.05, "SUM(daily_revenue.net_sales) == total net_sales"),
        _row("monthly_revenue_reconciled", "amount", base_net, monthly_net, 0.05, "SUM(monthly_revenue.net_sales) == total net_sales"),
        _row("category_revenue_reconciled", "amount", base_net, category_net, 0.05, "SUM(category_revenue.net_sales) incl. Unknown == total net_sales"),
        _row("channel_revenue_reconciled", "amount", base_net, channel_net, 0.05, "SUM(channel_revenue.net_sales) == total net_sales"),
        _row("customer_ltv_reconciled", "amount", base_net, ltv_net, 0.05, "SUM(customer_lifetime_spend.lifetime_net_sales) == total net_sales"),
        _row("running_daily_revenue_final", "amount", base_net, final_running, 0.05, "Final running_net_sales == total net_sales"),
        _row("customer_latest_order_count", "count", int_agg["customers"], latest_order_rows, 0.0, "1 latest order row per distinct customer_id"),
        _row("delivery_duration_order_grain", "count", int_agg["orders"], delivery_rows, 0.0, "1 delivery duration row per distinct order_id"),
    ]

    for row in checks:
        logger.info(
            "Reconciliation | %-32s | expected=%14.2f | actual=%14.2f | diff=%10.2f | %s",
            row["check_name"],
            row["expected_value"],
            row["actual_value"],
            row["difference"],
            row["status"],
        )

    return checks


def _write_csv_from_rows(path: Path, rows: List[Dict[str, object]]) -> Path:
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


def _write_df_to_csv(df: DataFrame, path: Path) -> Path:
    rows = [r.asDict() for r in df.collect()]
    return _write_csv_from_rows(path, rows)


def save_outputs(
    parquet_outputs: Dict[str, DataFrame],
    repeat_summary_rows: List[Dict[str, object]],
    reconciliation_rows: List[Dict[str, object]],
    output_dir: Path | str = DEFAULT_OUTPUT_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
) -> Dict[str, Path]:
    """Persist analytics Parquet datasets (overwrite) and CSV summary reports."""
    out_base = Path(output_dir)
    rep_base = Path(reports_dir)
    out_base.mkdir(parents=True, exist_ok=True)
    rep_base.mkdir(parents=True, exist_ok=True)

    saved_paths: Dict[str, Path] = {}
    large_tables = {"order_line_sales", "customer_lifetime_spend", "repeat_customers", "delivery_duration", "customer_latest_order"}
    for folder_name in OUTPUT_PARQUET_FOLDERS:
        target = out_base / folder_name
        df = parquet_outputs[folder_name]
        writer_df = df if folder_name in large_tables else df.coalesce(1)
        writer_df.write.mode("overwrite").parquet(str(target))
        saved_paths[folder_name] = target
        logger.info("Saved Parquet output: %s -> %s", folder_name, target)

    # Compact CSV reports for easy inspection & handover
    saved_paths["member3_daily_revenue"] = _write_df_to_csv(parquet_outputs["daily_revenue"], rep_base / "member3_daily_revenue.csv")
    saved_paths["member3_monthly_revenue"] = _write_df_to_csv(parquet_outputs["monthly_revenue"], rep_base / "member3_monthly_revenue.csv")
    saved_paths["member3_category_revenue"] = _write_df_to_csv(parquet_outputs["category_revenue"], rep_base / "member3_category_revenue.csv")
    saved_paths["member3_channel_revenue"] = _write_df_to_csv(parquet_outputs["channel_revenue"], rep_base / "member3_channel_revenue.csv")
    saved_paths["member3_repeat_customer_summary"] = _write_csv_from_rows(rep_base / "member3_repeat_customer_summary.csv", repeat_summary_rows)
    saved_paths["member3_delivery_duration_summary"] = _write_df_to_csv(parquet_outputs["delivery_duration_summary"], rep_base / "member3_delivery_duration_summary.csv")
    saved_paths["member3_top_10_products_by_category"] = _write_df_to_csv(parquet_outputs["top_10_products_by_category"], rep_base / "member3_top_10_products_by_category.csv")
    saved_paths["member3_top_10_customers_by_city"] = _write_df_to_csv(parquet_outputs["top_10_customers_by_city"], rep_base / "member3_top_10_customers_by_city.csv")
    saved_paths["member3_running_daily_revenue"] = _write_df_to_csv(parquet_outputs["running_daily_revenue"], rep_base / "member3_running_daily_revenue.csv")
    saved_paths["member3_reconciliation_report"] = _write_csv_from_rows(rep_base / "member3_reconciliation_report.csv", reconciliation_rows)
    return saved_paths


def verify_saved_parquet(
    spark: SparkSession,
    output_dir: Path | str,
    expected_counts: Dict[str, int],
) -> bool:
    """Read back every saved Parquet output and confirm exact row counts."""
    base = Path(output_dir)
    all_ok = True
    print("\n" + "=" * 78)
    print("PARQUET READ-BACK VERIFICATION (outputs/analytics/)")
    print("=" * 78)
    for folder_name in OUTPUT_PARQUET_FOLDERS:
        target = base / folder_name
        got = spark.read.parquet(str(target)).count()
        exp = expected_counts[folder_name]
        ok = (got == exp)
        all_ok = all_ok and ok
        print(f"  {folder_name:<30} | rows: {got:>7,} (expected {exp:>7,}) | {'PASS' if ok else 'FAIL'}")
    return all_ok


# ---------------------------------------------------------------------------
# Pipeline Orchestration
# ---------------------------------------------------------------------------

def run_pipeline(
    spark: SparkSession,
    integrated_dir: Path | str = DEFAULT_INTEGRATED_DIR,
    output_dir: Path | str = DEFAULT_OUTPUT_DIR,
    reports_dir: Path | str = DEFAULT_REPORTS_DIR,
    show_samples: bool = True,
    verify_outputs: bool = True,
) -> Dict[str, object]:
    """Execute end-to-end Mission 4 & Mission 5 analytics pipeline."""
    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Starting QuickCart Member 3 Pipeline | run_ts=%s UTC", run_ts)
    logger.info("Integrated input dir : %s", Path(integrated_dir))
    logger.info("Analytics output dir : %s", Path(output_dir))
    logger.info("Reports dir          : %s", Path(reports_dir))

    integrated_df = load_integrated_orders(spark, integrated_dir=integrated_dir, cache=True)

    # Mission 4: Core KPIs & Business Aggregations
    logger.info("=== Mission 4: Business Transformations & Revenue Analytics ===")
    sales_df = add_sales_metrics(integrated_df).cache()
    sales_df.count()

    daily_revenue_df = compute_daily_revenue(sales_df).cache()
    monthly_revenue_df = compute_monthly_revenue(sales_df)
    category_revenue_df = compute_category_revenue(sales_df)
    channel_revenue_df = compute_channel_revenue(sales_df)
    customer_ltv_df, repeat_customers_df, repeat_summary_rows = compute_customer_lifetime_spend(sales_df)
    customer_ltv_df = customer_ltv_df.cache()
    delivery_duration_df, delivery_summary_df = compute_delivery_duration(sales_df)

    # Mission 5: PySpark Window Functions
    logger.info("=== Mission 5: PySpark Window Functions ===")
    top_10_products_df = compute_top_10_products_by_category(sales_df)
    top_10_customers_df = compute_top_10_customers_by_city(sales_df)
    customer_latest_order_df = compute_customer_latest_order(sales_df)
    running_daily_revenue_df = compute_running_daily_revenue(daily_revenue_df)

    reconciliation_rows = generate_reconciliation_report(
        integrated_df=integrated_df,
        sales_df=sales_df,
        daily_df=daily_revenue_df,
        monthly_df=monthly_revenue_df,
        category_df=category_revenue_df,
        channel_df=channel_revenue_df,
        customer_ltv_df=customer_ltv_df,
        delivery_df=delivery_duration_df,
        latest_order_df=customer_latest_order_df,
        running_daily_df=running_daily_revenue_df,
    )

    parquet_outputs: Dict[str, DataFrame] = {
        "order_line_sales": sales_df,
        "daily_revenue": daily_revenue_df,
        "monthly_revenue": monthly_revenue_df,
        "category_revenue": category_revenue_df,
        "channel_revenue": channel_revenue_df,
        "customer_lifetime_spend": customer_ltv_df,
        "repeat_customers": repeat_customers_df,
        "delivery_duration": delivery_duration_df,
        "delivery_duration_summary": delivery_summary_df,
        "top_10_products_by_category": top_10_products_df,
        "top_10_customers_by_city": top_10_customers_df,
        "customer_latest_order": customer_latest_order_df,
        "running_daily_revenue": running_daily_revenue_df,
    }
    expected_counts = {name: df.count() for name, df in parquet_outputs.items()}

    saved_paths = save_outputs(
        parquet_outputs=parquet_outputs,
        repeat_summary_rows=repeat_summary_rows,
        reconciliation_rows=reconciliation_rows,
        output_dir=output_dir,
        reports_dir=reports_dir,
    )

    if show_samples:
        print("\n=== MONTHLY REVENUE ===")
        monthly_revenue_df.show(20, truncate=False)
        print("\n=== CATEGORY-WISE REVENUE ===")
        category_revenue_df.show(20, truncate=False)
        print("\n=== CHANNEL-WISE REVENUE ===")
        channel_revenue_df.show(10, truncate=False)
        print("\n=== REPEAT CUSTOMER SUMMARY ===")
        for row in repeat_summary_rows:
            print(row)
        print("\n=== DELIVERY DURATION SUMMARY ===")
        delivery_summary_df.show(20, truncate=False)
        print("\n=== TOP 10 PRODUCTS PER CATEGORY (sample) ===")
        top_10_products_df.show(20, truncate=False)
        print("\n=== TOP 10 CUSTOMERS PER CITY (sample) ===")
        top_10_customers_df.show(20, truncate=False)
        print("\n=== CUSTOMER LATEST ORDER (sample) ===")
        customer_latest_order_df.show(10, truncate=False)
        print("\n=== RUNNING DAILY REVENUE (sample) ===")
        running_daily_revenue_df.show(10, truncate=False)

    parquet_ok = True
    if verify_outputs:
        parquet_ok = verify_saved_parquet(spark, output_dir, expected_counts)

    # Free cached DataFrames
    customer_ltv_df.unpersist()
    daily_revenue_df.unpersist()
    sales_df.unpersist()
    integrated_df.unpersist()

    recon_failures = [r["check_name"] for r in reconciliation_rows if r["status"] == "FAIL"]
    if recon_failures or not parquet_ok:
        raise RuntimeError(
            f"Member 3 validation failed | recon_failures={recon_failures} | parquet_verified={parquet_ok}"
        )

    logger.info(
        "Member 3 Pipeline completed successfully | reconciliation=PASS | parquet_verified=%s",
        parquet_ok,
    )
    return {
        "expected_counts": expected_counts,
        "repeat_summary_rows": repeat_summary_rows,
        "reconciliation_rows": reconciliation_rows,
        "saved_paths": saved_paths,
        "parquet_verified": parquet_ok,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="QuickCart Day 05 Hackathon — Member 3 Analytics & Window Functions Pipeline"
    )
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INTEGRATED_DIR, help="Path to Member 2 integrated_orders Parquet directory.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Directory for analytics Parquet outputs.")
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR, help="Directory for CSV reports and execution log.")
    parser.add_argument("--master", type=str, default="local[4]", help="Spark master URL (default: local[4]).")
    parser.add_argument("--driver-memory", type=str, default="1536m", help="Spark driver memory (default: 1536m).")
    parser.add_argument("--shuffle-partitions", type=int, default=8, help="Spark SQL shuffle partitions (default: 8).")
    parser.add_argument("--no-samples", action="store_true", help="Skip printing sample tables.")
    parser.add_argument("--log-file", type=Path, default=None, help="Optional execution log path.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    log_path = args.log_file if args.log_file is not None else (args.reports_dir / "member3_execution.log")
    configure_logging(log_file=log_path)

    spark = create_spark_session(
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        run_pipeline(
            spark=spark,
            integrated_dir=args.input_dir,
            output_dir=args.output_dir,
            reports_dir=args.reports_dir,
            show_samples=not args.no_samples,
            verify_outputs=True,
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
