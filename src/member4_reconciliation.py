from pathlib import Path
from pyspark.sql import functions as F


def run_reconciliation(spark):

    print("\n========== MISSION 8: RECONCILIATION ==========")

    # Read Member 1 reconciliation report
    report_path = "reports/member1_reconciliation_report.csv"

    quality = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(report_path)
        .filter(F.col("dataset") == "orders")
        .first()
    )

    if quality is None:
        raise ValueError("Orders reconciliation record not found")

    source_count = int(quality["source_records"])
    accepted_count = int(quality["accepted_records"])
    rejected_count = int(quality["rejected_records"])

    # Read accepted, rejected, joined and final data
    accepted = spark.read.parquet("data/clean/orders_clean")
    rejected = spark.read.parquet("data/rejected/orders_rejected")

    joined = spark.read.parquet(
        "outputs/integration/integrated_orders"
    )

    output = spark.read.parquet(
        "outputs/member4/partitioned_sales"
    )

    accepted_actual = accepted.count()
    rejected_actual = rejected.count()
    joined_count = joined.count()
    output_count = output.count()

    # Check for duplicate order-line keys after joining
    duplicate_keys = (
        joined.groupBy("order_id", "product_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    # Check unmatched customer and product keys
    missing_customers = joined.filter(
        ~F.col("customer_matched")
    ).count()

    missing_products = joined.filter(
        ~F.col("product_matched")
    ).count()

    # Reconciliation checks
    checks = [
        ("Source records", source_count),
        ("Accepted records", accepted_actual),
        ("Rejected records", rejected_actual),
        ("Joined records", joined_count),
        ("Final output records", output_count),
        ("Duplicate joined keys", duplicate_keys),
        ("Unmatched customers", missing_customers),
        ("Unmatched products", missing_products)
    ]

    print("\nRecord Counts:")
    for name, count in checks:
        print(f"{name}: {count}")

    passed = (
        source_count == accepted_count + rejected_count
        and accepted_count == accepted_actual
        and rejected_count == rejected_actual
        and accepted_actual == joined_count
        and joined_count == output_count
        and duplicate_keys == 0
    )

    # Save reconciliation report
    rows = [(name, int(count)) for name, count in checks]

    summary = spark.createDataFrame(
        rows, ["metric", "record_count"]
    )

    report_dir = Path("reports")
    report_dir.mkdir(parents=True, exist_ok=True)

    report_file = report_dir / "member4_reconciliation.csv"

    with report_file.open("w", encoding="utf-8") as file:
        file.write("metric,record_count\n")

        for name, count in rows:
            file.write(f"{name},{count}\n")

        file.write(
            f"overall_status,{'PASS' if passed else 'FAIL'}\n"
        )

    print(f"\nReconciliation Status: {'PASS' if passed else 'FAIL'}")
    print(f"Report saved: {report_file}")

    if not passed:
        raise ValueError("Data reconciliation failed")

    return checks