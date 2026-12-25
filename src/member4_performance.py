import os
import csv
import time
from contextlib import redirect_stdout
from pyspark.sql import functions as F

def run_performance(spark):

    print("\n========== MISSION 7: PERFORMANCE ==========")

    input_path = "outputs/member4/partitioned_sales"
    report_dir = "reports"

    os.makedirs(report_dir, exist_ok=True)

    df = spark.read.parquet(input_path)

    # Automatically select the latest available month
    selected = (
        df.select("year", "month")
        .orderBy(F.desc("year"), F.desc("month"))
        .first()
    )

    year = selected["year"]
    month = selected["month"]

    filtered_df = df.filter(
        (F.col("year") == year) &
        (F.col("month") == month)
    )

    # Full scan
    start = time.perf_counter()
    total_records = df.count()
    full_time = time.perf_counter() - start

    # Partition-pruned scan
    start = time.perf_counter()
    filtered_records = filtered_df.count()
    filtered_time = time.perf_counter() - start

    full_partitions = df.rdd.getNumPartitions()
    filtered_partitions = filtered_df.rdd.getNumPartitions()

    print(f"\nSelected period: {year}-{month:02d}")
    print(f"Full scan records: {total_records}")
    print(f"Filtered records: {filtered_records}")
    print(f"Full scan time: {full_time:.4f} seconds")
    print(f"Filtered scan time: {filtered_time:.4f} seconds")
    print(f"Full scan partitions: {full_partitions}")
    print(f"Filtered partitions: {filtered_partitions}")

    print("\n========== FILTERED EXECUTION PLAN ==========")
    filtered_df.explain(mode="formatted")

    # Save performance report
    report_path = os.path.join(
        report_dir,
        "member4_performance.csv"
    )

    with open(report_path, "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "scan_type",
            "year",
            "month",
            "records",
            "execution_time_seconds",
            "spark_partitions"
        ])

        writer.writerow([
            "full_scan",
            "ALL",
            "ALL",
            total_records,
            round(full_time, 4),
            full_partitions
        ])

        writer.writerow([
            "partition_pruned_scan",
            year,
            month,
            filtered_records,
            round(filtered_time, 4),
            filtered_partitions
        ])

    # Save execution plans
    plan_path = os.path.join(
        report_dir,
        "member4_execution_plan.txt"
    )

    with open(plan_path, "w", encoding="utf-8") as file:
        with redirect_stdout(file):

            print("FULL SCAN EXECUTION PLAN")
            df.explain(mode="formatted")

            print("\nFILTERED EXECUTION PLAN")
            filtered_df.explain(mode="formatted")

    print(f"\nPerformance report saved: {report_path}")
    print(f"Execution plan saved: {plan_path}")

    return filtered_df