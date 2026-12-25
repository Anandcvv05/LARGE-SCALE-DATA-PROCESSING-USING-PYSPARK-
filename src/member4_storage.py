from pathlib import Path
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = (
    PROJECT_ROOT
    / "outputs"
    / "analytics"
    / "order_line_sales"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "outputs"
    / "member4"
    / "partitioned_sales"
)


def run_storage(spark):

    print("\n========== MISSION 6: STORAGE ==========")

    # Read Member 3 analytics output
    df = spark.read.parquet(str(INPUT_PATH))

    # Add year and month partition columns
    df = (
        df.withColumn("year", F.year("order_date"))
          .withColumn("month", F.month("order_date"))
    )

    # Store data in partitioned Parquet format
    (
        df.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(str(OUTPUT_PATH))
    )

    print("Partitioned Parquet saved successfully")

    # Read back the stored data
    result = spark.read.parquet(str(OUTPUT_PATH))

    original_count = df.count()
    stored_count = result.count()

    print("Original records:", original_count)
    print("Stored records:", stored_count)

    # Verify row counts
    if original_count != stored_count:
        raise ValueError("Row count mismatch!")

    print("Readback validation: PASSED")

    return result