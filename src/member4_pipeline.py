from pyspark.sql import SparkSession

from src.member1_ingestion import run_pipeline as run_member1
from src.member2_integration import run_pipeline as run_member2
from src.member3_analytics import run_pipeline as run_member3

from src.member4_storage import run_storage
from src.member4_performance import run_performance
from src.member4_reconciliation import run_reconciliation


def main():

    spark = (
        SparkSession.builder
        .appName("QuickCart End-to-End Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("\n========== MEMBER 1: INGESTION ==========")
        run_member1(
            spark,
            show_samples=False,
            verify_outputs=True
        )

        print("\n========== MEMBER 2: INTEGRATION ==========")
        run_member2(
            spark,
            show_samples=False,
            verify_outputs=True
        )

        print("\n========== MEMBER 3: ANALYTICS ==========")
        run_member3(
            spark,
            show_samples=False,
            verify_outputs=True
        )

        print("\n========== MEMBER 4: STORAGE ==========")
        run_storage(spark)

        print("\n========== MEMBER 4: PERFORMANCE ==========")
        run_performance(spark)

        print("\n========== MEMBER 4: RECONCILIATION ==========")
        run_reconciliation(spark)

        print("\n========== PIPELINE COMPLETED SUCCESSFULLY ==========")

    except Exception as error:

        print(f"\nPIPELINE FAILED: {error}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()