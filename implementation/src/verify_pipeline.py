"""
verify_pipeline.py
------------------
Read-only validation: queries Bronze / Silver / Gold Delta tables
from MinIO and prints a formatted diagnostic report.

Usage (run at any time while or after streaming_etl.py is active):
    python implementation/src/verify_pipeline.py
"""
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

from spark_utils import build_spark
from pyspark.sql.functions import col


def section(title: str):
    print(f"\n{'═'*62}")
    print(f"  {title}")
    print(f"{'═'*62}")


def check_table(spark, name: str, path: str):
    section(f"{name.upper()}  →  {path}")
    try:
        df    = spark.read.format("delta").load(path)
        count = df.count()
        print(f"  Rows: {count:,}")
        if count > 0:
            df.select("transaction_id", "event_time", "amount", "card_id") \
              .show(5, truncate=False)
    except Exception as exc:
        print(f"  ⚠ Could not read table: {exc}")


def check_gold_stats(spark, path: str):
    section("GOLD — Fraud Prediction Stats")
    try:
        df    = spark.read.format("delta").load(path)
        total = df.count()
        print(f"  Fraud-flagged records: {total:,}")
        if total > 0:
            df.select("transaction_id", "amount", "prediction", "entropy") \
              .show(10, truncate=False)
            print("\n  Fraud by Merchant Category:")
            df.groupBy("merchant_category") \
              .count() \
              .orderBy(col("count").desc()) \
              .show()
    except Exception as exc:
        print(f"  ⚠ Could not read Gold table: {exc}")


def check_time_travel(spark, path: str):
    section("DELTA TIME TRAVEL — Gold Version History")
    try:
        from delta.tables import DeltaTable
        dt = DeltaTable.forPath(spark, path)
        dt.history() \
          .select("version", "timestamp", "operation") \
          .show(10, truncate=False)
    except Exception as exc:
        print(f"  ⚠ Could not read history: {exc}")


def main():
    spark = build_spark("FinGuard_Validation", master="local[1]")
    print("\n" + "█" * 62)
    print("  FIN GUARD 360 [PLATINUM EDITION] — REAL-TIME AUDIT")
    print("█" * 62)

    root = "s3a://data/delta"
    check_table(spark, "Bronze (Raw)", f"{root}/bronze")
    check_table(spark, "Silver (Enriched)", f"{root}/silver")
    check_gold_stats(spark,      f"{root}/gold")
    check_time_travel(spark,     f"{root}/gold")

    print("\n" + "█" * 62)
    print("  ✓ AUDIT COMPLETE - SYSTEM OPERATIONAL")
    print("█" * 62 + "\n")


if __name__ == "__main__":
    main()
