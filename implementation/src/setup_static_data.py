"""
setup_static_data.py
--------------------
Seed the MinIO `data` bucket with a static merchant_risk Delta table.
Run this ONCE before starting the streaming ETL job.

Usage:
    python implementation/src/setup_static_data.py
"""
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

from spark_utils import build_spark
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


MERCHANT_RISK_PATH = "s3a://data/delta/merchant_risk"
NUM_MERCHANTS = 800


def main():
    spark = build_spark("FinGuard_StaticData_Setup", master="local[1]")
    print("✓ SparkSession ready.")

    # -----------------------------------------------------------------------
    # Build synthetic merchant_risk lookup table (800 merchants)
    # risk_score ∈ [0,9];  is_high_risk = 1 when score ≥ 8
    # -----------------------------------------------------------------------
    merchants = [
        {
            "merchant_id": f"merchant_{i}",
            "risk_score":  float(i % 10),
            "is_high_risk": 1 if (i % 10) >= 8 else 0,
        }
        for i in range(1, NUM_MERCHANTS + 1)
    ]

    schema = StructType([
        StructField("merchant_id",  StringType(),  True),
        StructField("risk_score",   DoubleType(),  True),
        StructField("is_high_risk", IntegerType(), True),
    ])

    df = spark.createDataFrame(merchants, schema)
    print(f"Writing {NUM_MERCHANTS} merchant rows → {MERCHANT_RISK_PATH}")
    df.write.format("delta").mode("overwrite").save(MERCHANT_RISK_PATH)
    print("✓ merchant_risk table ready. Run train_model.py next.")


if __name__ == "__main__":
    main()
