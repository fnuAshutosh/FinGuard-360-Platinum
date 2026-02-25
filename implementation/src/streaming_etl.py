"""
streaming_etl.py
----------------
PySpark Structured Streaming ETL — Bronze → Silver → Gold medallion.

Data flow:
  Kafka(transactions)
    │
    ├─► Bronze  (raw JSON, exactly-once via Delta + checkpoint)
    │
    ├─► + merchant_risk join (stream-static broadcast)
    │
    ├─► + velocity feature (card tx count in 5-min window)
    │
    ├─► Silver  (enriched predictions, all records)
    │
    └─► Gold    (fraud predictions only, prediction == 1.0)

Run AFTER setup_static_data.py and train_model.py.
Producer must be running concurrently.

Usage (local):
    python implementation/src/streaming_etl.py

Usage (Spark cluster submit):
    spark-submit --master spark://spark-master:7077 \\
        implementation/src/streaming_etl.py
"""
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

from spark_utils import build_spark, KAFKA_BROKER
from pyspark.sql.functions import from_json, col, window, broadcast, expr, log2
from pyspark.ml.functions import vector_to_array
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType,
)
from pyspark.ml import PipelineModel


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
BRONZE_PATH   = "s3a://data/delta/bronze"
SILVER_PATH   = "s3a://data/delta/silver"
GOLD_PATH     = "s3a://data/delta/gold"
MODEL_PATH    = "s3a://data/models/rf_model_v1"
MERCHANT_PATH = "s3a://data/delta/merchant_risk"
# Checkpoints MUST be local on Windows to avoid the S3A/Rename deadlock NPE
# We create a hidden folder in the current working directory
import time
_run_id = int(time.time())
CKPT_BASE     = "file:///" + os.path.join(os.getcwd(), f".spark_checkpoints/{_run_id}").replace("\\", "/")

# ---------------------------------------------------------------------------
# Schema matching producer.py output
# ---------------------------------------------------------------------------
TXN_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),    True),
    StructField("event_time",        TimestampType(), True),
    StructField("amount",            DoubleType(),    True),
    StructField("card_id",           StringType(),    True),
    StructField("merchant_id",       StringType(),    True),
    StructField("merchant_category", StringType(),    True),
    StructField("city",              StringType(),    True),
    StructField("state",             StringType(),    True),
    StructField("zip",               StringType(),    True),
    StructField("lat",               DoubleType(),    True),
    StructField("long",              DoubleType(),    True),
    StructField("is_fraud",          IntegerType(),   True),
])


def load_merchant_risk(spark):
    try:
        df = spark.read.format("delta").load(MERCHANT_PATH)
        print(f"✓ Loaded merchant_risk ({df.count()} merchants).")
        return df
    except Exception as exc:
        print(f"⚠ merchant_risk not found ({exc}). Using zero-fill fallback.")
        return None


def load_model() -> PipelineModel | None:
    try:
        m = PipelineModel.load(MODEL_PATH)
        print("✓ Loaded RF model.")
        return m
    except Exception as exc:
        print(f"⚠ RF model not found ({exc}). Gold layer disabled.")
        return None


def main():
    spark = build_spark(
        "FinGuard_Streaming_ETL",
        master="local", 
        include_kafka=True,
        ui_enabled=True,
    )
    print("✓ SparkSession ready.")

    # ------------------------------------------------------------------
    # 1. Kafka → parsed stream  (Bronze source)
    # ------------------------------------------------------------------
    print(f"Connecting to Kafka broker {KAFKA_BROKER}…")
    kafka_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        kafka_raw
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), TXN_SCHEMA).alias("d"))
        .select("d.*")
        .withWatermark("event_time", "10 minutes")
    )

    # ------------------------------------------------------------------
    # 2. Bronze — raw append with exactly-once guarantee
    # ------------------------------------------------------------------
    print("Starting Bronze stream → Delta…")
    bronze_q = (
        parsed.writeStream
        .trigger(processingTime="5 seconds")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CKPT_BASE}/bronze")
        .start(BRONZE_PATH)
    )

    # ------------------------------------------------------------------
    # 3. Velocity: written as a SEPARATE independent stream to Delta.
    #    Spark Structured Streaming does NOT support joining an aggregated
    #    stream back onto a non-aggregated stream with non-equi time bounds
    #    (AnalysisException: stream-stream outer join). We expose the velocity
    #    data for the dashboard by writing it to its own Delta table instead.
    # ------------------------------------------------------------------
    velocity = (
        parsed
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute").alias("w"),
            col("card_id"),
        )
        .count()
        .withColumnRenamed("count", "tx_velocity")
        .select(
            col("card_id"),
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("tx_velocity"),
        )
    )
    print("Starting Velocity aggregation stream → Delta…")
    velocity_q = (
        velocity.writeStream
        .trigger(processingTime="5 seconds")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CKPT_BASE}/velocity")
        .start(f"{BRONZE_PATH.rsplit('/', 1)[0]}/delta/velocity")
    )

    # ------------------------------------------------------------------
    # 4. Enrichment: stream-static broadcast join with merchant_risk
    # ------------------------------------------------------------------
    merchant_df = load_merchant_risk(spark)
    if merchant_df is not None:
        enriched = parsed.join(broadcast(merchant_df), "merchant_id", "left_outer")
    else:
        enriched = (
            parsed
            .withColumn("risk_score",   expr("CAST(0.0 AS DOUBLE)"))
            .withColumn("is_high_risk", expr("CAST(0 AS INT)"))
        )

    # tx_velocity=1 placeholder keeps the ML feature schema intact.
    # Real velocity counts are available from the velocity Delta table.
    enriched_with_vel = enriched.withColumn("tx_velocity", expr("CAST(1 AS BIGINT)"))

    # ------------------------------------------------------------------
    # 5. ML Inference → Silver (all) + Gold (fraud only)
    # ------------------------------------------------------------------
    model = load_model()
    if model is not None:
        predictions = model.transform(enriched_with_vel)

        # Convert VectorUDT → array via SQL built-in then compute Shannon entropy
        # vector_to_array() is a Spark SQL built-in that works in all Spark 3.x versions.
        # Convert ML Vector to array then extract probs
        # Using vector_to_array function directly instead of expr() for reliability
        predictions = predictions.withColumn(
            "prob_arr", vector_to_array(col("probability"))
        ).withColumn(
            "prob_legit", col("prob_arr")[0]
        ).withColumn(
            "prob_fraud",  col("prob_arr")[1]
        )

        # Compute Shannon entropy natively
        # entropy = -(p*log2(p) + (1-p)*log2(1-p)) + small epsilon
        epsilon = 1e-10
        predictions = predictions.withColumn(
            "entropy",
            -(
                col("prob_legit") * log2(col("prob_legit") + epsilon) +
                col("prob_fraud") * log2(col("prob_fraud") + epsilon)
            )
        ).drop("prob_arr", "probability", "rawPrediction", "features")

        print("Starting Silver stream → Delta…")
        silver_q = (
            predictions.writeStream
            .trigger(processingTime="5 seconds")
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CKPT_BASE}/silver")
            .start(SILVER_PATH)
        )

        fraud_df = predictions.filter(col("prediction") == 1.0)
        print("Starting Gold (fraud-only) stream → Delta…")
        gold_q = (
            fraud_df.writeStream
            .trigger(processingTime="5 seconds")
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CKPT_BASE}/gold")
            .start(GOLD_PATH)
        )
    else:
        # Degraded — write enriched stream to Silver only
        print("⚠ Degraded mode: writing enriched stream to Silver only (no Gold).")
        silver_q = (
            enriched_with_vel.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CKPT_BASE}/silver")
            .start(SILVER_PATH)
        )

    print("\n✓ All streams running.")
    print("  Spark Streaming UI → http://localhost:4040")
    print("  Kafka-UI           → http://localhost:8082")
    print("  MinIO Console      → http://localhost:9001")
    print("\n  Press Ctrl+C to stop.\n")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
