"""
spark_utils.py
--------------
Shared Spark session factory used by all FinGuard 360 scripts.

Uses `delta.pip_utils.configure_spark_with_delta_pip` so that the correct
Delta Lake JARs (matching the installed pyspark + delta-spark versions)
are resolved automatically — no need to hardcode Maven artifact IDs.

S3A / MinIO settings are applied via a common config helper.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from delta.pip_utils import configure_spark_with_delta_pip


import os

# Sniff if we are inside Docker or on Host
_IN_DOCKER = os.path.exists("/.dockerenv")

MINIO_ENDPOINT = "http://minio:9000" if _IN_DOCKER else "http://localhost:9000"
MINIO_ACCESS   = "minioadmin"
MINIO_SECRET   = "minioadmin"

# Kafka is reached via internal listener in Docker, external on Host
KAFKA_BROKER   = "kafka:29092" if _IN_DOCKER else "127.0.0.1:9092"

# S3A / Hadoop-AWS jars — must match Hadoop 3.x bundled with the installed pyspark
# aws-java-sdk-bundle shadowed jar prevents dependency conflicts
S3A_PACKAGES = [
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
]

KAFKA_PACKAGES = [
    # Scala 2.12 / Spark 3.5.x kafka connector
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4",
]


def _apply_minio(builder: SparkSession.Builder) -> SparkSession.Builder:
    return (
        builder
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )


def build_spark(
    app_name: str,
    master: str | None = "local[2]",
    include_kafka: bool = False,
    ui_enabled: bool = False,
    extra_configs: dict | None = None,
) -> SparkSession:
    """
    Create a SparkSession pre-configured with:
    - Delta Lake (auto-resolved via configure_spark_with_delta_pip)
    - MinIO / S3A connectivity
    - Optional Kafka connector JARs

    Parameters
    ----------
    app_name     : Spark app name shown in UI
    master       : Spark master URL.
                   DEFAULT is 'local[2]' — NOT local[*].
                   On Windows, local[*] spawns too many executor threads and
                   triggers a BlockManagerId NPE race condition in Spark 3.5.
                   Use local[1] for batch scripts, local[2] for streaming.
    include_kafka: Add the Kafka connector package
    ui_enabled   : Show Spark UI (port 4040 by default)
    extra_configs: Optional dict of additional Spark config key→value pairs
    """
    import os
    import sys
    
    # --- Windows Self-Healing Config ---
    # Manually inject Hadoop environment if we are on Windows
    if sys.platform.startswith("win"):
        hadoop_dir = "C:\\hadoop"
        if os.path.exists(hadoop_dir):
            os.environ["HADOOP_HOME"] = hadoop_dir
            # Prepend bin to PATH so hadoop.dll can be loaded
            hadoop_bin = os.path.join(hadoop_dir, "bin")
            if hadoop_bin not in os.environ["PATH"]:
                os.environ["PATH"] = hadoop_bin + os.path.pathsep + os.environ["PATH"]
                
    # Guarantee driver host binding BEFORE the JVM is forked.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")

    extra = list(S3A_PACKAGES)
    if include_kafka:
        extra += KAFKA_PACKAGES

    builder = (
        SparkSession.builder
        .appName(app_name)
    )
    if master:
        builder = builder.master(master)

    builder = (
        builder
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", str(ui_enabled).lower())
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        # Windows fix: explicit localhost binding prevents BlockManagerId NPE
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "localhost")
        .config("spark.hostName", "127.0.0.1")
        # Reduced memory footprint for 16GB RAM machines
        .config("spark.executor.memory", "512m")
        .config("spark.driver.memory", "1g")
        .config("spark.memory.fraction", "0.2") 
        # --- Stability Fixes for Windows local mode ---
        # Prevent Driver from losing heartbeats during heavy I/O
        .config("spark.executor.heartbeatInterval", "30s")
        .config("spark.network.timeout", "120s")
        .config("spark.storage.blockManagerSlaveTimeoutMs", "120s")
        .config("spark.rpc.askTimeout", "120s")

        # Use a simple local temp dir on Windows to avoid chmod permission errors in %TEMP%
        .config("spark.local.dir", os.path.join(os.getcwd(), ".spark_temp").replace("\\", "/"))
    )

    # Apply any caller-supplied overrides
    for k, v in (extra_configs or {}).items():
        builder = builder.config(k, v)

    builder = _apply_minio(builder)
    builder = configure_spark_with_delta_pip(builder, extra_packages=extra)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
