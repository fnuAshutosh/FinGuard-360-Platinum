# FinGuard 360 Technical Documentation

This document captures detailed information about the FinGuard 360 proof‑of‑concept project. It is intended for engineers, reviewers, and portfolio viewers at a staff‑level perspective. It walks through objectives, architecture, tasks, algorithms, and operational details.

---

## 1. Project Overview

**Name:** FinGuard 360 – Real‑Time Fraud Surveillance POC

**Domain:** Fintech / Transaction Fraud Detection

**Dataset:** Amazon Fraud Dataset Benchmark (FDB) – `sparknov` subset (~1.3M transactions)

**Primary Goal:** Build an end‑to‑end, distributed, Docker‑based pipeline that ingests streaming transactions, applies enrichment and ML inference in Spark Structured Streaming, and persists results in a Delta Lake medallion architecture. Demonstrate that the system can process ≥1,000 events/sec with <100ms end‑to‑end latency while maintaining high prediction quality (F1 score > baseline).

**Secondary Objectives:**

1. **Scalability:** Observe throughput/latency as Spark workers scale from 1 to 3 nodes, tuning shuffle partitions and executor memory.
2. **Resilience:** Simulate worker failures and recover using checkpoint/restoration with MinIO and Delta Lake. Ensure exactly‑once semantics.
3. **Auditability / Drift Detection:** Use the medallion Bronze/Silver/Gold layers to enable time travel and compare model predictions before/after retraining.
4. **Visibility:** Provide monitoring interfaces via Kafka‑UI, Spark UI, and MinIO console. Capture artifacts such as streaming GIFs for documentation.

---

## 2. System Architecture

The following components form the deployment architecture (see `docs/UML.md` for a mermaid diagram):

- **Producer:** Python script that uses the FDB library to load `sparknov` and replay it into a Kafka topic, throttled to simulate bursts.
- **Kafka Cluster:** Single-broker Kafka in Docker with Zookeeper; used for decoupling ingestion from processing.
- **Spark Cluster:** One master and configurable number of worker containers (initially 1, scaling to 3). Spark Structured Streaming jobs read from Kafka and write to Delta Lake layers.
- **MinIO Storage:** S3‑compatible object store for Delta Lake tables and streaming checkpoints.
- **Monitoring:** Kafka‑UI for topic/consumer visualization; Spark Web UI for job metrics; MinIO Web UI for browsing tables.

Each Spark job writes to a layered Delta Lake structure:

1. **Bronze:** Raw JSON transactions as written by the streaming job.
2. **Silver:** Cleaned & enriched records (e.g. joined with merchant risk static table).
3. **Gold:** Flagged/fraudulent transactions with prediction metadata (model version, entropy, etc.)

The pipeline supports "time travel" queries via Delta's versioning, enabling drift audits.

---

## 3. Core Tasks and Features

### 3.1 Ingestion
- Write `producer.py` to read FDB dataset and publish messages to Kafka topic `transactions`.
- Include configuration for adjustable events/sec and the ability to replay from arbitrary offsets.
- Provide Docker command or entrypoint to run the producer in a container.

### 3.2 Streaming Processing
- Develop `streaming_etl.py` using PySpark Structured Streaming:
  - Read from Kafka topic, parse JSON, apply schema validation.
  - Add watermark (`event_time` + 10 minutes) and stateful aggregation to compute card velocity (e.g., count of transactions per card in rolling window).
  - Perform stream-static join with Delta table `merchant_risk` (stored on MinIO) to enrich records.
  - Apply ML inference using a pre‑trained RandomForest model loaded from a serialized artifact.
  - Write results to Bronze, Silver, and Gold Delta tables; use checkpointing directory in MinIO for exactly-once.

### 3.3 ML Model Handling
- Use the FDB baseline model or train a small RandomForest classifier on historical data.
- Serialize model to be loaded by streaming job; include versioning scheme (e.g., `model_v1`, `model_v2`).
- Compute prediction probability and entropy; include these in Gold layer for explainability.

### 3.4 Monitoring & Metrics
- Configure Kafka‑UI to track producer throughput and consumer lag.
- Expose Spark metrics via the web UI; record shuffle read/write sizes to evaluate partition tuning.
- Implement a lightweight script or notebook to measure end‑to‑end latency and F1 score.

### 3.5 Resilience Experiments
- Develop scripts to simulate worker failure (e.g., `docker kill spark-worker`), then observe stream recovery.
- Verify that no duplicates appear in Delta tables and that offsets resume correctly.

### 3.6 Drift & Audit
- Periodically retrain the model with new data and replace `model_v1` with `model_v2`.
- Show how queries over past versions of the Gold table reveal different decisions.
- Document the process in an analysis notebook.

### 3.7 Documentation & Artifacts
- Maintain clear README and this technical doc.
- Capture architecture diagrams (`docs/UML.md`), screenshots, and streaming proof GIFs in `artifacts/`.
- Provide a `report.md` summarizing experiment results (throughput vs. latency, scalability findings, F1 scores).

---

## 4. Algorithms & Implementation Details

### 4.1 Velocity Detection
Use a sliding window approach with Spark's `groupByKey` + `mapGroupsWithState` or `window` functions:

```python
velocity = (
    df
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        window("event_time", "5 minutes"),
        "card_id"
    )
    .count()
    .filter("count >= 3")
)
```

Thresholds and window sizes are configurable via job parameters.

### 4.2 Stream-Static Join
The static `merchant_risk` table is stored as Delta on MinIO. Perform a broadcast join when the table is small:

```python
merchant_df = spark.read.format("delta").load("s3a://delta/merchant_risk")
joined = streaming_df.join(broadcast(merchant_df), "merchant_id", "left_outer")
```

### 4.3 ML Inference
Load a serialized `RandomForestClassificationModel`:

```python
from pyspark.ml.classification import RandomForestClassificationModel
model = RandomForestClassificationModel.load("s3a://models/model_v1")

predictions = model.transform(joined)
```

Calculate entropy as:

```python
from pyspark.sql.functions import expr
predictions = predictions.withColumn(
    "entropy", expr("- (probability[0]*log2(probability[0]) + probability[1]*log2(probability[1]))")
)
```

### 4.4 Exactly-Once and Checkpointing
Set `checkpointLocation="s3a://checkpoints/streaming_etl"` in writeStream. Use Delta's `mergeSchema` and `overwriteSchema` to handle evolving data.

---

## 5. Infrastructure & Deployment Plan

1. Verify Docker daemon availability with `docker info` (≥8 GB RAM, ≥2 CPUs).
2. Use the provided `docker-compose.yml` (already in repo) to launch services.
3. Build a custom Python image including the FDB library and required connectors (spark‑delta, hadoop‑aws).
4. Submit Spark jobs via `spark-submit --master spark://spark-master:7077 ...` from within the `spark-master` container or host.

The next section includes an Antigravity Agent Manager prompt for automated mission orchestration.

---

## 6. Antigravity Mission Control Prompt

Use this prompt in your Antigravity Agent Manager with **Planning Mode** enabled:

> **Mission Objective: Architect and Execute FinGuard 360 POC**
> "You are the Lead Data Platform Agent. Our goal is to build the **FinGuard 360** Big Data POC using **Amazon FDB (sparknov)**.
> 1. **Research & Context:** Use your browser capability to read the latest `amazon-science/fraud-dataset-benchmark` documentation. Use this to create a `.context/KNOWLEDGE_BASE.md` that maps the `sparknov` schema.
> 2. **Infrastructure Plan:** Generate a `docker-compose.yml` for a distributed stack (Kafka, Spark Master + 2 Workers, MinIO). Use your **Terminal Tool** to verify that my local Docker daemon is active and has enough resources (min 8GB RAM).
> 3. **Memory Bank:** Create a `.context/memory_bank/` directory. Initialize `activeContext.md` and `progress.md` to track our state.
> 4. **GSD Mode:** Once the plan is approved, spawn sub-agents to parallelize:
> * Agent A: Write the Python Producer for FDB -> Kafka.
> * Agent B: Write the PySpark Streaming job for Bronze -> Silver (Delta Lake).
> 
> 5. **Validation:** After deployment, use the **Browser Agent** to capture a GIF of the Kafka UI showing the live stream and save it to `artifacts/stream_proof.gif`.
> 
> 
> Present the **Full Implementation Plan** for my review before writing any files."

---

## 7. Next Steps

- Add sample code stubs for producer and streaming job (to `src/`).
- Populate `.context/` as described and kick off Antigravity missions if you're using that environment.
- Begin experiments: ingest data, tune, and record metrics.

---

This document should be revised as the project evolves; keep the `reports/` folder updated with results and the `README.md` aligned with production instructions.
