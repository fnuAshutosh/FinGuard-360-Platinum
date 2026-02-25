# FinGuard 360 POC: Execution Guide

This implementation demonstrates a real-time fraud detection pipeline using Spark Structured Streaming, Kafka, and Delta Lake.

## Components

- **`src/producer.py`**: Generates synthetic `sparknov` transactions and sends them to Kafka.
- **`src/setup_static_data.py`**: Initializes the `merchant_risk` Delta table on MinIO.
- **`src/train_model.py`**: Trains a Random Forest classifier and saves it to MinIO.
- **`src/streaming_etl.py`**: The core streaming engine. Ingests from Kafka, performs stateful aggregations, enriches with static data, applies ML inference, and writes to Medallion layers.
- **`src/verify_pipeline.py`**: Validation script to audit the Delta tables and show "Time Travel" capabilities.

## Quick Start

1. **Environment Setup**:
   ```bash
   python -m venv venv
   .\venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Launch Infrastructure**:
   ```bash
   docker-compose up -d
   ```

3. **Run Pipeline (Manual Sequence)**:
   - Setup Static Data: `spark-submit --packages io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/setup_static_data.py`
   - Train Model: `spark-submit --packages io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/train_model.py`
   - Start Producer: `python src/producer.py --eps 5` (Run in a separate terminal)
   - Run Stream: `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/streaming_etl.py`

4. **Verify Results**:
   After the stream has run for a few minutes, run:
   ```bash
   spark-submit --packages io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/verify_pipeline.py
   ```

## Monitoring
- **Kafka UI**: [http://localhost:8082](http://localhost:8082)
- **MinIO Console**: [http://localhost:9000](http://localhost:9000) (Login: minioadmin / minioadmin)
- **Spark UI**: [http://localhost:8080](http://localhost:8080)
