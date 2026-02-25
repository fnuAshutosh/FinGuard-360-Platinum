#!/bin/bash
# FinGuard 360 Pipeline Runner

# Start Docker containers
echo "Starting Docker containers..."
docker-compose up -d

# Wait for Kafka and MinIO to be ready
echo "Waiting for Kafka and MinIO..."
sleep 20

# Create bucket in MinIO (Optional: requires mc or boto script)
# Assuming Spark will create the paths if we use s3a://data/

# Run setup data
echo "Running static data setup..."
spark-submit --packages io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/setup_static_data.py

# Train the initial ML model
echo "Training Random Forest model..."
spark-submit --packages io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/train_model.py

# Start Kafka Producer in the background
echo "Starting Kafka Producer..."
python src/producer.py --broker localhost:9092 --topic transactions --eps 5 &
PRODUCER_PID=$!

# Run Streaming ETL
echo "Starting Spark Structured Streaming ETL..."
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 src/streaming_etl.py &
SPARK_PID=$!

echo "Pipeline running."
echo "Producer PID: $PRODUCER_PID"
echo "Spark PID: $SPARK_PID"

# Wait a while, then stop
sleep 120
echo "Stopping pipeline..."
kill $PRODUCER_PID
kill $SPARK_PID
docker-compose down
