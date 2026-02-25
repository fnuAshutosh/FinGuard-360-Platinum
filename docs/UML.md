# FinGuard 360: System Architecture & Sequence

**Domain:** Fintech Anomaly Detection  
**Level:** Staff Engineer / Ivy League Capstone  

---

## 1. System Deployment Architecture

```mermaid
graph TB
    subgraph Host["Local Host (Windows)"]
        Producer["producer.py<br/>Python streamer<br/>50 eps"]
        subgraph Docker["Docker Engine"]
            ZK["Zookeeper"]
            KafkaCluster["Kafka Broker<br/>EXTERNAL:9092 / INTERNAL:29092"]
            MinIO["MinIO S3-Compatible<br/>Storage :9000"]
            KafkaUI["Kafka-UI :8082"]
            subgraph Monitoring["Monitoring UIs"]
                SparkUI["Spark Streaming UI :4040"]
                MinIOConsole["MinIO Console :9001"]
                Dashboard["Grafana Dashboard :3000<br/>Live KPI + Fraud Alerts"]
            end
        end
        subgraph PySpark["PySpark Local[2] (Host JVM)"]
            ETL["streaming_etl.py"]
        end
    end

    %% Medallion layers within MinIO storage
    subgraph Medallion["Delta Lake Medallion (s3a://data/)"]
        Bronze["Bronze Layer<br/>raw transactions"]
        Silver["Silver Layer<br/>enriched + merchant risk<br/>+ velocity + ML predictions"]
        Gold["Gold Layer<br/>fraud-flagged only<br/>prediction=1.0 + entropy"]
        MerchantRisk["merchant_risk<br/>static Delta table"]
        RFModel["rf_model_v1<br/>RandomForest Pipeline"]
    end

    %% relationships
    Producer -->|"produce JSON"| KafkaCluster
    ZK --> KafkaCluster
    KafkaCluster -->|"consume transactions"| ETL
    ETL -->|"raw append"| Bronze
    ETL -->|"enriched + predicted"| Silver
    ETL -->|"fraud_only filter"| Gold
    ETL -->|"checkpoints"| MinIO
    ETL -->|"broadcast join"| MerchantRisk
    ETL -->|"transform"| RFModel
    KafkaUI --> KafkaCluster
    SparkUI --> ETL
    MinIOConsole --> MinIO
    MinIO --> Medallion
```

---

## 2. Event Flow Sequence (Real-Time)

The following sequence diagram illustrates the lifecycle of a single transaction:

```mermaid
sequenceDiagram
    participant P as Producer (Python)
    participant K as Kafka (Broker)
    participant S as Spark Engine (ETL)
    participant M as MinIO (Delta Lake)
    participant A as Serving API (FastAPI)
    participant G as Grafana Dashboard

    Note over P, G: Real-Time Event Lifecycle

    P->>K: 1. Send Transaction (JSON)
    K->>S: 2. Stream Data (Micro-batch)
    
    S->>S: 3. Enrich with Merchant Risk (Broadcast Join)
    S->>S: 4. Compute Card Velocity (5m Window)
    S->>S: 5. ML Inference (RandomForest)
    
    S->>M: 6. Write to Bronze (Raw)
    S->>M: 7. Write to Silver (Enriched)
    S->>M: 8. Write to Gold (Fraud Flags)
    
    Loop Every 5s
        G->>A: 9. Fetch KPIs & Alerts
        A->>M: 10. Read Latest Delta Parquet
        M-->>A: 11. Return Aggregated Stats
        A-->>G: 12. Update Visuals
    end
```

---

## 3. Fraud Detection — Technical Logic

The pipeline uses **three compounding signals** to flag a transaction as fraudulent:

### Signal 1 — RandomForest ML Classifier
- **Features:** `amount`, `risk_score`, `is_high_risk`, `tx_velocity`
- **Model:** RandomForest (10 trees, depth 5 - optimized for demo startup)
- **Output:** `prediction` (0=legit, 1=fraud), `probability` vector, `entropy` score

### Signal 2 — Merchant Risk Enrichment
- Static `merchant_risk` Delta table with pre-computed `risk_score` [0–9]. High-risk merchants feed the RF model as a strong feature.

### Signal 3 — Card Velocity Detection
- Sliding window: count of transactions per card in a 5-minute window. Sudden bursts elevate fraud probability.

---

## 4. Accomplishments Recap

| Milestone | Achievement |
|---|---|
| **Ironclad API** | FastAPI returns "Starting..." state during cold starts to ensure 100% Dashboard uptime. |
| **JVM Stability** | Fixed Windows-specific `BlockManagerId` issues by forcing IPv4 and local[2] master. |
| **Trigger Logic** | Implemented 5s trigger intervals to resolve Windows filesystem locking deadlocks. |
| **Clean-Start** | Unique run-id checkpointing allows for infinite pipeline restarts without stale state. |
| **Explainable AI** | Shannon entropy integration for sub-second confidence scoring. |

*UML last updated: 2026-02-25*
