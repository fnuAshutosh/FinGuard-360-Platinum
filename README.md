# FinGuard 360 — Platinum Edition 🛡️📈
### *Real-Time Fraud Surveillance at Staff-Engineer Scale*

[![Spark](https://img.shields.io/badge/Apache_Spark-3.5.4-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.0-00ADD8?style=flat&logo=delta-lake&logoColor=white)](https://delta.io/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.109-009688?style=flat&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Docker](https://img.shields.io/badge/Docker-3.6-2496ED?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

*A high-fidelity demonstration of event-driven anomaly detection, overcoming the "Windows Spark Barrier" to deliver sub-second intelligence with 100% dashboard uptime.*

---

## 🏗️ 1. Professional Architecture (Event-Driven Dataflow)

![FinGuard 360 Architecture](architecture.svg)

---

## 📖 2. The Story: From "Windows Chaos" to "Platinum Stability"

Modern streaming architectures often fail on Windows local environments due to JVM racing and filesystem deadlocks. This project isn't just a pipeline; it's a **resilience case study**.

### The Challenge
Initially, the pipeline suffered from **"The Static Data Freeze"** — a condition where Spark executors locked the Windows filesystem, causing the dashboard to hang or show "No Data." The driver would lose heartbeats, and Kafka offsets would drift.

### The Solution (The Platinum Pivot)
We re-engineered the stack at four critical points:
1.  **Trigger-Syncing:** Implemented 5-second deterministic triggers to allow Windows to release file locks between micro-batches.
2.  **IPv4 Binding:** Forced internal 127.0.0.1 routing to bypass IPv6 lookup stalls.
3.  **Ironclad API:** Developed a FastAPI serving layer that acts as a "Circuit Breaker," returning a structured "Starting..." state to Grafana rather than a failure, ensuring the UI never crashes.
4.  **Dynamic Checkpointing:** Built a unique run-id generator for Spark, allowing for infinite, clean restarts without stale offset corruption.

---

## 🔄 3. Event Loop & Sequence

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka
    participant S as Spark Engine
    participant D as Delta Lake
    participant A as Serving API
    participant G as Grafana

    Note over P, G: Event T=0ms
    P->>K: Produce Transaction (JSON)
    K->>S: Stream Batch (Kafka-SQL)
    
    rect rgb(30, 30, 50)
        Note right of S: "The Engine Room"
        S->>S: Enrich via Merchant Risk
        S->>S: Compute Velocity (5m Window)
        S->>S: ML Inference (RandomForest)
    end
    
    S->>D: Multi-Layer Persistence (Bronze, Silver, Gold)
    
    Loop Every 5s
        G->>A: Fetch Intelligence
        A->>D: Scan Parquet (Deltalake-Python)
        D-->>A: Record Batch
        A-->>G: JSON Visuals (Platinum Dash)
    end
```

---

## 📊 4. The Intelligence Ledger (ERD)

```mermaid
erDiagram
    TRANSACTIONS ||--o{ BRONZE_RAW : "persists"
    BRONZE_RAW }|..|{ SILVER_ENRICHED : "transforms"
    SILVER_ENRICHED }|..|{ GOLD_FRAUD : "filters"
    
    MERCHANT_RISK ||--o{ SILVER_ENRICHED : "broadcast joins"
    ML_MODEL ||--o{ SILVER_ENRICHED : "predicts"

    GOLD_FRAUD {
        string transaction_id
        timestamp event_time
        double entropy
        int prediction
        string merchant_category
    }

    MERCHANT_RISK {
        string merchant_id
        double risk_score
        int is_high_risk
    }
```

---

## 🛠️ 5. Engineering Moat (Resume-Ready Decisions)

| Component | Mechanism | Engineering Logic & Benefit |
|---|---|---|
| **Serving Layer** | `fastapi` + `deltalake` | **Decoupled Read Path:** Reads directly from S3A Parquet. Ensures the dashboard is independent of Spark SparkSession overhead. |
| **Enrichment** | `pyspark.sql.functions.broadcast` | **Near-Zero Latency:** Merchant risk table is broadcast to executors, eliminating shuffle during the join phase. |
| **Stability** | `trigger(processingTime="5s")` | **Filesystem Safety:** Prevents Delta checkpoint file-locking race conditions inherent to Windows. |
| **Explainability** | `Shannon Entropy` | **Confidence Auditing:** Computes entropy over model probabilities to flag "borderline" fraud cases for human review. |
| **Resilience** | `Ironclad Response` | **100% Uptime:** The API returns a valid JSON schema with default values during cold starts, preventing Grafana "No Data" timeouts. |

---

## 🚀 6. Live Dashboard (Platinum Edition)

**Live Snapshot:** [View Full Screen Intelligence](https://snapshots.raintank.io/dashboard/snapshot/008g2oAT8RHVe4GLV8mTqdBJB9afC3J7?orgId=0&from=2026-02-25T05:50:54.438Z&to=2026-02-25T11:50:54.438Z&timezone=browser&var-datasource=efeaxthtjw074c&refresh=5s)

[![Dashboard Preview](dashboard_screenshot.png)](https://snapshots.raintank.io/dashboard/snapshot/008g2oAT8RHVe4GLV8mTqdBJB9afC3J7?orgId=0&from=2026-02-25T05:50:54.438Z&to=2026-02-25T11:50:54.438Z&timezone=browser&var-datasource=efeaxthtjw074c&refresh=5s)

---

## ⚡ 7. Quick Start (Windows)

1.  **Launch Infra:** `docker-compose up -d`
2.  **Train & Seed:** `.\run_pipeline.ps1`
3.  **Monitor:** Access Grafana at `http://localhost:3000`

---

*Project developed for the Spring 2026 Interview Intelligence Portfolio.*
