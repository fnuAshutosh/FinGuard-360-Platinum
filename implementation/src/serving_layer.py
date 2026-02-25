from fastapi import FastAPI
from deltalake import DeltaTable
import pandas as pd
import os
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime, timedelta

app = FastAPI(title="FinGuard 360 Serving Layer")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

storage_options = {
    "AWS_ACCESS_KEY_ID": "minioadmin",
    "AWS_SECRET_ACCESS_KEY": "minioadmin",
    "AWS_ENDPOINT_URL": "http://localhost:9000",
    "AWS_REGION": "us-east-1",
    "AWS_S3_ALLOW_HTTP": "true",
    "AWS_STORAGE_ALLOW_HTTP": "true",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_PATH_STYLE_ACCESS": "true",
}

GOLD_S3_PATH = "s3://data/delta/gold"
SILVER_S3_PATH = "s3://data/delta/silver"

@app.get("/api/v1/fraud-alerts")
def get_fraud_alerts(limit: int = 50):
    try:
        dt = DeltaTable(GOLD_S3_PATH, storage_options=storage_options)
        df = dt.to_pandas()
        if df.empty:
            return {"items": []}
        df = df.sort_values("event_time", ascending=True).tail(limit)  # Get latest
        df['event_time'] = df['event_time'].dt.strftime('%H:%M:%S')
        return {"items": df.to_dict(orient="records")}
    except:
        return {"items": []}

@app.get("/api/v1/kpis")
def get_kpis():
    # Final, static-safe structure
    response = {
        "items": [{
            "total_transactions": 0,
            "total_fraud_alerts": 0,
            "fraud_rate_pct": 0,
            "total_volume_usd": 0,
            "avg_fraud_amount": 0,
            "recent_alerts_5m": 0,
            "system_status": "Starting...",
            "ts": datetime.now().strftime("%H:%M:%S")
        }],
        "category_distribution": [
            {"category": "Retail", "count": 0},
            {"category": "Entertainment", "count": 0},
            {"category": "Food", "count": 0}
        ]
    }

    try:
        # 1. Try Gold Stats (Fraud)
        try:
            gold_dt = DeltaTable(GOLD_S3_PATH, storage_options=storage_options)
            gold_df = gold_dt.to_pandas()
            if not gold_df.empty:
                response["items"][0]["total_fraud_alerts"] = len(gold_df)
                response["items"][0]["avg_fraud_amount"] = round(gold_df['amount'].mean(), 2)
                
                dist = gold_df['merchant_category'].value_counts().to_dict()
                response["category_distribution"] = [{"category": k, "count": v} for k, v in dist.items()]
                
                t_5m = datetime.now() - timedelta(minutes=5)
                # Ensure UTC/Local comparison safety
                last_5 = len(gold_df[gold_df['event_time'] > pd.Timestamp(t_5m).tz_localize(None)])
                response["items"][0]["recent_alerts_5m"] = last_5
        except: pass

        # 2. Try Silver Stats (Throughput)
        try:
            silver_dt = DeltaTable(SILVER_S3_PATH, storage_options=storage_options)
            silver_df = silver_dt.to_pandas()
            if not silver_df.empty:
                response["items"][0]["total_transactions"] = len(silver_df)
                response["items"][0]["total_volume_usd"] = round(silver_df['amount'].sum(), 0)
                response["items"][0]["system_status"] = "Operational"
        except:
            response["items"][0]["system_status"] = "Silver Ingesting..."

        # 3. Calculated Fraud Rate
        if response["items"][0]["total_transactions"] > 0:
            rate = (response["items"][0]["total_fraud_alerts"] / response["items"][0]["total_transactions"]) * 100
            response["items"][0]["fraud_rate_pct"] = round(rate, 2)

        return response
    except Exception as e:
        response["error"] = str(e)
        return response

if __name__ == "__main__":
    import uvicorn
    print("\n" + "="*60)
    print("FIN GUARD PLATINUM API ACTIVE")
    print("="*60)
    print("1. GRAFANA URL:  http://host.docker.internal:8000/api/v1")
    print("2. BROWSER URL:  http://localhost:8000/api/v1/kpis")
    print("="*60 + "\n")
    uvicorn.run(app, host="0.0.0.0", port=8000)
