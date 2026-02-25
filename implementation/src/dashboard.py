"""
dashboard.py — FinGuard 360 Live Analytics Dashboard
=====================================================
Reads Bronze / Silver / Gold Delta Lake tables directly from MinIO
using the `deltalake` Python library (PyArrow-native, zero JVM overhead).

Auto-refreshes every REFRESH_SECS seconds to show live streaming data.

Usage:
    # Set env vars then run:
    streamlit run implementation/src/dashboard.py

Or from project root:
    .\.venv311\Scripts\streamlit.exe run implementation\src\dashboard.py
"""

import time
import os
from datetime import datetime, timezone

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# ── MinIO / S3 connection settings ────────────────────────────────────────────
STORAGE_OPTIONS = {
    "AWS_ACCESS_KEY_ID":     "minioadmin",
    "AWS_SECRET_ACCESS_KEY": "minioadmin",
    "AWS_ENDPOINT_URL":      "http://localhost:9000",
    "AWS_REGION":            "us-east-1",
    "AWS_ALLOW_HTTP":        "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

BRONZE_PATH  = "s3://data/delta/bronze"
SILVER_PATH  = "s3://data/delta/silver"
GOLD_PATH    = "s3://data/delta/gold"

REFRESH_SECS = 5   # live refresh interval
MAX_ROWS     = 5_000  # cap for performance

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="FinGuard 360 — Live Fraud Intelligence",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    /* Dark gradient background */
    .stApp { background: linear-gradient(135deg, #0f0c29, #302b63, #24243e); }

    /* KPI metric cards */
    [data-testid="metric-container"] {
        background: rgba(255,255,255,0.04);
        border: 1px solid rgba(255,255,255,0.10);
        border-radius: 12px;
        padding: 16px 20px;
        backdrop-filter: blur(8px);
    }
    [data-testid="metric-container"] label { color: #a0aec0 !important; font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.08em; }
    [data-testid="metric-container"] [data-testid="stMetricValue"] { color: #fff !important; font-size: 2rem; font-weight: 700; }
    [data-testid="metric-container"] [data-testid="stMetricDelta"] { font-size: 0.85rem; }

    /* Section headers */
    h2, h3 { color: #e2e8f0 !important; }
    h1 { background: linear-gradient(90deg, #667eea, #764ba2);
         -webkit-background-clip: text; -webkit-text-fill-color: transparent;
         font-size: 2.4rem; font-weight: 800; }

    /* Sidebar */
    [data-testid="stSidebar"] { background: rgba(15,12,41,0.85); border-right: 1px solid rgba(255,255,255,0.08); }

    /* Alert box */
    .fraud-alert {
        background: linear-gradient(135deg, rgba(229,62,62,0.15), rgba(197,48,48,0.25));
        border: 1px solid #fc8181;
        border-left: 4px solid #e53e3e;
        border-radius: 8px;
        padding: 12px 16px;
        margin: 4px 0;
        color: #fed7d7;
        font-size: 0.85rem;
    }
    /* Plotly chart background */
    .js-plotly-plot { border-radius: 12px; overflow: hidden; }
</style>
""", unsafe_allow_html=True)


# ── Data loading ──────────────────────────────────────────────────────────────
@st.cache_data(ttl=REFRESH_SECS, show_spinner=False)
def load_delta(path: str, max_rows: int = MAX_ROWS) -> pd.DataFrame:
    """Read a Delta Lake table from MinIO as a Pandas DataFrame."""
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(path, storage_options=STORAGE_OPTIONS)
        df = dt.to_pandas()
        if len(df) > max_rows:
            df = df.tail(max_rows)  # most recent rows
        return df
    except Exception as exc:
        return pd.DataFrame()   # table not yet created


def load_all() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    bronze = load_delta(BRONZE_PATH)
    silver = load_delta(SILVER_PATH)
    gold   = load_delta(GOLD_PATH)
    return bronze, silver, gold


def parse_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "event_time" not in df.columns:
        return df
    df = df.copy()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True, errors="coerce")
    return df.sort_values("event_time")


PLOTLY_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0.03)",
    font=dict(color="#e2e8f0", family="Inter, sans-serif"),
    margin=dict(l=10, r=10, t=40, b=10),
    xaxis=dict(gridcolor="rgba(255,255,255,0.07)", zerolinecolor="rgba(255,255,255,0.1)"),
    yaxis=dict(gridcolor="rgba(255,255,255,0.07)", zerolinecolor="rgba(255,255,255,0.1)"),
)


# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.image("https://img.icons8.com/fluency/96/security-shield-green.png", width=60)
    st.title("FinGuard 360")
    st.caption("Real-Time Fraud Surveillance")
    st.divider()

    live = st.toggle("Live Auto-Refresh", value=True)
    refresh_rate = st.slider("Refresh every (s)", 3, 30, REFRESH_SECS)
    st.divider()

    st.markdown("**MinIO Console**")
    st.code("URL:  http://localhost:9001\nUser: minioadmin\nPass: minioadmin", language="text")

    st.markdown("**Kafka-UI**")
    st.code("http://localhost:8082", language="text")

    st.markdown("**Spark Streaming UI**")
    st.code("http://localhost:4040", language="text")

    st.divider()
    last_refresh = st.empty()


# ── Main layout ───────────────────────────────────────────────────────────────
def render():
    st.markdown("# 🛡️ FinGuard 360 — Live Fraud Intelligence")
    st.caption(f"Delta Lake on MinIO · Kafka · PySpark Structured Streaming · Auto-refresh every {refresh_rate}s")

    bronze, silver, gold = load_all()
    bronze = parse_timestamps(bronze)
    silver = parse_timestamps(silver)
    gold   = parse_timestamps(gold)

    last_refresh.caption(f"Last refresh: {datetime.now().strftime('%H:%M:%S')}")

    # ── Empty state banner ─────────────────────────────────────────────────────
    if bronze.empty and silver.empty and gold.empty:
        st.warning("⚡ No data yet. Start the pipeline: `python producer.py --eps 50` then `python streaming_etl.py`")
        st.info("""
        **What to run:**
        ```powershell
        # Terminal 1 — producer
        $env:HADOOP_HOME="C:\\hadoop"; $env:SPARK_LOCAL_IP="127.0.0.1"
        .\.venv311\Scripts\python.exe implementation\\src\\producer.py --eps 50

        # Terminal 2 — ETL
        .\.venv311\Scripts\python.exe implementation\\src\\streaming_etl.py
        ```
        This dashboard will auto-populate as data flows through the pipeline.
        """)
        return

    # ── KPI Row ────────────────────────────────────────────────────────────────
    st.markdown("## 📊 Live KPIs")
    c1, c2, c3, c4, c5 = st.columns(5)

    total_txns  = len(bronze)
    total_fraud = len(gold)
    fraud_rate  = (total_fraud / max(total_txns, 1)) * 100
    avg_amount  = bronze["amount"].mean() if not bronze.empty and "amount" in bronze.columns else 0
    avg_entropy = silver["entropy"].mean() if not silver.empty and "entropy" in silver.columns else 0

    c1.metric("Total Transactions", f"{total_txns:,}")
    c2.metric("Fraud Alerts (Gold)", f"{total_fraud:,}", delta=f"{fraud_rate:.1f}% rate",
              delta_color="inverse")
    c3.metric("Avg Transaction $",  f"${avg_amount:,.2f}")
    c4.metric("Avg Model Entropy",  f"{avg_entropy:.3f}")
    streaming_status = "🟢 Live" if not silver.empty else "🔴 Waiting"
    c5.metric("Stream Status", streaming_status)

    st.divider()

    # ── Row 1: Transaction Volume Timeline + Fraud Rate ────────────────────────
    st.markdown("## 📈 Streaming Analytics")
    col_a, col_b = st.columns([2, 1])

    with col_a:
        if not bronze.empty and "event_time" in bronze.columns:
            # Resample by 30s buckets
            vol = (
                bronze.set_index("event_time")
                .resample("30s")
                .size()
                .reset_index(name="count")
                .rename(columns={"event_time": "time"})
            )
            fig = px.area(vol, x="time", y="count",
                          title="Transaction Volume Over Time (30s buckets)",
                          color_discrete_sequence=["#667eea"])
            fig.update_traces(fill="tozeroy", fillcolor="rgba(102,126,234,0.15)")
            fig.update_layout(**PLOTLY_LAYOUT)
            st.plotly_chart(fig, use_container_width=True)

    with col_b:
        if not silver.empty and "prediction" in silver.columns:
            counts = silver["prediction"].value_counts().rename(index={0.0: "Legit", 1.0: "Fraud"})
            fig = go.Figure(go.Pie(
                labels=counts.index,
                values=counts.values,
                hole=0.55,
                marker_colors=["#48bb78", "#fc8181"],
            ))
            fig.update_layout(
                title="Prediction Split",
                annotations=[dict(text=f"{fraud_rate:.1f}%<br>Fraud", x=0.5, y=0.5,
                                  font_size=16, font_color="#fc8181", showarrow=False)],
                **PLOTLY_LAYOUT,
            )
            st.plotly_chart(fig, use_container_width=True)

    # ── Row 2: Amount Distribution + Fraud by Merchant Category ───────────────
    st.markdown("## 💰 Transaction EDA")
    col_c, col_d = st.columns(2)

    with col_c:
        if not bronze.empty and "amount" in bronze.columns:
            # Split fraud/legit in bronze using is_fraud ground truth label
            fig = px.histogram(
                bronze, x="amount", color="is_fraud",
                nbins=60,
                barmode="overlay",
                opacity=0.75,
                color_discrete_map={0: "#667eea", 1: "#fc8181"},
                labels={"is_fraud": "Label", "amount": "Transaction Amount ($)"},
                title="Amount Distribution — Fraud vs. Legit",
            )
            fig.update_layout(**PLOTLY_LAYOUT)
            fig.for_each_trace(lambda t: t.update(name="Fraud" if t.name == "1" else "Legit"))
            st.plotly_chart(fig, use_container_width=True)

    with col_d:
        if not gold.empty and "merchant_category" in gold.columns:
            cat = gold["merchant_category"].value_counts().reset_index()
            cat.columns = ["category", "fraud_count"]
            fig = px.bar(cat, x="fraud_count", y="category", orientation="h",
                         title="Fraud Alerts by Merchant Category",
                         color="fraud_count",
                         color_continuous_scale=["#553c9a", "#fc8181"],
                         labels={"fraud_count": "Fraud Count", "category": ""})
            fig.update_layout(**PLOTLY_LAYOUT, coloraxis_showscale=False)
            st.plotly_chart(fig, use_container_width=True)

    # ── Row 3: Card Velocity + Model Confidence ────────────────────────────────
    st.markdown("## 🧠 ML Model Insights")
    col_e, col_f = st.columns(2)

    with col_e:
        if not silver.empty and "entropy" in silver.columns:
            df_plot = silver.copy()
            df_plot["fraud_label"] = df_plot["prediction"].map({0.0: "Legit", 1.0: "Fraud"})
            fig = px.histogram(
                df_plot.dropna(subset=["entropy"]),
                x="entropy", color="fraud_label",
                nbins=50, barmode="overlay", opacity=0.8,
                color_discrete_map={"Legit": "#667eea", "Fraud": "#fc8181"},
                title="Shannon Entropy Distribution<br><sub>Low = high model confidence | High = borderline</sub>",
                labels={"entropy": "Entropy Score", "fraud_label": "Prediction"},
            )
            fig.update_layout(**PLOTLY_LAYOUT)
            st.plotly_chart(fig, use_container_width=True)

    with col_f:
        if not silver.empty and all(c in silver.columns for c in ["amount", "entropy", "prediction"]):
            df_s = silver.copy()
            df_s["fraud_label"] = df_s["prediction"].map({0.0: "Legit", 1.0: "Fraud"})
            fig = px.scatter(
                df_s.dropna(subset=["entropy", "amount"]).tail(1000),
                x="amount", y="entropy",
                color="fraud_label",
                opacity=0.65,
                size_max=6,
                color_discrete_map={"Legit": "#667eea", "Fraud": "#fc8181"},
                title="Amount vs. Entropy — Model Confidence",
                labels={"amount": "Transaction Amount ($)", "entropy": "Entropy", "fraud_label": "Prediction"},
            )
            fig.update_layout(**PLOTLY_LAYOUT)
            st.plotly_chart(fig, use_container_width=True)

    # ── Row 4: Risk Score + Velocity ──────────────────────────────────────────
    col_g, col_h = st.columns(2)

    with col_g:
        if not silver.empty and "risk_score" in silver.columns:
            df_r = silver.copy()
            df_r["fraud_label"] = df_r["prediction"].map({0.0: "Legit", 1.0: "Fraud"})
            fig = px.box(
                df_r.dropna(subset=["risk_score"]),
                x="fraud_label", y="risk_score",
                color="fraud_label",
                color_discrete_map={"Legit": "#667eea", "Fraud": "#fc8181"},
                title="Merchant Risk Score vs. Prediction",
                labels={"fraud_label": "Prediction", "risk_score": "Merchant Risk Score [0–9]"},
            )
            fig.update_layout(**PLOTLY_LAYOUT)
            st.plotly_chart(fig, use_container_width=True)

    with col_h:
        if not silver.empty and "tx_velocity" in silver.columns:
            vel = silver.dropna(subset=["tx_velocity"]).copy()
            vel["fraud_label"] = vel["prediction"].map({0.0: "Legit", 1.0: "Fraud"})
            vel_agg = vel.groupby(["tx_velocity", "fraud_label"]).size().reset_index(name="count")
            fig = px.bar(
                vel_agg, x="tx_velocity", y="count", color="fraud_label",
                barmode="stack",
                color_discrete_map={"Legit": "#667eea", "Fraud": "#fc8181"},
                title="Card Velocity (tx/5-min window) Distribution",
                labels={"tx_velocity": "Transactions per 5-min Window", "count": "Count", "fraud_label": "Type"},
            )
            fig.update_layout(**PLOTLY_LAYOUT)
            st.plotly_chart(fig, use_container_width=True)

    # ── Row 5: Geo scatter ─────────────────────────────────────────────────────
    st.markdown("## 🗺️ Geographic Intelligence")
    if not gold.empty and all(c in gold.columns for c in ["lat", "long", "amount"]):
        geo_df = gold.dropna(subset=["lat", "long"]).tail(500)
        fig = px.scatter_mapbox(
            geo_df,
            lat="lat", lon="long",
            color="amount",
            size="amount",
            hover_data=["transaction_id", "amount", "merchant_category"],
            color_continuous_scale=px.colors.sequential.Sunsetdark,
            zoom=3, height=400,
            title="Fraud Alert Geographic Distribution (last 500)",
            mapbox_style="carto-darkmatter",
        )
        fig.update_layout(**{k: v for k, v in PLOTLY_LAYOUT.items() if k != "xaxis" and k != "yaxis"})
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Geographic map will appear once Gold (fraud) data is available.")

    # ── Row 6: Live Fraud Alert Feed ───────────────────────────────────────────
    st.markdown("## 🚨 Live Fraud Alert Feed")
    if not gold.empty:
        latest = gold.sort_values("event_time", ascending=False).head(10)
        for _, row in latest.iterrows():
            t = row.get("event_time", "")
            tid = str(row.get("transaction_id", ""))[:12]
            amt = row.get("amount", 0)
            cat = row.get("merchant_category", "unknown")
            card = row.get("card_id", "—")
            ent = row.get("entropy", 0.0)
            ts = pd.to_datetime(t).strftime("%H:%M:%S") if pd.notna(t) else "—"
            conf = max(0, 1 - float(ent)) * 100 if pd.notna(ent) else 0
            st.markdown(
                f'<div class="fraud-alert">🚨 <b>{ts}</b> &nbsp;|&nbsp; '
                f'txn: <code>{tid}…</code> &nbsp;|&nbsp; '
                f'<b>${amt:,.2f}</b> &nbsp;|&nbsp; {cat} &nbsp;|&nbsp; '
                f'card: <code>{card}</code> &nbsp;|&nbsp; '
                f'confidence: <b>{conf:.0f}%</b></div>',
                unsafe_allow_html=True,
            )
    else:
        st.info("No fraud alerts yet. Gold table populates as the streaming ETL runs.")

    # ── Row 7: Raw data explorer ───────────────────────────────────────────────
    st.markdown("## 🔍 Raw Data Explorer")
    tab1, tab2, tab3 = st.tabs(["Bronze (Raw)", "Silver (Enriched + Predictions)", "Gold (Fraud Only)"])

    def _show(df: pd.DataFrame, label: str):
        if df.empty:
            st.info(f"No {label} data yet.")
        else:
            st.dataframe(
                df.tail(200).sort_values("event_time", ascending=False)
                  .reset_index(drop=True),
                use_container_width=True, height=300,
            )
            st.caption(f"{len(df):,} total rows in {label}")

    with tab1: _show(bronze, "Bronze")
    with tab2: _show(silver, "Silver")
    with tab3: _show(gold,   "Gold")


# ── Entry point with auto-refresh ─────────────────────────────────────────────
render()

if live:
    time.sleep(refresh_rate)
    st.rerun()
