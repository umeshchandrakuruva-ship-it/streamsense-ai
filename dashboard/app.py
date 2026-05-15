"""
StreamSense AI - Real-Time Intelligence Dashboard
Shows live anomaly detection, LLM explanations, pipeline health, and ML metrics.
"""

import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

# ── Page Config ────────────────────────────────────────────────────
st.set_page_config(
    page_title="StreamSense AI | Real-Time Pipeline Intelligence",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Styling ────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: linear-gradient(135deg, #1e1e2e 0%, #2a2a4a 100%);
        border: 1px solid #444;
        border-radius: 12px;
        padding: 20px;
        text-align: center;
    }
    .anomaly-critical {
        border-left: 4px solid #ff4b4b;
        background: rgba(255,75,75,0.1);
        padding: 12px;
        border-radius: 0 8px 8px 0;
        margin: 8px 0;
    }
    .anomaly-high {
        border-left: 4px solid #ff8c00;
        background: rgba(255,140,0,0.1);
        padding: 12px;
        border-radius: 0 8px 8px 0;
        margin: 8px 0;
    }
    .anomaly-medium {
        border-left: 4px solid #ffd700;
        background: rgba(255,215,0,0.1);
        padding: 12px;
        border-radius: 0 8px 8px 0;
        margin: 8px 0;
    }
    .healing-badge {
        background: #00c851;
        color: white;
        padding: 2px 8px;
        border-radius: 12px;
        font-size: 11px;
        font-weight: bold;
    }
    .llm-explanation {
        background: #0e1117;
        border: 1px solid #333;
        border-radius: 8px;
        padding: 16px;
        font-family: 'Courier New', monospace;
        font-size: 13px;
    }
    .status-healthy { color: #00c851; font-weight: bold; }
    .status-warning { color: #ffd700; font-weight: bold; }
    .status-critical { color: #ff4b4b; font-weight: bold; }
</style>
""", unsafe_allow_html=True)


# ── Simulated Real-Time Data (replace with Kafka consumer in prod) ──
def generate_realtime_metrics() -> dict:
    """Simulate real-time pipeline metrics for demo."""
    base_tps = 847 + random.randint(-50, 50)
    return {
        "tps": base_tps,
        "pipeline_latency_ms": random.randint(800, 1200),
        "active_queries": 4,
        "total_today": random.randint(4_500_000, 5_000_000),
        "anomaly_count_1h": random.randint(12, 28),
        "anomaly_rate_pct": round(random.uniform(1.8, 2.5), 2),
        "pipeline_health": random.choices(["HEALTHY", "HEALTHY", "HEALTHY", "DEGRADED"], weights=[85, 5, 5, 5])[0],
        "dlq_messages": random.randint(0, 25),
        "models_active": 2,
        "last_model_retrain": "2h ago",
        "llm_explanations_1h": random.randint(10, 25),
        "auto_healed_1h": random.randint(2, 8),
    }


def generate_anomaly_feed(n: int = 8) -> list[dict]:
    """Simulate recent anomaly events with LLM explanations."""
    anomaly_types = [
        ("VOLUME_SPIKE", "CRITICAL", "Transaction amount $127,543.20 — 25x above P99 threshold",
         "Payment gateway integration error causing test transactions to bypass amount validation. Similar to incident INC-2024-0847.",
         ["fact_transactions", "mart_executive_summary", "Power BI Revenue Dashboard"],
         ["Pause payment gateway integration", "Trigger DLQ reprocessing", "Alert payment team"],
         True, "DLQ_REPROCESS"),

        ("PROCESSING_TIMEOUT", "HIGH", "P99 latency jumped to 47 seconds (SLA: <10s)",
         "Kafka consumer group lag spike due to downstream Spark executor OOM. Pattern matches 3 prior incidents on Monday mornings.",
         ["streaming_pipeline", "Silver aggregation model"],
         ["Scale Spark executors from 4 to 8", "Increase Kafka consumer timeout", "Check executor memory"],
         True, "PIPELINE_RESTART"),

        ("MICRO_TRANSACTION", "MEDIUM", "1,203 transactions < $0.05 in last 5 minutes",
         "Possible bot activity or A/B test from merchant MRC-4821. Low business impact but high volume.",
         ["fact_transactions count metrics", "anomaly_rate dashboard"],
         ["Flag user cluster USR-3xxxx for review", "Apply rate limiting rule"],
         False, None),

        ("IMPOSSIBLE_GEO", "HIGH", "User USR-49231 transacted from UNKNOWN-887 region",
         "Geolocation lookup failure due to stale IP-to-region mapping table. Infrastructure issue, not fraud.",
         ["dim_geography enrichment", "region-based analytics"],
         ["Refresh geo lookup table", "Backfill affected records"],
         True, "CACHE_INVALIDATE"),
    ]

    events = []
    for i in range(min(n, len(anomaly_types))):
        atype, severity, description, root_cause, impact, actions, eligible, heal_action = anomaly_types[i % len(anomaly_types)]
        ts = datetime.now(timezone.utc) - timedelta(minutes=random.randint(1, 45))
        events.append({
            "id": f"ANO-{i+1:04d}",
            "type": atype,
            "severity": severity,
            "description": description,
            "root_cause": root_cause,
            "downstream_impact": impact,
            "recommended_actions": actions,
            "auto_healing_eligible": eligible,
            "healing_action": heal_action,
            "timestamp": ts.strftime("%H:%M:%S"),
            "age_min": (datetime.now(timezone.utc) - ts).seconds // 60,
            "confidence_pct": round(random.uniform(87, 98), 1),
            "llm_latency_ms": random.randint(1800, 3200),
            "healed": eligible and random.random() > 0.3,
        })
    return events


def generate_timeseries(minutes: int = 60) -> pd.DataFrame:
    """Generate transaction volume time series."""
    now = datetime.now(timezone.utc)
    rows = []
    for m in range(minutes, 0, -1):
        t = now - timedelta(minutes=m)
        base_vol = 800 + 100 * (1 if t.hour in range(9, 21) else 0)
        # Inject anomaly spike
        if m in [15, 30]:
            vol = base_vol * random.uniform(0.1, 0.3)  # Drop
        elif m in [12, 27]:
            vol = base_vol * random.uniform(2.5, 4.0)  # Spike
        else:
            vol = base_vol + random.gauss(0, 30)
        rows.append({
            "time": t,
            "tps": max(0, int(vol)),
            "anomaly_count": random.choices([0, 0, 0, 1, 2], weights=[60, 20, 10, 8, 2])[0],
        })
    return pd.DataFrame(rows)


def generate_pipeline_health() -> pd.DataFrame:
    """Pipeline component health status."""
    return pd.DataFrame([
        {"component": "Kafka Brokers", "status": "HEALTHY", "latency": "2ms", "throughput": "50K events/s"},
        {"component": "PySpark Streaming", "status": "HEALTHY", "latency": "890ms", "throughput": "48K rows/s"},
        {"component": "Delta Lake Writer", "status": "HEALTHY", "latency": "120ms", "throughput": "44K rows/s"},
        {"component": "LLM Explainer", "status": "HEALTHY", "latency": "2.1s", "throughput": "~20 explanations/h"},
        {"component": "Airflow Scheduler", "status": "HEALTHY", "latency": "N/A", "throughput": "4 active DAGs"},
        {"component": "dbt Models", "status": "HEALTHY", "latency": "N/A", "throughput": "Last run: 2h ago"},
        {"component": "MLflow Tracking", "status": "HEALTHY", "latency": "45ms", "throughput": "Active"},
        {"component": "Dead Letter Queue", "status": "WARNING", "latency": "N/A", "throughput": "17 pending"},
    ])


# ── Main Dashboard ─────────────────────────────────────────────────
def main():
    # Header
    st.markdown("""
    # 🚀 StreamSense AI
    ### Real-Time Intelligent Data Pipeline Monitor
    """)

    # Auto-refresh control
    col_r1, col_r2, col_r3 = st.columns([3, 1, 1])
    with col_r1:
        st.caption(f"🔴 LIVE | Last updated: {datetime.now().strftime('%H:%M:%S')} UTC")
    with col_r2:
        auto_refresh = st.toggle("Auto-refresh", value=True)
    with col_r3:
        refresh_rate = st.selectbox("Rate", [5, 10, 30], index=0, label_visibility="collapsed")

    st.divider()

    # ── KPI Row ─────────────────────────────────────────────────────
    metrics = generate_realtime_metrics()
    k1, k2, k3, k4, k5, k6 = st.columns(6)

    with k1:
        st.metric("⚡ Events/sec", f"{metrics['tps']:,}", delta=f"+{random.randint(-30,50)}")
    with k2:
        st.metric("📊 Today's Volume", f"{metrics['total_today']/1_000_000:.2f}M", delta="+2.1%")
    with k3:
        st.metric("⚠️ Anomalies (1h)", metrics['anomaly_count_1h'], delta=f"+{random.randint(0,3)}")
    with k4:
        st.metric("🔧 Auto-Healed", metrics['auto_healed_1h'], delta="0")
    with k5:
        health = metrics['pipeline_health']
        color = "🟢" if health == "HEALTHY" else "🟡"
        st.metric(f"{color} Pipeline", health)
    with k6:
        st.metric("🤖 LLM Latency", f"{random.randint(1800, 2800)}ms", delta="-120ms")

    st.divider()

    # ── Main Content ─────────────────────────────────────────────────
    left_col, right_col = st.columns([3, 2])

    with left_col:
        # Time Series Chart
        st.subheader("📈 Real-Time Transaction Volume")
        df_ts = generate_timeseries(60)

        fig = make_subplots(rows=2, cols=1, shared_xaxes=True,
                            row_heights=[0.7, 0.3], vertical_spacing=0.05)

        fig.add_trace(go.Scatter(
            x=df_ts["time"], y=df_ts["tps"],
            name="Events/sec",
            line=dict(color="#7c6af7", width=2),
            fill="tonexty",
            fillcolor="rgba(124,106,247,0.1)",
        ), row=1, col=1)

        # Mark anomaly spikes
        anomaly_df = df_ts[df_ts["anomaly_count"] > 0]
        fig.add_trace(go.Scatter(
            x=anomaly_df["time"], y=anomaly_df["tps"],
            mode="markers",
            name="Anomaly Detected",
            marker=dict(color="#ff4b4b", size=10, symbol="triangle-up"),
        ), row=1, col=1)

        fig.add_trace(go.Bar(
            x=df_ts["time"], y=df_ts["anomaly_count"],
            name="Anomaly Count",
            marker_color="#ff4b4b",
        ), row=2, col=1)

        fig.update_layout(
            height=350,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(color="white"),
            legend=dict(orientation="h", y=1.02),
            margin=dict(l=0, r=0, t=30, b=0),
        )
        fig.update_xaxes(showgrid=False, gridcolor="#333")
        fig.update_yaxes(showgrid=True, gridcolor="#333")
        st.plotly_chart(fig, use_container_width=True)

        # Pipeline Health Table
        st.subheader("🏗️ Pipeline Component Health")
        health_df = generate_pipeline_health()

        for _, row in health_df.iterrows():
            status_class = "status-healthy" if row["status"] == "HEALTHY" else "status-warning"
            icon = "✅" if row["status"] == "HEALTHY" else "⚠️"
            st.markdown(
                f"{icon} **{row['component']}** — "
                f"<span class='{status_class}'>{row['status']}</span> | "
                f"Latency: `{row['latency']}` | {row['throughput']}",
                unsafe_allow_html=True,
            )

    with right_col:
        # Anomaly Feed with LLM Explanations
        st.subheader("🤖 LLM-Powered Anomaly Feed")

        anomalies = generate_anomaly_feed(6)

        for anomaly in anomalies:
            severity_class = {
                "CRITICAL": "anomaly-critical",
                "HIGH": "anomaly-high",
                "MEDIUM": "anomaly-medium",
            }.get(anomaly["severity"], "anomaly-medium")

            severity_emoji = {
                "CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡"
            }.get(anomaly["severity"], "🟡")

            with st.expander(
                f"{severity_emoji} [{anomaly['severity']}] {anomaly['type']} — {anomaly['timestamp']}",
                expanded=(anomaly["severity"] == "CRITICAL"),
            ):
                st.markdown(f"**{anomaly['description']}**")
                st.caption(f"Confidence: {anomaly['confidence_pct']}% | LLM latency: {anomaly['llm_latency_ms']}ms")

                st.markdown("**🔍 Root Cause (LLM):**")
                st.info(anomaly["root_cause"])

                st.markdown("**💥 Downstream Impact:**")
                for item in anomaly["downstream_impact"]:
                    st.markdown(f"  • `{item}`")

                st.markdown("**✅ Recommended Actions:**")
                for i, action in enumerate(anomaly["recommended_actions"], 1):
                    st.markdown(f"  {i}. {action}")

                if anomaly["auto_healing_eligible"]:
                    if anomaly["healed"]:
                        st.success(f"🔧 Auto-healed: `{anomaly['healing_action']}` executed successfully")
                    else:
                        st.warning(f"⏳ Auto-healing pending: `{anomaly['healing_action']}`")
                else:
                    st.error("🚨 Manual intervention required")

    # ── Bottom Row: ML Metrics + Region Map ──────────────────────────
    st.divider()
    ml_col, geo_col, audit_col = st.columns(3)

    with ml_col:
        st.subheader("🧠 ML Model Performance")
        fig_gauge = go.Figure(go.Indicator(
            mode="gauge+number",
            value=94.2,
            title={"text": "F1 Score (Isolation Forest)"},
            gauge={
                "axis": {"range": [0, 100]},
                "bar": {"color": "#7c6af7"},
                "steps": [
                    {"range": [0, 70], "color": "#ff4b4b"},
                    {"range": [70, 85], "color": "#ffd700"},
                    {"range": [85, 100], "color": "#00c851"},
                ],
                "threshold": {"line": {"color": "white", "width": 2}, "value": 90},
            },
            number={"suffix": "%"},
        ))
        fig_gauge.update_layout(height=220, paper_bgcolor="rgba(0,0,0,0)", font=dict(color="white"), margin=dict(t=50,b=10))
        st.plotly_chart(fig_gauge, use_container_width=True)

        col_a, col_b = st.columns(2)
        with col_a:
            st.metric("Precision", "91.8%")
            st.metric("Recall", "96.7%")
        with col_b:
            st.metric("AUC-ROC", "0.978")
            st.metric("Last Retrain", "2h ago")

    with geo_col:
        st.subheader("🌍 Anomalies by Region")
        regions = ["US-EAST", "US-WEST", "US-CENTRAL", "EU-WEST", "APAC", "LATAM"]
        counts = [random.randint(1, 12) for _ in regions]
        fig_bar = px.bar(
            x=counts, y=regions, orientation='h',
            color=counts,
            color_continuous_scale=["#00c851", "#ffd700", "#ff4b4b"],
            labels={"x": "Anomaly Count", "y": "Region"},
        )
        fig_bar.update_layout(
            height=250,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(color="white"),
            coloraxis_showscale=False,
            margin=dict(l=0, r=0, t=10, b=0),
        )
        fig_bar.update_xaxes(showgrid=True, gridcolor="#333")
        fig_bar.update_yaxes(showgrid=False)
        st.plotly_chart(fig_bar, use_container_width=True)

    with audit_col:
        st.subheader("📋 Auto-Healing Audit (24h)")
        audit_data = pd.DataFrame({
            "Action": ["DLQ_REPROCESS", "PIPELINE_RESTART", "CACHE_INVALIDATE", "DLQ_REPROCESS"],
            "Status": ["✅ SUCCESS", "✅ SUCCESS", "✅ SUCCESS", "✅ SUCCESS"],
            "Records": [1247, 0, 4821, 892],
            "Time": ["08:42", "11:15", "13:58", "16:21"],
        })
        st.dataframe(audit_data, use_container_width=True, hide_index=True)
        st.metric("Total Auto-Healed Today", f"{metrics['auto_healed_1h'] * 4} events", delta="+3 vs yesterday")

    # Auto-refresh
    if auto_refresh:
        time.sleep(refresh_rate)
        st.rerun()


if __name__ == "__main__":
    main()
