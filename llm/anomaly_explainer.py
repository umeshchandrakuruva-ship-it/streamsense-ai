"""
StreamSense AI - LLM-Powered Anomaly Explainer
THE differentiating feature: uses Claude API to explain detected anomalies
with root cause analysis, impact assessment, and auto-healing recommendations.

Consumes from Kafka anomaly topic → LLM analysis → structured JSON output
→ stored in Delta Lake for dashboard + triggers Airflow auto-healing DAG.
"""

import json
import logging
import os
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Optional

import anthropic
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("streamsense.llm.explainer")

# ── Configuration ──────────────────────────────────────────────────
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ANOMALY_INPUT_TOPIC = "streamsense.anomalies.detected"
EXPLANATION_OUTPUT_TOPIC = "streamsense.anomalies.explained"
HEALING_TRIGGER_TOPIC = "streamsense.autohealing.triggers"

KAFKA_CONSUMER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "streamsense-llm-explainer",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 30000,
}

KAFKA_PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "linger.ms": 100,
}


@dataclass
class AnomalyExplanation:
    """Structured output from LLM analysis."""
    event_id: str
    transaction_id: str
    anomaly_type: str
    severity: str  # LOW | MEDIUM | HIGH | CRITICAL
    confidence_pct: float

    # LLM-generated fields
    root_cause: str
    pattern_match: str  # Historical pattern this resembles
    downstream_impact: list[str]  # List of affected systems/datasets
    recommended_actions: list[str]
    estimated_affected_records: int
    sla_breach_risk: str  # LOW | MEDIUM | HIGH
    auto_healing_eligible: bool
    auto_healing_action: Optional[str]

    # Metadata
    llm_model: str
    explanation_latency_ms: float
    explanation_timestamp: str


# ── LLM Prompt Engineering ─────────────────────────────────────────
SYSTEM_PROMPT = """You are StreamSense AI's anomaly analysis engine — an expert data 
engineering assistant specializing in real-time transaction and logistics pipeline 
anomaly detection.

When given an anomaly event, you analyze it and return ONLY a valid JSON object with 
this exact structure (no markdown, no explanation, just JSON):

{
  "root_cause": "Clear, technical explanation of why this anomaly occurred",
  "pattern_match": "Historical pattern or incident this resembles (be specific)",
  "downstream_impact": ["List", "of", "affected", "downstream", "systems", "or", "datasets"],
  "recommended_actions": ["Ordered", "list", "of", "remediation", "steps"],
  "estimated_affected_records": <integer>,
  "sla_breach_risk": "LOW|MEDIUM|HIGH",
  "severity": "LOW|MEDIUM|HIGH|CRITICAL",
  "auto_healing_eligible": <boolean>,
  "auto_healing_action": "Specific action to auto-heal, or null if not eligible"
}

Context about the system:
- This is a real-time transaction processing pipeline for an e-commerce/logistics platform
- Downstream systems: Power BI dashboards, dbt models (fact_transactions, dim_users), 
  ML feature store, and SLA reporting
- SLA requirement: 99.9% pipeline uptime, <10 second end-to-end latency
- Auto-healing is eligible for: volume anomalies, geo issues, timeout anomalies
- Auto-healing is NOT eligible for: security breaches, data corruption, schema changes
"""

def build_anomaly_prompt(anomaly: dict, historical_context: list[dict] = None) -> str:
    """Build a rich, context-aware prompt for the LLM."""
    ctx = ""
    if historical_context:
        ctx = f"\n\nRecent anomaly history (last 1 hour):\n{json.dumps(historical_context[-3:], indent=2)}"

    return f"""Analyze this real-time pipeline anomaly:

Anomaly Event:
{json.dumps(anomaly, indent=2)}

Current system state:
- Active streaming queries: 4 (transactions, logistics, aggregations, dead-letter)
- Last known healthy checkpoint: {datetime.now(timezone.utc).isoformat()}
- Active Airflow DAGs: streaming_pipeline, model_retraining, data_quality_check
- Recent dbt run status: SUCCESS (2 hours ago)
- Power BI dashboard last refresh: 45 minutes ago
{ctx}

Analyze the anomaly and return the JSON response."""


# ── Historical Context Store ───────────────────────────────────────
class AnomalyContextStore:
    """
    In-memory sliding window of recent anomalies for context injection.
    In production, this would be backed by Redis or DynamoDB.
    """

    def __init__(self, window_size: int = 20):
        self.window_size = window_size
        self._store: list[dict] = []

    def add(self, anomaly: dict) -> None:
        self._store.append({
            "timestamp": anomaly.get("event_timestamp"),
            "type": anomaly.get("anomaly_type"),
            "region": anomaly.get("region"),
            "amount": anomaly.get("amount"),
        })
        if len(self._store) > self.window_size:
            self._store.pop(0)

    def get_recent(self, n: int = 5) -> list[dict]:
        return self._store[-n:]

    def get_anomaly_rate(self) -> float:
        """Rate of anomalies in the current window."""
        return len(self._store) / self.window_size if self._store else 0.0


# ── LLM Explainer ─────────────────────────────────────────────────
class AnomalyExplainer:
    """
    Main LLM-powered anomaly explanation engine.
    Implements exponential backoff for API resilience.
    """

    def __init__(self):
        self.client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
        self.context_store = AnomalyContextStore()
        self.consumer = Consumer(KAFKA_CONSUMER_CONFIG)
        self.producer = Producer(KAFKA_PRODUCER_CONFIG)
        self._request_count = 0
        self._error_count = 0

    def explain_anomaly(
        self,
        anomaly: dict,
        max_retries: int = 3,
    ) -> Optional[AnomalyExplanation]:
        """
        Call Claude API to generate structured anomaly explanation.
        
        Args:
            anomaly: Raw anomaly event from Kafka
            max_retries: Number of API retry attempts
            
        Returns:
            AnomalyExplanation dataclass or None on failure
        """
        start_ts = time.time()
        historical = self.context_store.get_recent()
        prompt = build_anomaly_prompt(anomaly, historical)

        for attempt in range(max_retries):
            try:
                response = self.client.messages.create(
                    model="claude-sonnet-4-20250514",
                    max_tokens=1000,
                    system=SYSTEM_PROMPT,
                    messages=[{"role": "user", "content": prompt}],
                )

                # Parse JSON response
                raw_text = response.content[0].text.strip()
                llm_data = json.loads(raw_text)

                latency_ms = (time.time() - start_ts) * 1000
                self._request_count += 1

                # Determine severity from amount + anomaly type
                severity = llm_data.get("severity", "MEDIUM")
                amount = float(anomaly.get("amount", 0))
                if amount > 100000:
                    severity = "CRITICAL"

                explanation = AnomalyExplanation(
                    event_id=anomaly.get("event_id", ""),
                    transaction_id=anomaly.get("transaction_id", ""),
                    anomaly_type=anomaly.get("anomaly_type", "UNKNOWN"),
                    severity=severity,
                    confidence_pct=min(100.0, float(anomaly.get("anomaly_confidence", 0.8)) * 100),
                    root_cause=llm_data["root_cause"],
                    pattern_match=llm_data["pattern_match"],
                    downstream_impact=llm_data["downstream_impact"],
                    recommended_actions=llm_data["recommended_actions"],
                    estimated_affected_records=int(llm_data.get("estimated_affected_records", 0)),
                    sla_breach_risk=llm_data["sla_breach_risk"],
                    auto_healing_eligible=bool(llm_data.get("auto_healing_eligible", False)),
                    auto_healing_action=llm_data.get("auto_healing_action"),
                    llm_model="claude-sonnet-4-20250514",
                    explanation_latency_ms=round(latency_ms, 2),
                    explanation_timestamp=datetime.now(timezone.utc).isoformat(),
                )

                logger.info(
                    f"✅ Explained anomaly {anomaly.get('event_id', '')[:8]}... | "
                    f"Type: {explanation.anomaly_type} | "
                    f"Severity: {explanation.severity} | "
                    f"Latency: {latency_ms:.0f}ms"
                )
                return explanation

            except json.JSONDecodeError as e:
                logger.warning(f"LLM returned invalid JSON (attempt {attempt+1}): {e}")
                time.sleep(2 ** attempt)
            except anthropic.APIError as e:
                logger.error(f"Anthropic API error (attempt {attempt+1}): {e}")
                time.sleep(2 ** attempt)
            except Exception as e:
                logger.error(f"Unexpected error (attempt {attempt+1}): {e}")
                self._error_count += 1
                break

        return None

    def publish_explanation(self, explanation: AnomalyExplanation) -> None:
        """Publish explanation to Kafka for downstream consumers."""
        payload = json.dumps(asdict(explanation)).encode()
        self.producer.produce(
            topic=EXPLANATION_OUTPUT_TOPIC,
            key=explanation.event_id.encode(),
            value=payload,
        )

        # If auto-healing eligible, also publish to healing topic
        if explanation.auto_healing_eligible and explanation.auto_healing_action:
            healing_trigger = {
                "trigger_id": f"HEAL-{explanation.event_id[:8]}",
                "anomaly_event_id": explanation.event_id,
                "anomaly_type": explanation.anomaly_type,
                "severity": explanation.severity,
                "healing_action": explanation.auto_healing_action,
                "triggered_at": datetime.now(timezone.utc).isoformat(),
                "airflow_dag_id": "streamsense_auto_healing",
            }
            self.producer.produce(
                topic=HEALING_TRIGGER_TOPIC,
                key=explanation.event_id.encode(),
                value=json.dumps(healing_trigger).encode(),
            )
            logger.info(f"🔧 Auto-healing trigger published: {healing_trigger['healing_action']}")

        self.producer.flush()

    def run(self) -> None:
        """Main consumer loop."""
        self.consumer.subscribe([ANOMALY_INPUT_TOPIC])
        logger.info(f"🚀 LLM Explainer started | Subscribed to: {ANOMALY_INPUT_TOPIC}")
        logger.info(f"📤 Publishing to: {EXPLANATION_OUTPUT_TOPIC}")

        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

                try:
                    anomaly = json.loads(msg.value().decode())
                    self.context_store.add(anomaly)

                    explanation = self.explain_anomaly(anomaly)
                    if explanation:
                        self.publish_explanation(explanation)

                    self.consumer.commit(asynchronous=False)

                    # Metrics every 50 messages
                    if self._request_count % 50 == 0:
                        logger.info(
                            f"📊 Explainer stats | "
                            f"Processed: {self._request_count} | "
                            f"Errors: {self._error_count} | "
                            f"Anomaly rate: {self.context_store.get_anomaly_rate():.1%}"
                        )

                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse anomaly message: {e}")
                    self.consumer.commit(asynchronous=False)

        except KeyboardInterrupt:
            logger.info("LLM Explainer shutting down...")
        finally:
            self.consumer.close()
            logger.info(
                f"✅ LLM Explainer stopped | "
                f"Total processed: {self._request_count} | "
                f"Total errors: {self._error_count}"
            )


if __name__ == "__main__":
    if not ANTHROPIC_API_KEY:
        raise ValueError("ANTHROPIC_API_KEY environment variable is required")

    explainer = AnomalyExplainer()
    explainer.run()
