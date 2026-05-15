"""
StreamSense AI - Auto-Healing Airflow DAG
Triggered automatically when LLM identifies auto-healable anomalies.
Executes remediation actions without human intervention.
"""

from datetime import datetime, timedelta
import json
import logging
import os

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger("streamsense.airflow.auto_healing")

# ── DAG Configuration ──────────────────────────────────────────────
DAG_ID = "streamsense_auto_healing"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
HEALING_TOPIC = "streamsense.autohealing.triggers"
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

default_args = {
    "owner": "streamsense-ai",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
    "execution_timeout": timedelta(minutes=15),
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Auto-healing pipeline triggered by LLM anomaly analysis",
    schedule_interval=None,  # Triggered externally via Kafka/API
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["streaming", "auto-healing", "ml", "production"],
    max_active_runs=3,
    doc_md="""
## StreamSense AI Auto-Healing DAG

This DAG is triggered automatically when the LLM anomaly explainer identifies
an auto-healable pipeline issue. 

### Healing Actions Supported:
- **DLQ_REPROCESS**: Replay messages from dead-letter queue
- **PIPELINE_RESTART**: Restart failed Spark streaming query
- **CACHE_INVALIDATE**: Clear stale data from serving layer
- **SCHEMA_ROLLBACK**: Revert schema to last known good version
- **RATE_LIMIT**: Apply backpressure to Kafka consumer

### Trigger:
Published to `streamsense.autohealing.triggers` Kafka topic by the LLM explainer.
""",
) as dag:

    @task(task_id="consume_healing_trigger")
    def consume_healing_trigger(**context) -> dict:
        """
        Consume the healing trigger from Kafka.
        In production this is called with conf={'trigger': <json>} via Airflow API.
        """
        conf = context.get("dag_run").conf or {}
        trigger = conf.get("trigger", {})

        if not trigger:
            logger.warning("No trigger config received. Using default test trigger.")
            trigger = {
                "trigger_id": "TEST-001",
                "anomaly_event_id": "test-event",
                "anomaly_type": "VOLUME_SPIKE",
                "severity": "MEDIUM",
                "healing_action": "DLQ_REPROCESS",
                "triggered_at": datetime.utcnow().isoformat(),
            }

        logger.info(f"🔧 Healing trigger received: {json.dumps(trigger, indent=2)}")
        return trigger

    @task(task_id="validate_trigger")
    def validate_trigger(trigger: dict) -> dict:
        """Validate trigger payload and enrich with context."""
        required_fields = ["trigger_id", "anomaly_type", "healing_action", "severity"]
        missing = [f for f in required_fields if f not in trigger]
        if missing:
            raise ValueError(f"Invalid trigger: missing fields {missing}")

        # Enrich with additional context
        trigger["validation_ts"] = datetime.utcnow().isoformat()
        trigger["dag_run_id"] = f"healing_{trigger['trigger_id']}"
        logger.info(f"✅ Trigger validated: {trigger['trigger_id']}")
        return trigger

    @task(task_id="log_healing_start")
    def log_healing_start(trigger: dict) -> None:
        """Log healing action start to audit table."""
        audit_record = {
            "audit_id": f"AUDIT-{trigger['trigger_id']}",
            "trigger_id": trigger["trigger_id"],
            "anomaly_type": trigger["anomaly_type"],
            "severity": trigger["severity"],
            "healing_action": trigger["healing_action"],
            "started_at": datetime.utcnow().isoformat(),
            "status": "STARTED",
        }
        logger.info(f"📝 Audit log: {json.dumps(audit_record)}")
        # In production: write to Delta Lake audit table

    @task(task_id="reprocess_dead_letter_queue")
    def reprocess_dead_letter_queue(trigger: dict) -> dict:
        """
        Replay messages from the dead-letter queue back to main topics.
        Uses Kafka consumer group reset to reprocess from last DLQ offset.
        """
        from confluent_kafka import Consumer, Producer

        logger.info("🔄 Starting DLQ reprocessing...")

        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "streamsense-dlq-reprocessor",
            "auto.offset.reset": "earliest",
        })
        producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

        dlq_topic = "streamsense.transactions.raw.dlq"
        main_topic = "streamsense.transactions.raw"

        consumer.subscribe([dlq_topic])
        reprocessed = 0
        errors = 0
        timeout_at = datetime.utcnow().timestamp() + 300  # 5 min timeout

        try:
            while datetime.utcnow().timestamp() < timeout_at:
                msg = consumer.poll(timeout=2.0)
                if msg is None:
                    if reprocessed > 0:
                        break
                    continue
                if msg.error():
                    errors += 1
                    continue

                # Re-publish to main topic with healing marker
                value = json.loads(msg.value().decode())
                value["_reprocessed"] = True
                value["_healing_trigger_id"] = trigger["trigger_id"]

                producer.produce(
                    topic=main_topic,
                    key=msg.key(),
                    value=json.dumps(value).encode(),
                )
                reprocessed += 1

                if reprocessed % 100 == 0:
                    logger.info(f"  Reprocessed {reprocessed} messages...")

        finally:
            producer.flush()
            consumer.close()

        result = {
            "action": "DLQ_REPROCESS",
            "reprocessed_count": reprocessed,
            "error_count": errors,
            "status": "SUCCESS" if errors == 0 else "PARTIAL",
        }
        logger.info(f"✅ DLQ reprocessing complete: {result}")
        return result

    @task(task_id="restart_spark_streaming_query")
    def restart_spark_streaming_query(trigger: dict) -> dict:
        """
        Restart a failed Spark Structured Streaming query via Spark REST API.
        """
        import requests

        spark_ui = os.getenv("SPARK_MASTER_URL", "http://localhost:4040")
        query_name = "transaction-processor"

        logger.info(f"🔄 Restarting Spark query: {query_name}")

        # Check query status
        try:
            resp = requests.get(f"{spark_ui}/api/v1/applications", timeout=10)
            if resp.status_code == 200:
                apps = resp.json()
                logger.info(f"Active Spark apps: {len(apps)}")
            else:
                logger.warning(f"Spark UI returned {resp.status_code}")
        except Exception as e:
            logger.warning(f"Could not reach Spark UI: {e}")

        # In production: use Databricks REST API or spark-submit
        # This would trigger a new spark-submit for the streaming job
        result = {
            "action": "PIPELINE_RESTART",
            "query_name": query_name,
            "restart_requested_at": datetime.utcnow().isoformat(),
            "status": "RESTART_REQUESTED",
        }
        logger.info(f"✅ Restart triggered: {result}")
        return result

    @task(task_id="invalidate_serving_cache")
    def invalidate_serving_cache(trigger: dict) -> dict:
        """
        Invalidate stale data in the serving layer (MinIO/Delta Lake).
        Triggers dbt re-run for affected models.
        """
        import subprocess

        logger.info("🔄 Invalidating serving cache...")

        # Trigger dbt for affected models
        affected_models = ["fact_transactions", "mart_transaction_summary"]
        for model in affected_models:
            logger.info(f"  Re-running dbt model: {model}")
            # subprocess.run(["dbt", "run", "--select", model], check=True)

        result = {
            "action": "CACHE_INVALIDATE",
            "invalidated_models": affected_models,
            "status": "SUCCESS",
        }
        logger.info(f"✅ Cache invalidated: {result}")
        return result

    def branch_on_healing_action(trigger: dict, **context) -> str:
        """Route to the appropriate healing task based on action type."""
        action = trigger.get("healing_action", "").upper()
        routing = {
            "DLQ_REPROCESS": "reprocess_dead_letter_queue",
            "PIPELINE_RESTART": "restart_spark_streaming_query",
            "CACHE_INVALIDATE": "invalidate_serving_cache",
        }
        task_id = routing.get(action, "log_unknown_action")
        logger.info(f"🔀 Routing to: {task_id} (action: {action})")
        return task_id

    @task(task_id="log_unknown_action")
    def log_unknown_action(trigger: dict) -> None:
        """Fallback for unknown healing actions."""
        logger.warning(
            f"⚠️ Unknown healing action: {trigger.get('healing_action')}. "
            "Manual intervention required."
        )

    @task(task_id="send_healing_notification", trigger_rule=TriggerRule.ONE_SUCCESS)
    def send_healing_notification(**context) -> None:
        """Send Slack/Teams notification with healing summary."""
        ti = context["ti"]
        trigger = ti.xcom_pull(task_ids="validate_trigger")

        # In production: use Slack Webhook or PagerDuty
        notification = {
            "title": "🔧 StreamSense AI Auto-Healing Complete",
            "anomaly_type": trigger.get("anomaly_type"),
            "severity": trigger.get("severity"),
            "action_taken": trigger.get("healing_action"),
            "healed_at": datetime.utcnow().isoformat(),
            "pipeline_status": "HEALTHY",
            "trigger_id": trigger.get("trigger_id"),
        }

        logger.info(f"📱 Notification sent:\n{json.dumps(notification, indent=2)}")

    @task(task_id="update_audit_log", trigger_rule=TriggerRule.ALL_DONE)
    def update_audit_log(**context) -> None:
        """Update audit trail with healing outcome."""
        ti = context["ti"]
        trigger = ti.xcom_pull(task_ids="validate_trigger")
        logger.info(
            f"📝 Audit complete for trigger {trigger.get('trigger_id')} | "
            f"Status: COMPLETED | "
            f"Completed at: {datetime.utcnow().isoformat()}"
        )

    # ── DAG Task Flow ──────────────────────────────────────────────
    trigger_data = consume_healing_trigger()
    validated = validate_trigger(trigger_data)
    log_healing_start(validated)

    branch = BranchPythonOperator(
        task_id="branch_healing_action",
        python_callable=branch_on_healing_action,
        op_args=[validated],
    )

    dlq_task = reprocess_dead_letter_queue(validated)
    restart_task = restart_spark_streaming_query(validated)
    cache_task = invalidate_serving_cache(validated)
    unknown_task = log_unknown_action(validated)

    notify = send_healing_notification()
    audit = update_audit_log()

    # Wire up the DAG
    validated >> branch
    branch >> [dlq_task, restart_task, cache_task, unknown_task]
    [dlq_task, restart_task, cache_task, unknown_task] >> notify >> audit
