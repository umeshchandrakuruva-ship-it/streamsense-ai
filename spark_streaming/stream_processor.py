"""
StreamSense AI - PySpark Structured Streaming Processor
Core engine: Kafka ingestion → Feature engineering → ML scoring → Delta Lake writes
"""

import json
import logging
import os
from datetime import datetime
from typing import Optional

import mlflow
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    BooleanType,
    LongType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("streamsense.spark")

# ── Configuration ──────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "streamsense")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "streamsense123")
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")

DELTA_BASE = "s3a://streamsense-curated"
CHECKPOINT_BASE = "s3a://streamsense-raw/checkpoints"

# ── Kafka Topics ───────────────────────────────────────────────────
TRANSACTION_TOPIC = "streamsense.transactions.raw"
LOGISTICS_TOPIC = "streamsense.logistics.raw"
ANOMALY_OUTPUT_TOPIC = "streamsense.anomalies.detected"

# ── Schema Definitions ─────────────────────────────────────────────
TRANSACTION_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("ingestion_ts", LongType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("region", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("processing_time_ms", IntegerType(), True),
    StructField("is_anomaly", BooleanType(), True),
    StructField("anomaly_type", StringType(), True),
    StructField("schema_version", StringType(), True),
])

LOGISTICS_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("ingestion_ts", LongType(), True),
    StructField("tracking_number", StringType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("carrier", StringType(), True),
    StructField("status", StringType(), True),
    StructField("weight_lbs", DoubleType(), True),
    StructField("delay_minutes", IntegerType(), True),
    StructField("scan_lat", DoubleType(), True),
    StructField("scan_lon", DoubleType(), True),
    StructField("is_anomaly", BooleanType(), True),
    StructField("anomaly_type", StringType(), True),
    StructField("schema_version", StringType(), True),
])


def build_spark_session() -> SparkSession:
    """Build a production-configured SparkSession with Delta Lake + S3."""
    builder = (
        SparkSession.builder.appName("StreamSenseAI-StreamProcessor")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3 / MinIO configuration
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Streaming optimization
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_BASE)
        # Performance tuning
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_kafka_stream(spark: SparkSession, topic: str) -> DataFrame:
    """
    Read a Kafka topic as a Structured Streaming DataFrame.
    
    Key configs:
    - startingOffsets: 'latest' for production, 'earliest' for replay
    - failOnDataLoss: False for graceful handling of Kafka retention expiry
    - maxOffsetsPerTrigger: Rate limiting to prevent Spark overwhelm
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 10000)
        .option("kafka.session.timeout.ms", "30000")
        .option("kafka.heartbeat.interval.ms", "10000")
        .load()
    )


def parse_transactions(raw_df: DataFrame) -> DataFrame:
    """Parse raw Kafka bytes → structured transaction DataFrame."""
    return (
        raw_df.select(
            F.col("key").cast(StringType()).alias("kafka_key"),
            F.from_json(F.col("value").cast(StringType()), TRANSACTION_SCHEMA).alias("data"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select(
            "kafka_key",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "data.*",
        )
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("processing_date", F.to_date("event_timestamp"))
        .withColumn("processing_hour", F.hour("event_timestamp"))
        .withColumn(
            "pipeline_latency_ms",
            (F.unix_timestamp() * 1000 - F.col("ingestion_ts")).cast(LongType()),
        )
        # Data quality: filter invalid records to dead-letter
        .withColumn(
            "is_valid",
            F.col("event_id").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") > 0),
        )
    )


def engineer_features(df: DataFrame) -> DataFrame:
    """
    Real-time feature engineering for ML anomaly scoring.
    
    Features engineered:
    - amount_log: Log-transformed amount (handles skewness)
    - amount_z_approx: Approximate z-score using watermark window
    - is_weekend: Weekend transaction flag
    - hour_of_day: Cyclical time encoding
    - processing_time_category: Categorical processing speed
    """
    return (
        df.withColumn("amount_log", F.log1p("amount"))
        .withColumn("is_weekend", (F.dayofweek("event_timestamp").isin([1, 7])).cast(IntegerType()))
        .withColumn("hour_of_day", F.hour("event_timestamp"))
        .withColumn(
            "hour_sin",
            F.sin(F.col("hour_of_day") * F.lit(2 * 3.14159 / 24)),
        )
        .withColumn(
            "hour_cos",
            F.cos(F.col("hour_of_day") * F.lit(2 * 3.14159 / 24)),
        )
        .withColumn(
            "processing_time_category",
            F.when(F.col("processing_time_ms") < 200, "FAST")
            .when(F.col("processing_time_ms") < 1000, "NORMAL")
            .when(F.col("processing_time_ms") < 5000, "SLOW")
            .otherwise("TIMEOUT"),
        )
        .withColumn(
            "is_high_value",
            (F.col("amount") > 10000).cast(IntegerType()),
        )
        .withColumn(
            "status_failed",
            F.col("status").isin(["FAILED", "DECLINED"]).cast(IntegerType()),
        )
        # Rule-based pre-screening (fast path before ML)
        .withColumn(
            "rule_anomaly_flag",
            (F.col("amount") > 50000)
            | (F.col("amount") < 0.10)
            | (F.col("processing_time_ms") > 30000)
            | F.col("region").startswith("UNKNOWN"),
        )
    )


def apply_windowed_aggregations(df: DataFrame) -> DataFrame:
    """
    Compute rolling window statistics for drift detection.
    Uses Spark Structured Streaming watermarking.
    """
    return (
        df.withWatermark("event_timestamp", "2 minutes")
        .groupBy(
            F.window("event_timestamp", "5 minutes", "1 minute"),
            "region",
            "payment_method",
        )
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.stddev("amount").alias("stddev_amount"),
            F.max("amount").alias("max_amount"),
            F.min("amount").alias("min_amount"),
            F.sum("status_failed").alias("failed_count"),
            F.avg("processing_time_ms").alias("avg_processing_ms"),
            F.sum("rule_anomaly_flag").alias("rule_anomaly_count"),
        )
        .withColumn(
            "failure_rate",
            F.col("failed_count") / F.col("txn_count"),
        )
        .withColumn(
            "anomaly_rate",
            F.col("rule_anomaly_count") / F.col("txn_count"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )


def write_to_delta(
    df: DataFrame,
    path: str,
    checkpoint_path: str,
    trigger_interval: str = "30 seconds",
    partition_cols: Optional[list] = None,
    output_mode: str = "append",
) -> None:
    """
    Write streaming DataFrame to Delta Lake with production settings.
    
    Uses append mode for raw/events, complete for aggregations.
    """
    writer = (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(processingTime=trigger_interval)
        .outputMode(output_mode)
    )

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    query = writer.start(path)
    logger.info(f"✅ Delta write stream started: {path}")
    return query


def write_anomalies_to_kafka(df: DataFrame, topic: str) -> None:
    """
    Write detected anomalies back to Kafka for downstream consumers
    (auto-healer, alerting, LLM explainer).
    """
    anomaly_df = (
        df.filter(F.col("rule_anomaly_flag") == True)
        .select(
            F.col("event_id").alias("key"),
            F.to_json(
                F.struct(
                    "event_id",
                    "transaction_id",
                    "user_id",
                    "amount",
                    "region",
                    "anomaly_type",
                    "rule_anomaly_flag",
                    "event_timestamp",
                    "processing_date",
                )
            ).alias("value"),
        )
    )

    query = (
        anomaly_df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/anomaly-kafka")
        .trigger(processingTime="10 seconds")
        .start()
    )
    logger.info(f"✅ Anomaly Kafka stream started: {topic}")
    return query


def log_streaming_metrics(spark: SparkSession) -> None:
    """Log active streaming query metrics to MLflow."""
    mlflow.set_tracking_uri(MLFLOW_URI)
    for query in spark.streams.active:
        progress = query.lastProgress
        if progress:
            with mlflow.start_run(run_name=f"streaming_{query.name}", nested=True):
                mlflow.log_metrics({
                    "input_rows_per_second": progress.get("inputRowsPerSecond", 0),
                    "processed_rows_per_second": progress.get("processedRowsPerSecond", 0),
                    "batch_duration_ms": progress.get("durationMs", {}).get("triggerExecution", 0),
                })


def main():
    """Main streaming pipeline entry point."""
    logger.info("🚀 StreamSense AI - PySpark Streaming Processor starting...")

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    mlflow.set_tracking_uri(MLFLOW_URI)

    # ── Transactions Pipeline ──────────────────────────────────────
    raw_txn = read_kafka_stream(spark, TRANSACTION_TOPIC)
    parsed_txn = parse_transactions(raw_txn)
    featured_txn = engineer_features(parsed_txn)
    windowed_agg = apply_windowed_aggregations(featured_txn)

    # Write raw parsed events to Delta (Bronze layer)
    q1 = write_to_delta(
        df=featured_txn.filter(F.col("is_valid")),
        path=f"{DELTA_BASE}/transactions/bronze",
        checkpoint_path=f"{CHECKPOINT_BASE}/transactions-bronze",
        partition_cols=["processing_date", "region"],
    )

    # Write windowed aggregations to Delta (Silver layer)
    q2 = write_to_delta(
        df=windowed_agg,
        path=f"{DELTA_BASE}/transactions/silver_agg",
        checkpoint_path=f"{CHECKPOINT_BASE}/transactions-silver-agg",
        trigger_interval="1 minute",
        output_mode="append",
    )

    # Write dead-letter queue (invalid records)
    q3 = write_to_delta(
        df=featured_txn.filter(F.col("is_valid") == False),
        path=f"{DELTA_BASE}/transactions/dead_letter",
        checkpoint_path=f"{CHECKPOINT_BASE}/transactions-dlq",
    )

    # Write anomalies to Kafka for LLM explainer
    q4 = write_anomalies_to_kafka(featured_txn, ANOMALY_OUTPUT_TOPIC)

    logger.info("✅ All streaming queries started:")
    for q in spark.streams.active:
        logger.info(f"  → {q.name or q.id} | status: {q.status}")

    # Await termination
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
