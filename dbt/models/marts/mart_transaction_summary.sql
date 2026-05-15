-- StreamSense AI - dbt Gold Mart Model
-- Business-ready transaction summary for BI dashboards and ML feature store

{{ config(
    materialized='incremental',
    unique_key=['region', 'payment_method', 'processing_date', 'hour_bucket'],
    on_schema_change='sync_all_columns',
    incremental_strategy='merge',
    tags=['gold', 'bi-ready', 'ml-features'],
    meta={
        'owner': 'data-engineering',
        'consumers': ['Power BI Dashboard', 'ML Feature Store', 'Executive Reporting'],
        'sla': '99.9%'
    }
) }}

WITH silver_transactions AS (
    SELECT * FROM {{ ref('stg_transactions') }}
    {% if is_incremental() %}
    WHERE processing_date >= DATEADD(day, -1, CURRENT_DATE())
    {% endif %}
),

anomaly_explanations AS (
    SELECT
        event_id,
        anomaly_type,
        severity,
        sla_breach_risk,
        auto_healing_eligible,
        explanation_timestamp
    FROM {{ source('silver', 'anomaly_explanations') }}
    {% if is_incremental() %}
    WHERE explanation_timestamp >= DATEADD(day, -1, CURRENT_TIMESTAMP())
    {% endif %}
),

enriched AS (
    SELECT
        t.*,
        ae.severity            AS llm_severity,
        ae.sla_breach_risk     AS llm_sla_breach_risk,
        ae.auto_healing_eligible
    FROM silver_transactions t
    LEFT JOIN anomaly_explanations ae
        ON t.event_id = ae.event_id
),

mart_aggregated AS (
    SELECT
        processing_date,
        hour_bucket,
        region,
        payment_method,
        transaction_size_bucket,

        -- Volume metrics
        COUNT(*)                                            AS total_transactions,
        COUNT(DISTINCT user_id)                             AS unique_users,
        COUNT(DISTINCT merchant_id)                         AS unique_merchants,

        -- Financial metrics
        SUM(amount)                                         AS total_volume_usd,
        AVG(amount)                                         AS avg_transaction_amount,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) AS median_amount,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY amount) AS p95_amount,
        MAX(amount)                                         AS max_transaction_amount,
        STDDEV(amount)                                      AS stddev_amount,

        -- Status breakdown
        SUM(CASE WHEN status = 'SUCCESS'  THEN 1 ELSE 0 END) AS success_count,
        SUM(CASE WHEN status = 'FAILED'   THEN 1 ELSE 0 END) AS failed_count,
        SUM(CASE WHEN status = 'DECLINED' THEN 1 ELSE 0 END) AS declined_count,
        SUM(CASE WHEN status = 'PENDING'  THEN 1 ELSE 0 END) AS pending_count,
        ROUND(
            100.0 * SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) / COUNT(*),
            2
        )                                                    AS success_rate_pct,

        -- Performance metrics
        AVG(processing_time_ms)                             AS avg_processing_ms,
        PERCENTILE_CONT(0.99) WITHIN GROUP (
            ORDER BY processing_time_ms
        )                                                   AS p99_processing_ms,
        AVG(pipeline_latency_ms)                            AS avg_pipeline_latency_ms,

        -- Anomaly metrics (rule-based)
        SUM(CASE WHEN rule_anomaly_flag THEN 1 ELSE 0 END)  AS rule_anomaly_count,
        ROUND(
            100.0 * SUM(CASE WHEN rule_anomaly_flag THEN 1 ELSE 0 END) / COUNT(*),
            4
        )                                                    AS rule_anomaly_rate_pct,

        -- ML anomaly metrics
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)         AS ml_anomaly_count,
        ROUND(
            100.0 * SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) / COUNT(*),
            4
        )                                                    AS ml_anomaly_rate_pct,

        -- LLM-enhanced anomaly breakdown
        SUM(CASE WHEN llm_severity = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_anomalies,
        SUM(CASE WHEN llm_severity = 'HIGH'     THEN 1 ELSE 0 END) AS high_anomalies,
        SUM(CASE WHEN llm_severity = 'MEDIUM'   THEN 1 ELSE 0 END) AS medium_anomalies,
        SUM(CASE WHEN llm_sla_breach_risk = 'HIGH' THEN 1 ELSE 0 END) AS high_sla_risk_count,

        -- Risk scoring
        AVG(rule_risk_score)                                AS avg_risk_score,
        MAX(rule_risk_score)                                AS max_risk_score,
        SUM(CASE WHEN rule_risk_score >= 3 THEN 1 ELSE 0 END) AS high_risk_count,

        -- Metadata
        CURRENT_TIMESTAMP()                                 AS _dbt_loaded_at,
        '{{ invocation_id }}'                               AS _dbt_invocation_id

    FROM enriched
    GROUP BY 1, 2, 3, 4, 5
)

SELECT * FROM mart_aggregated
