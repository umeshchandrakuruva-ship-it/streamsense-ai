-- StreamSense AI - dbt Staging Model
-- Cleans and standardizes raw transaction events from Delta Lake Bronze layer

{{ config(
    materialized='incremental',
    unique_key='event_id',
    on_schema_change='sync_all_columns',
    incremental_strategy='merge',
    tags=['streaming', 'bronze-to-silver'],
    meta={
        'owner': 'data-engineering',
        'sla': '99.9%',
        'refresh_cadence': 'real-time (micro-batch)'
    }
) }}

WITH raw_transactions AS (
    SELECT
        event_id,
        transaction_id,
        user_id,
        merchant_id,
        merchant_name,
        amount,
        currency,
        payment_method,
        region,
        device_type,
        status,
        processing_time_ms,
        is_anomaly,
        anomaly_type,
        rule_anomaly_flag,
        amount_log,
        is_weekend,
        hour_of_day,
        hour_sin,
        hour_cos,
        is_high_value,
        status_failed,
        processing_time_category,
        pipeline_latency_ms,
        event_timestamp,
        processing_date,
        processing_hour,
        schema_version,
        kafka_timestamp,
        partition AS kafka_partition,
        offset AS kafka_offset
    FROM {{ source('bronze', 'transactions') }}
    WHERE is_valid = true
    {% if is_incremental() %}
        AND event_timestamp > (SELECT MAX(event_timestamp) FROM {{ this }})
    {% endif %}
),

cleaned AS (
    SELECT
        *,
        -- Standardize nulls
        COALESCE(anomaly_type, 'NONE')           AS anomaly_type_clean,
        COALESCE(currency, 'USD')                AS currency_clean,

        -- Business logic: classify transaction size
        CASE
            WHEN amount < 10      THEN 'MICRO'
            WHEN amount < 100     THEN 'SMALL'
            WHEN amount < 1000    THEN 'MEDIUM'
            WHEN amount < 10000   THEN 'LARGE'
            ELSE                       'ENTERPRISE'
        END AS transaction_size_bucket,

        -- Fraud risk score (rule-based, complements ML score)
        CASE
            WHEN amount > 50000                      THEN 3
            WHEN payment_method = 'CRYPTO'           THEN 2
            WHEN status = 'DECLINED'                 THEN 2
            WHEN processing_time_ms > 10000          THEN 1
            WHEN device_type = 'API'
                 AND amount > 5000                   THEN 2
            ELSE 0
        END AS rule_risk_score,

        -- Derived time features
        EXTRACT(DAYOFWEEK FROM event_timestamp)   AS day_of_week,
        EXTRACT(MONTH FROM event_timestamp)       AS month_num,
        EXTRACT(QUARTER FROM event_timestamp)     AS quarter_num,
        TO_CHAR(event_timestamp, 'HH24')          AS hour_bucket,

        -- Data lineage
        CURRENT_TIMESTAMP()                       AS _dbt_loaded_at,
        '{{ invocation_id }}'                     AS _dbt_invocation_id

    FROM raw_transactions
    WHERE
        -- Data quality gates
        event_id IS NOT NULL
        AND amount > 0
        AND user_id IS NOT NULL
        AND event_timestamp IS NOT NULL
        -- Deduplication via unique_key merge
)

SELECT * FROM cleaned
