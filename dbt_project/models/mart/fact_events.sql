-- fact_events.sql
-- Incremental event fact table — merge strategy on event_id.
-- Joins to dim_users for user context.

{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='merge',
        partition_by={'field': 'event_date', 'data_type': 'date'},
        cluster_by=['event_type', 'user_id']
    )
}}

WITH staged AS (
    SELECT * FROM {{ ref('stg_events') }}
    {% if is_incremental() %}
    WHERE _ingest_timestamp > {{ get_max_updated_at('_ingest_timestamp') }}
    {% endif %}
),

enriched AS (
    SELECT
        s.event_id,
        s.surrogate_key,
        s.user_id,
        u.dim_user_key,
        u.user_tier,
        u.country_code,
        s.event_type,
        s.event_timestamp,
        DATE(s.event_timestamp)                AS event_date,
        s.properties,
        s.user_email_masked,
        s.user_ip_masked,
        s._ingest_timestamp,
        CURRENT_TIMESTAMP()                    AS dbt_updated_at
    FROM staged s
    LEFT JOIN {{ ref('dim_users') }} u
        ON s.user_id = u.user_id AND u.is_current = TRUE
)

SELECT * FROM enriched
