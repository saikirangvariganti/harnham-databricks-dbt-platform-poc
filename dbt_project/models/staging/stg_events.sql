-- stg_events.sql
-- Staging layer for raw Kafka event stream landed in Delta Lake.
-- Casts types, removes duplicates, applies basic validation.

WITH raw AS (
    SELECT *
    FROM {{ source('raw', 'kafka_events') }}
    WHERE _ingest_timestamp >= {{ get_max_updated_at('_ingest_timestamp') }}
),

deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY _ingest_timestamp DESC
        ) AS row_num
    FROM raw
),

cleaned AS (
    SELECT
        event_id,
        user_id,
        event_type,
        CAST(event_timestamp AS TIMESTAMP)  AS event_timestamp,
        properties,
        {{ pii_mask('user_email', 'EMAIL') }}   AS user_email_masked,
        {{ pii_mask('user_ip', 'IP') }}          AS user_ip_masked,
        _ingest_timestamp,
        {{ generate_surrogate_key(['event_id', 'event_type']) }} AS surrogate_key
    FROM deduped
    WHERE row_num = 1
      AND event_id IS NOT NULL
      AND user_id IS NOT NULL
      AND event_type IS NOT NULL
)

SELECT * FROM cleaned
