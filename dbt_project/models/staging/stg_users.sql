-- stg_users.sql
-- Staging layer for user dimension (SCD Type 2 source).
-- Applies PII masking and data quality checks before snapshot.

WITH source AS (
    SELECT * FROM {{ source('raw', 'users') }}
),

masked AS (
    SELECT
        user_id,
        {{ pii_mask('email', 'EMAIL') }}        AS email_masked,
        {{ pii_mask('phone_number', 'PHONE') }} AS phone_masked,
        {{ pii_mask('full_name', 'NAME') }}     AS full_name_masked,
        country_code,
        user_tier,
        gdpr_consent_given,
        CAST(created_at AS TIMESTAMP)           AS created_at,
        CAST(updated_at AS TIMESTAMP)           AS updated_at
    FROM source
    WHERE user_id IS NOT NULL
)

SELECT * FROM masked
