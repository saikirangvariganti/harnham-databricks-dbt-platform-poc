-- dim_users.sql
-- SCD Type 2 user dimension — reads from dbt snapshot.
-- Only includes current (active) rows from the snapshot.

WITH snapshot AS (
    SELECT * FROM {{ ref('user_snapshot') }}
    WHERE dbt_valid_to IS NULL   -- current record only
),

enriched AS (
    SELECT
        {{ generate_surrogate_key(['user_id', 'dbt_updated_at']) }} AS dim_user_key,
        user_id,
        email_masked,
        phone_masked,
        full_name_masked,
        country_code,
        user_tier,
        gdpr_consent_given,
        created_at,
        dbt_valid_from                         AS effective_from,
        COALESCE(dbt_valid_to, '9999-12-31')   AS effective_to,
        dbt_valid_to IS NULL                   AS is_current
    FROM snapshot
)

SELECT * FROM enriched
