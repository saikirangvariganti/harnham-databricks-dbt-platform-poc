-- user_snapshot.sql
-- SCD Type 2 snapshot for user dimension.
-- Tracks changes to user_tier, gdpr_consent_given, country_code.

{% snapshot user_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='user_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

SELECT * FROM {{ ref('stg_users') }}

{% endsnapshot %}
