-- pii_mask.sql
-- Reusable PII masking macro — applied across 30+ models.
-- Masks PII columns based on the current role/environment.
-- Usage: {{ pii_mask('email') }}, {{ pii_mask('phone', 'PHONE') }}

{% macro pii_mask(column_name, pii_type='EMAIL') %}
    {% if target.name == 'prod' %}
        CASE
            WHEN '{{ pii_type }}' = 'EMAIL'
                THEN CONCAT(LEFT({{ column_name }}, 2), '***@***.***')
            WHEN '{{ pii_type }}' = 'PHONE'
                THEN CONCAT('***', RIGHT({{ column_name }}, 4))
            WHEN '{{ pii_type }}' = 'NAME'
                THEN CONCAT(LEFT({{ column_name }}, 1), '***')
            WHEN '{{ pii_type }}' = 'IP'
                THEN REGEXP_REPLACE({{ column_name }}, r'\d+$', '***')
            ELSE '***REDACTED***'
        END
    {% else %}
        {{ column_name }}
    {% endif %}
{% endmacro %}


-- gdpr_eligible: marks rows for GDPR right-to-erasure
-- Usage: {{ gdpr_eligible('user_id', ref('gdpr_deletion_requests')) }}
{% macro gdpr_eligible(user_id_col, deletion_ref) %}
    CASE
        WHEN {{ user_id_col }} IN (SELECT user_id FROM {{ deletion_ref }})
        THEN TRUE
        ELSE FALSE
    END
{% endmacro %}
