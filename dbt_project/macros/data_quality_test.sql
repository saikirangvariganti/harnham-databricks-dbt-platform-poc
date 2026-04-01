-- data_quality_test.sql
-- Generic test macros used across all models.
-- These are referenced in schema.yml test definitions.

-- test_not_null_strict: fails if ANY nulls exist (zero-tolerance)
{% test not_null_strict(model, column_name) %}
    SELECT COUNT(*) AS null_count
    FROM {{ model }}
    WHERE {{ column_name }} IS NULL
    HAVING COUNT(*) > 0
{% endtest %}

-- test_no_pii_leakage: ensures masked columns don't contain raw PII patterns
{% test no_pii_leakage(model, column_name, pii_type='EMAIL') %}
    SELECT COUNT(*) AS pii_count
    FROM {{ model }}
    WHERE
        {% if pii_type == 'EMAIL' %}
            {{ column_name }} RLIKE '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        {% elif pii_type == 'PHONE' %}
            {{ column_name }} RLIKE '^\+?[0-9]{10,15}$'
        {% else %}
            FALSE
        {% endif %}
    HAVING COUNT(*) > 0
{% endtest %}

-- test_referential_integrity: checks FK exists in parent table
{% test referential_integrity(model, column_name, to, field) %}
    SELECT child.{{ column_name }}
    FROM {{ model }} child
    LEFT JOIN {{ to }} parent ON child.{{ column_name }} = parent.{{ field }}
    WHERE parent.{{ field }} IS NULL
      AND child.{{ column_name }} IS NOT NULL
{% endtest %}
