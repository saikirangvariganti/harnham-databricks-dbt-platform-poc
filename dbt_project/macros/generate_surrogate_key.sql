-- generate_surrogate_key.sql
-- Deterministic surrogate key using MD5 hash of concatenated columns.
-- Usage: {{ generate_surrogate_key(['user_id', 'event_date']) }}

{% macro generate_surrogate_key(field_list) %}
    MD5(
        CONCAT_WS('|',
            {% for field in field_list %}
                COALESCE(CAST({{ field }} AS STRING), 'NULL')
                {%- if not loop.last %}, {% endif %}
            {% endfor %}
        )
    )
{% endmacro %}
