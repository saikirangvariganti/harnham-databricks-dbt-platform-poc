-- incremental_merge.sql
-- Reusable incremental merge strategy macro.
-- Handles both merge (upsert) and append strategies.
-- Usage: {{ incremental_merge(this, 'event_id', ['event_date']) }}

{% macro incremental_merge(target_relation, unique_key, partition_cols=[]) %}
    {% if is_incremental() %}
        DELETE FROM {{ target_relation }}
        WHERE {{ unique_key }} IN (SELECT {{ unique_key }} FROM {{ this }})
        {% if partition_cols %}
        AND (
            {% for col in partition_cols %}
                {{ col }} IN (SELECT DISTINCT {{ col }} FROM {{ this }})
                {%- if not loop.last %} OR {% endif %}
            {% endfor %}
        )
        {% endif %};
    {% endif %}
{% endmacro %}


-- get_max_updated_at: returns the max updated_at for incremental watermark
{% macro get_max_updated_at(column='updated_at') %}
    {% if is_incremental() %}
        (SELECT MAX({{ column }}) FROM {{ this }})
    {% else %}
        CAST('1900-01-01' AS TIMESTAMP)
    {% endif %}
{% endmacro %}
