-- assert_no_pii_in_mart.sql
-- Singular test: ensures no raw PII patterns exist in mart layer.
-- Fails if any email pattern found in user_email_masked column.

SELECT COUNT(*) AS pii_leak_count
FROM {{ ref('fact_events') }}
WHERE
    user_email_masked RLIKE '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    OR user_ip_masked RLIKE '^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$'
HAVING COUNT(*) > 0
