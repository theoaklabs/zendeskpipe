-- Reopen rate, backlog aging buckets, and LAG()-derived status transitions from ticket_field_history.
-- Note: Zendesk incremental/ticket_events does not guarantee API previous_value,
-- so transitions are derived deterministically with SQL LAG().
-- Dialect portability (this template uses DuckDB syntax):
--   Postgres:  EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - t.created_at)) / 3600.0 and CAST(COUNT(*) AS DOUBLE PRECISION)
--   BigQuery:  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), t.created_at, HOUR), CAST(COUNT(*) AS STRING), and CAST(COUNT(*) AS FLOAT64)
--   Snowflake: DATEDIFF('hour', t.created_at, CURRENT_TIMESTAMP())

WITH tickets AS (
    SELECT ticket_id, status, created_at, is_deleted
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
    WHERE NOT COALESCE(is_deleted, FALSE)
),
metrics AS (
    SELECT ticket_id, reopens, replies
    FROM read_parquet('./out/ticket_metrics/**/*.parquet', union_by_name = true)
),
backlog AS (
    SELECT
        t.ticket_id,
        t.status,
        DATE_DIFF('hour', t.created_at, CURRENT_TIMESTAMP) AS age_hours
    FROM tickets t
    WHERE t.status IN ('new', 'open', 'pending', 'hold')
),
status_transitions AS (
    SELECT
        ticket_id,
        event_type,
        LAG(new_value) OVER (
            PARTITION BY ticket_id, field_name
            ORDER BY created_at ASC, ticket_event_id ASC, child_event_id ASC
        ) AS previous_value,
        new_value,
        created_at
    FROM read_parquet('./out/ticket_field_history/**/*.parquet', union_by_name = true)
    WHERE field_name = 'status'
      AND ticket_id IN (SELECT ticket_id FROM tickets)
)
SELECT
    'reopen_summary' AS section,
    CAST(COUNT(*) AS VARCHAR) AS bucket,
    ROUND(100.0 * SUM(CASE WHEN COALESCE(m.reopens, 0) > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS metric_value,
    ROUND(AVG(COALESCE(m.replies, 0)), 2) AS secondary_value
FROM tickets t
LEFT JOIN metrics m ON m.ticket_id = t.ticket_id
UNION ALL
SELECT
    'backlog_aging' AS section,
    CASE
        WHEN age_hours IS NULL THEN '00_unknown'
        WHEN age_hours < 24 THEN '01_<24h'
        WHEN age_hours < 72 THEN '02_1-3d'
        WHEN age_hours < 168 THEN '03_3-7d'
        WHEN age_hours < 720 THEN '04_7-30d'
        ELSE '05_30d+'
    END AS bucket,
    CAST(COUNT(*) AS DOUBLE) AS metric_value,
    NULL AS secondary_value
FROM backlog
GROUP BY 1, 2
UNION ALL
SELECT
    'status_transitions' AS section,
    COALESCE(
        previous_value,
        CASE WHEN event_type = 'Create' THEN '(created)' ELSE '(prior)' END
    ) || ' -> ' || COALESCE(new_value, '(null)') AS bucket,
    CAST(COUNT(*) AS DOUBLE) AS metric_value,
    NULL AS secondary_value
FROM status_transitions
GROUP BY 1, 2
ORDER BY section, bucket;
