-- Business-hours and calendar-hours P50/P90 reply & resolution percentiles by group and priority.
-- Reads directly from sideloaded ticket_metrics (zero reopen reconstruction math).
-- Dialect note: DuckDB/Postgres use PERCENTILE_CONT; BigQuery uses PERCENTILE_CONT(...) OVER().

WITH tickets AS (
    SELECT ticket_id, group_id, priority, is_deleted
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
    WHERE NOT COALESCE(is_deleted, FALSE)
),
metrics AS (
    SELECT *
    FROM read_parquet('./out/ticket_metrics/**/*.parquet', union_by_name = true)
),
groups AS (
    SELECT group_id, name AS group_name
    FROM read_parquet('./out/groups/**/*.parquet', union_by_name = true)
)
SELECT
    COALESCE(g.group_name, 'Unassigned') AS group_name,
    COALESCE(t.priority, 'none') AS priority,
    COUNT(*) AS ticket_count,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY m.reply_time_business_minutes) AS p50_first_reply_bus_min,
    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY m.reply_time_business_minutes) AS p90_first_reply_bus_min,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY m.reply_time_calendar_minutes) AS p50_first_reply_cal_min,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY m.full_resolution_business_minutes) AS p50_full_res_bus_min,
    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY m.full_resolution_business_minutes) AS p90_full_res_bus_min,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY m.full_resolution_calendar_minutes) AS p50_full_res_cal_min
FROM tickets t
JOIN metrics m ON m.ticket_id = t.ticket_id
LEFT JOIN groups g ON g.group_id = t.group_id
GROUP BY 1, 2
ORDER BY ticket_count DESC;
