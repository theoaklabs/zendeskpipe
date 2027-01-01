-- SLA achievement rate, breaches, and in-flight at-risk counts by policy, metric, and group.
-- Run sql/ticket_sla_metrics_view.sql first to create the `ticket_sla_metrics` view.
-- Excludes soft-deleted tickets. Timestamps are stored in UTC (apply AT TIME ZONE for Explore local day boundaries).

WITH tickets AS (
    SELECT ticket_id, group_id, is_deleted
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
    WHERE NOT COALESCE(is_deleted, FALSE)
),
groups AS (
    SELECT group_id, name AS group_name
    FROM read_parquet('./out/groups/**/*.parquet', union_by_name = true)
)
SELECT
    COALESCE(m.sla_policy_title, 'No SLA Policy') AS sla_policy_title,
    m.metric,
    COALESCE(g.group_name, 'Unassigned') AS group_name,
    COUNT(*) AS total_cycles,
    SUM(CASE WHEN m.sla_state = 'achieved' THEN 1 ELSE 0 END) AS achieved_count,
    SUM(CASE WHEN m.sla_state = 'breached_fulfilled' THEN 1 ELSE 0 END) AS breached_fulfilled_count,
    SUM(CASE WHEN m.sla_state = 'breached_in_flight' THEN 1 ELSE 0 END) AS breached_in_flight_count,
    SUM(CASE WHEN m.is_in_flight THEN 1 ELSE 0 END) AS in_flight_count,
    ROUND(
        100.0 * SUM(CASE WHEN m.sla_state = 'achieved' THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN m.sla_state IN ('achieved', 'breached_fulfilled') THEN 1 ELSE 0 END), 0),
        2
    ) AS achievement_pct,
    ROUND(
        AVG(CASE WHEN COALESCE(m.sla_business_hours, TRUE) THEN m.business_minutes ELSE m.calendar_minutes END),
        1
    ) AS avg_elapsed_minutes,
    ROUND(AVG(m.business_minutes), 1) AS avg_business_minutes,
    ROUND(AVG(m.calendar_minutes), 1) AS avg_calendar_minutes,
    ROUND(AVG(COALESCE(m.sla_target_minutes, m.sla_target_seconds / 60.0)), 1) AS avg_target_minutes
FROM ticket_sla_metrics m
JOIN tickets t ON t.ticket_id = m.ticket_id
LEFT JOIN groups g ON g.group_id = t.group_id
GROUP BY 1, 2, 3
ORDER BY total_cycles DESC, sla_policy_title, metric;
