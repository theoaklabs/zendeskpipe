-- CSAT % (good / (good + bad)) and response rate by group and organization.
-- Excludes soft-deleted tickets and excludes 'unoffered' rows from total_surveys/response_rate_pct.
-- Works cleanly on 0-row satisfaction_ratings Parquet output (returns 0 rows).
-- Note: filename retained for backwards compatibility; groups by group_name and org_name.

WITH ratings AS (
    SELECT *
    FROM read_parquet('./out/satisfaction_ratings/**/*.parquet', union_by_name = true)
    WHERE score IN ('good', 'bad', 'offered')
),
all_tickets AS (
    SELECT ticket_id, group_id, organization_id, is_deleted
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
),
groups AS (
    SELECT group_id, name AS group_name
    FROM read_parquet('./out/groups/**/*.parquet', union_by_name = true)
),
orgs AS (
    SELECT organization_id, name AS org_name
    FROM read_parquet('./out/organizations/**/*.parquet', union_by_name = true)
)
SELECT
    COALESCE(g.group_name, 'Unassigned') AS group_name,
    COALESCE(o.org_name, 'No Organization') AS org_name,
    COUNT(*) AS total_surveys,
    SUM(CASE WHEN r.score = 'good' THEN 1 ELSE 0 END) AS good_count,
    SUM(CASE WHEN r.score = 'bad' THEN 1 ELSE 0 END) AS bad_count,
    SUM(CASE WHEN r.score = 'offered' THEN 1 ELSE 0 END) AS offered_unanswered_count,
    ROUND(
        100.0 * SUM(CASE WHEN r.score = 'good' THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN r.score IN ('good', 'bad') THEN 1 ELSE 0 END), 0),
        2
    ) AS csat_pct,
    ROUND(
        100.0 * SUM(CASE WHEN r.score IN ('good', 'bad') THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN r.score IN ('good', 'bad', 'offered') THEN 1 ELSE 0 END), 0),
        2
    ) AS response_rate_pct
FROM ratings r
LEFT JOIN all_tickets t ON t.ticket_id = r.ticket_id
LEFT JOIN groups g ON g.group_id = COALESCE(r.group_id, t.group_id)
LEFT JOIN orgs o ON o.organization_id = t.organization_id
WHERE NOT COALESCE(t.is_deleted, FALSE)
GROUP BY 1, 2
ORDER BY total_surveys DESC;
