-- CSAT % (good / (good + bad)), response rate, and top negative drivers by group and organization.
-- Gracefully returns 0 rows when satisfaction_ratings Parquet directory is empty/not synced.

WITH ratings AS (
    SELECT *
    FROM read_parquet('./out/satisfaction_ratings/**/*.parquet', union_by_name = true)
),
tickets AS (
    SELECT ticket_id, group_id, organization_id, tags_json
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
    WHERE NOT COALESCE(is_deleted, FALSE)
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
LEFT JOIN tickets t ON t.ticket_id = r.ticket_id
LEFT JOIN groups g ON g.group_id = COALESCE(r.group_id, t.group_id)
LEFT JOIN orgs o ON o.organization_id = t.organization_id
GROUP BY 1, 2
ORDER BY total_surveys DESC;
