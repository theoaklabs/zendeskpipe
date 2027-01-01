-- Custom field catalog mapping + per-table row count audit (MAR-avoidance tracking).
-- Replace `cf_*` slice example with any flattened column from `ticket_fields.warehouse_column_name`.

WITH field_map AS (
    SELECT
        field_id,
        title,
        field_type,
        warehouse_column_name,
        is_active
    FROM read_parquet('./out/ticket_fields/**/*.parquet', union_by_name = true)
    WHERE is_custom
),
table_counts AS (
    SELECT 'tickets' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/tickets/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'ticket_metrics' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/ticket_metrics/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'ticket_metric_events' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/ticket_metric_events/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'ticket_field_history' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/ticket_field_history/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'users' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/users/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'organizations' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/organizations/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'groups' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/groups/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'ticket_fields' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/ticket_fields/**/*.parquet', union_by_name = true)
    UNION ALL
    SELECT 'satisfaction_ratings' AS table_name, COUNT(*) AS row_count
    FROM read_parquet('./out/satisfaction_ratings/**/*.parquet', union_by_name = true)
    -- Optional (omitted when --exclude-comments or --exclude-free-text is enabled):
    -- UNION ALL
    -- SELECT 'ticket_comments' AS table_name, COUNT(*) AS row_count
    -- FROM read_parquet('./out/ticket_comments/**/*.parquet', union_by_name = true)
)
SELECT
    'mar_table_rows' AS record_type,
    table_name AS label,
    NULL AS column_name,
    row_count AS value
FROM table_counts
UNION ALL
SELECT
    'custom_field_map' AS record_type,
    title AS label,
    warehouse_column_name AS column_name,
    field_id AS value
FROM field_map
ORDER BY record_type, label;
