-- Deterministic Explore-parity SLA cycle view over immutable ticket_metric_events.
-- Filters out event_type = 'measure' while preserving legitimate instance_id = 0 metrics
-- (such as resolution_time, requester_wait_time, and agent_work_time).
--
-- DuckDB example: replace ./out with your Parquet directory or s3://bucket/prefix.
-- Postgres / BigQuery / Snowflake: replace read_parquet(...) with your table name.

CREATE OR REPLACE VIEW ticket_sla_metrics AS
WITH events AS (
    SELECT *
    FROM read_parquet('./out/ticket_metric_events/**/*.parquet', union_by_name = true)
    WHERE event_type <> 'measure'
      AND NOT COALESCE(deleted, FALSE)
),
latest_sla AS (
    SELECT
        ticket_id,
        metric,
        instance_id,
        sla_policy_id,
        sla_policy_title,
        sla_target_minutes,
        sla_target_seconds,
        sla_business_hours,
        event_time AS sla_applied_at,
        ROW_NUMBER() OVER (
            PARTITION BY ticket_id, metric, instance_id
            ORDER BY event_time DESC, event_id DESC
        ) AS rn
    FROM events
    WHERE event_type IN ('apply_sla', 'apply_group_sla')
),
latest_status AS (
    SELECT
        ticket_id,
        metric,
        instance_id,
        status_calendar_minutes AS calendar_minutes,
        status_business_minutes AS business_minutes,
        event_time AS status_updated_at,
        ROW_NUMBER() OVER (
            PARTITION BY ticket_id, metric, instance_id
            ORDER BY event_time DESC, event_id DESC
        ) AS rn
    FROM events
    WHERE event_type = 'update_status'
),
latest_lifecycle AS (
    SELECT
        ticket_id,
        metric,
        instance_id,
        event_type AS last_lifecycle_event,
        ROW_NUMBER() OVER (
            PARTITION BY ticket_id, metric, instance_id
            ORDER BY event_time DESC, event_id DESC
        ) AS rn
    FROM events
    WHERE event_type IN ('activate', 'pause', 'fulfill')
),
lifecycle_agg AS (
    SELECT
        ticket_id,
        metric,
        instance_id,
        MIN(CASE WHEN event_type = 'activate' THEN event_time END) AS activated_at,
        MAX(CASE WHEN event_type = 'pause' THEN event_time END) AS last_paused_at,
        MIN(CASE WHEN event_type = 'breach' THEN event_time END) AS breached_at,
        MAX(CASE WHEN event_type = 'fulfill' THEN event_time END) AS fulfilled_at,
        MAX(CASE WHEN event_type = 'breach' THEN 1 ELSE 0 END) = 1 AS is_breached,
        MAX(event_time) AS last_event_at
    FROM events
    GROUP BY ticket_id, metric, instance_id
)
SELECT
    a.ticket_id,
    a.metric,
    a.instance_id,
    s.sla_policy_id,
    s.sla_policy_title,
    s.sla_target_minutes,
    s.sla_target_seconds,
    s.sla_business_hours,
    a.activated_at,
    a.last_paused_at,
    a.breached_at,
    CASE WHEN l.last_lifecycle_event = 'fulfill' THEN a.fulfilled_at ELSE NULL END AS fulfilled_at,
    a.is_breached,
    COALESCE(l.last_lifecycle_event = 'fulfill', FALSE) AS is_fulfilled,
    COALESCE(l.last_lifecycle_event = 'pause', FALSE) AS is_paused,
    (
        NOT COALESCE(l.last_lifecycle_event = 'fulfill', FALSE)
        AND (a.activated_at IS NOT NULL OR a.is_breached OR COALESCE(l.last_lifecycle_event = 'pause', FALSE))
    ) AS is_in_flight,
    CASE
        WHEN s.sla_policy_id IS NULL THEN 'no_sla'
        WHEN COALESCE(l.last_lifecycle_event = 'fulfill', FALSE) AND a.is_breached THEN 'breached_fulfilled'
        WHEN COALESCE(l.last_lifecycle_event = 'fulfill', FALSE) AND NOT a.is_breached THEN 'achieved'
        WHEN NOT COALESCE(l.last_lifecycle_event = 'fulfill', FALSE) AND a.is_breached THEN 'breached_in_flight'
        WHEN l.last_lifecycle_event = 'pause' THEN 'paused'
        WHEN a.activated_at IS NOT NULL THEN 'active'
        ELSE 'unmeasured'
    END AS sla_state,
    st.calendar_minutes,
    st.business_minutes,
    st.status_updated_at,
    a.last_event_at
FROM lifecycle_agg a
LEFT JOIN latest_sla s
    ON s.ticket_id = a.ticket_id AND s.metric = a.metric AND s.instance_id = a.instance_id AND s.rn = 1
LEFT JOIN latest_status st
    ON st.ticket_id = a.ticket_id AND st.metric = a.metric AND st.instance_id = a.instance_id AND st.rn = 1
LEFT JOIN latest_lifecycle l
    ON l.ticket_id = a.ticket_id AND l.metric = a.metric AND l.instance_id = a.instance_id AND l.rn = 1;
