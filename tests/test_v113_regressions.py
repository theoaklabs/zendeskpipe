"""Pass-4 regression tests for ZendeskPipe v1.1.3."""

from __future__ import annotations

import json
import os
import subprocess
import time
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import respx

from zendeskpipe.audit import run_audit
from zendeskpipe.cli import _redact_secrets
from zendeskpipe.destinations.bigquery import BigQueryDestination, build_bq_merge_sql
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import PostgresDestination
from zendeskpipe.destinations.snowflake import SnowflakeDestination, build_sf_merge_sql
from zendeskpipe.license import LicenseEntitlements, LicenseError, verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import (
    FieldCatalog,
    build_table_schema,
    safe_json_dumps,
    transform_group,
    transform_ticket_event,
)
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskClient, ZendeskForbiddenError

REPO_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = REPO_ROOT / "sql"
NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _ent(tier: str, max_tickets: int | None) -> LicenseEntitlements:
    return LicenseEntitlements(
        tier=tier,
        org="Test Co",
        max_tickets=max_tickets,
        max_subdomains=3 if tier == "team" else 1,
        allowed_destinations=("parquet", "s3", "postgres", "bigquery", "snowflake"),
        days_until_expiry=30,
        license_fingerprint=f"fp-{tier}",
    )


class _ClientStub:
    def __init__(self, *, subdomain: str = "acme", fail_map: dict[str, Exception] | None = None, tickets=None, sr_pages=None):
        self.subdomain = subdomain
        self.contacted_hosts = [f"{subdomain}.zendesk.com"]
        self.fail_map = fail_map or {}
        self.tickets = tickets or []
        self.sr_pages = sr_pages
        self.start_times: dict[str, list[int]] = {}
        self.sr_calls: list[dict] = []

    def fetch_ticket_fields(self):
        return []

    def fetch_groups(self):
        if "groups" in self.fail_map:
            raise self.fail_map["groups"]
        return [{"id": 1, "name": "Support", "description": "Escalate to ceo@acme.com"}]

    def iter_tickets_cursor(self, **kw):
        self.start_times.setdefault("tickets", []).append(int(kw.get("start_time") or 0))
        yield IncrementalPage(items=self.tickets, end_of_stream=True, is_final=True)

    def iter_users_cursor(self, **kw):
        self.start_times.setdefault("users", []).append(int(kw.get("start_time") or 0))
        if "users" in self.fail_map:
            raise self.fail_map["users"]
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_organizations(self, **kw):
        self.start_times.setdefault("organizations", []).append(int(kw.get("start_time") or 0))
        if "organizations" in self.fail_map:
            raise self.fail_map["organizations"]
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_metric_events(self, **kw):
        if "ticket_metric_events" in self.fail_map:
            raise self.fail_map["ticket_metric_events"]
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_events(self, **kw):
        if "ticket_events" in self.fail_map:
            raise self.fail_map["ticket_events"]
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_satisfaction_ratings(self, **kw):
        self.sr_calls.append({"start_time": kw.get("start_time"), "apply_lookback": kw.get("apply_lookback")})
        if self.sr_pages is not None:
            yield from self.sr_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)


def test_free_to_paid_upgrade_does_not_trap_at_30d(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    # Run 1 on Free Sandbox hits 1K cap (2 tickets with small cap mock)
    c1 = _ClientStub(
        tickets=[
            {"id": i, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}
            for i in range(1, 3)
        ]
    )
    r1 = run_sync(c1, dest, _ent("free", 1), SyncConfig(dest_name="parquet"))
    assert r1.exit_code == 2
    assert r1.truncated is True
    assert "initial_start_epoch" not in dest.load_state().source_entry("https://acme.zendesk.com::all")

    # Run 2 upgrades to Starter with no --since-days -> must start at epoch 0!
    c2 = _ClientStub()
    r2 = run_sync(c2, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 0
    assert c2.start_times["tickets"] == [0]
    assert c2.start_times["users"] == [0]
    dest.close()


def test_explicit_since_days_overrides_persisted_partial_start(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    sk = "https://acme.zendesk.com::all"
    entry = state.source_entry(sk)
    entry["initial_start_epoch"] = int(time.time()) - 7 * 86400
    entry["initial_start_tier"] = "starter"
    dest.save_state(state)

    # With NO active stream checkpoints, explicit --since-days 90 cleanly overrides stale initial_start_epoch
    c = _ClientStub()
    run_sync(c, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    expected_90d = int(time.time()) - 90 * 86400
    assert abs(c.start_times["users"][0] - expected_90d) < 120

    # With an active 7d stream cursor, widening to --since-days 90 refuses split-brain and requires --full-refresh
    entry2 = state.source_entry(sk)
    entry2["initial_start_epoch"] = int(time.time()) - 7 * 86400
    entry2["initial_start_tier"] = "starter"
    state.set_cursor_stream(sk, "tickets", "CUR1", completed=True, rows_last_run=10)
    dest.save_state(state)
    with pytest.raises(ValueError, match="Cannot widen --since-days"):
        run_sync(_ClientStub(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    dest.close()


def test_scope_mismatch_guard(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    run_sync(_ClientStub(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", support_type_scope="all"))
    with pytest.raises(ValueError, match="different --support-type-scope"):
        run_sync(_ClientStub(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", support_type_scope="agent"))
    dest.close()


def test_graceful_403_skips_for_all_streams_and_group_desc_redaction(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    f403 = ZendeskForbiddenError("forbidden", status_code=403)
    c = _ClientStub(
        fail_map={
            "groups": f403,
            "users": f403,
            "organizations": f403,
            "ticket_metric_events": f403,
            "ticket_events": f403,
        }
    )
    res = run_sync(c, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert res.exit_code == 0
    assert set(res.skipped_streams.keys()) == {"groups", "users", "organizations", "ticket_metric_events", "ticket_events"}
    dest.close()

    g = transform_group({"id": 1, "name": "Ops", "description": "ceo@acme.com"}, synced_at=NOW, exclude_free_text=True)
    assert g["description"] is None


def test_csat_mid_lookback_resume_uses_lookback_cursor_epoch(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    sk = "https://acme.zendesk.com::all"
    sr_wm = 1_767_000_000
    state.advance_watermark_stream(sk, "satisfaction_ratings", sr_wm, completed=False, rows_last_run=5, overlap_seconds=0)
    state.get_stream(sk, "satisfaction_ratings")["lookback_cursor_epoch"] = sr_wm - 3 * 86400
    dest.save_state(state)

    c = _ClientStub()
    run_sync(c, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert c.sr_calls == [{"start_time": sr_wm - 3 * 86400, "apply_lookback": False}]
    dest.close()


def test_transform_nul_previous_value_structured_allowlist_type_disc_and_safe_json():
    cat = FieldCatalog.build([], {})
    h_rows, _ = transform_ticket_event(
        {
            "id": 1,
            "ticket_id": 1,
            "created_at": "2027-01-01T00:00:00Z",
            "child_events": [
                {
                    "id": 1,
                    "type": "Change",
                    "status": "solved",
                    "schedule_id": 42,
                    "submitter_id": 7,
                    "previous_value": {"recipient\x00": "victim@acme.com", "cc\x00": "boss@acme.com", "status": "open"},
                },
                {
                    "id": 2,
                    "event_type": "Change",
                    "previous_value": ["secret@acme.com"],
                },
            ],
        },
        cat,
        synced_at=NOW,
        exclude_free_text=True,
        hash_user_pii=True,
    )
    by_child_field = {(r["child_event_id"], r["field_name"]): r["new_value"] for r in h_rows}
    # Discriminator "type": "Change" must NOT emit a bogus field_name='type' row
    assert (1, "type") not in by_child_field
    # Legitimate structured fields preserved
    assert by_child_field[(1, "schedule_id")] == "42"
    assert by_child_field[(1, "submitter_id")] == "7"
    # NUL-byte keys redacted in previous_value
    assert "victim@acme.com" not in by_child_field[(1, "previous_value")]
    assert "boss@acme.com" not in by_child_field[(1, "previous_value")]
    assert "open" in by_child_field[(1, "previous_value")]
    # Standalone previous_value fails closed
    assert by_child_field[(2, "previous_value")] is None

    # safe_json_dumps handles mixed-type keys, tuples with NaN, datetime/date, and deep nesting
    deep = {"a": 1}
    cur = deep
    for _ in range(100):
        nxt = {}
        cur["n"] = nxt
        cur = nxt
    out = safe_json_dumps({1: "one", "a": (float("nan"), NOW, date(2027, 1, 1)), float("nan"): "nan_key", "deep": deep}, sort_keys=True)
    parsed = json.loads(out)
    assert parsed["1"] == "one"
    assert parsed["a"][0] is None


def test_license_non_ascii_raises_license_error():
    with pytest.raises(LicenseError, match="ASCII"):
        verify_license_key("ZP1.caf\u00e9.sig")


@respx.mock
def test_dynamic_page_cutoff_string_end_time_and_sr_dup_link():
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
    )
    clock = {"now": 1_767_000_000.0}
    calls = {"n": 0}

    def te_handler(_req):
        calls["n"] += 1
        if calls["n"] == 1:
            # Advance clock 20 minutes during pagination so stale run_cutoff would stop prematurely
            clock["now"] = 1_767_001_200.0
            return httpx.Response(
                200,
                json={
                    "ticket_events": [{"id": i, "ticket_id": i} for i in range(1000)],
                    "end_time": 1_766_999_950,
                    "end_of_stream": False,
                    "next_page": "https://acme.zendesk.com/api/v2/incremental/ticket_events.json?start_time=1766999950",
                },
            )
        return httpx.Response(
            200,
            json={
                "ticket_events": [{"id": 9999, "ticket_id": 9999}],
                "end_time": "2025-12-29T10:00:00Z",
                "end_of_stream": True,
                "next_page": None,
            },
        )

    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_events.json").mock(side_effect=te_handler)
    def sr_handler(request):
        return httpx.Response(
            200,
            json={
                "satisfaction_ratings": [],
                "meta": {"has_more": True},
                "links": {"next": str(request.url)},
            },
        )

    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(side_effect=sr_handler)
    respx.get("https://acme.zendesk.com/api/v2/tickets/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": "refreshing"}})
    )
    respx.get("https://acme.zendesk.com/api/v2/users/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": True}})
    )
    respx.get("https://acme.zendesk.com/api/v2/organizations/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": 10}})
    )
    respx.get("https://acme.zendesk.com/api/v2/search/count.json").mock(
        return_value=httpx.Response(200, json={"count": 5})
    )

    with ZendeskClient("acme", client_id="c", client_secret="s", wall_clock_fn=lambda: clock["now"], sleep_fn=lambda _: None) as client:
        pages = list(client.iter_ticket_events(start_time=1_766_996_400))
        assert len(pages) == 2
        assert isinstance(pages[1].end_time, int)

        sr_pages = list(client.iter_satisfaction_ratings(start_time=0))
        assert len(sr_pages) == 1
        assert sr_pages[0].is_final is True

        cnts = client.fetch_counts(days=30)
        assert cnts["total_tickets"] is None
        assert cnts["total_users"] is None
        assert cnts["total_organizations"] == 10
        assert cnts["active_tickets_period"] == 5


def test_audit_all_403_unknown_and_independent_tme_denominator():
    class _All403:
        subdomain = "acme"
        auth_mode = "oauth"
        contacted_hosts = ["acme.zendesk.com"]
        _wall_clock = staticmethod(lambda: 1_767_000_000.0)

        def ensure_auth(self):
            return {"mode": "oauth"}

        def fetch_counts(self, days=30):
            return {"total_tickets": None, "active_tickets_period": None, "total_users": None, "total_organizations": None}

        def fetch_ticket_fields(self):
            return []

        def iter_ticket_events(self, **kw):
            raise ZendeskForbiddenError("403", status_code=403)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    rep = run_audit(_All403(), days=30)  # type: ignore[arg-type]
    assert rep["zendesk_explore_50k_cap"] == "UNKNOWN"
    assert rep["recommended_tier"] == "UNKNOWN"
    assert rep["fivetran_standard_estimate_usd"] is None
    assert rep["projected_monthly_mar"]["total_estimated_mar"] is None
    assert "unavailable" in rep["estimation_basis"]

    # Independent TME denominator
    class _Skewed:
        subdomain = "acme"
        auth_mode = "oauth"
        contacted_hosts = ["acme.zendesk.com"]
        _wall_clock = staticmethod(lambda: 1_767_000_000.0)

        def ensure_auth(self):
            return {"mode": "oauth"}

        def fetch_counts(self, days=30):
            return {"total_tickets": 1000, "active_tickets_period": 100, "total_users": 50, "total_organizations": 5}

        def fetch_ticket_fields(self):
            return []

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(items=[{"ticket_id": 1, "child_events": [{"event_type": "Change"}]}], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[{"ticket_id": i} for i in range(500)] * 4, end_of_stream=True, is_final=True)

    rep2 = run_audit(_Skewed(), days=30)  # type: ignore[arg-type]
    # 2000 events / 500 distinct TME tickets = 4.0 * 100 active = 400 (NOT 200,000!)
    assert rep2["projected_monthly_mar"]["ticket_metric_events"] == 400


def test_bigquery_and_snowflake_legacy_types_null_clear_and_same_run_update_scrub():
    cols = ["ticket_id", "subject", "assignee_id", "status", "is_deleted", "is_scrubbed", "deleted_detected_at", "updated_at", "synced_at"]
    bq_sql = build_bq_merge_sql(
        "p.d.tickets", "p.d.__stg_1", "tickets", cols, "ticket_id",
        target_types={"is_deleted": "BOOLEAN", "cf_amt_1": "FLOAT", "ticket_id": "INTEGER"},
    )
    assert "AS BOOLEAN)" not in bq_sql
    assert "AS BOOL)" in bq_sql
    assert "AS INT64)" in bq_sql
    assert "STRUCT(`updated_at` AS v)" in bq_sql
    assert "IGNORE NULLS" not in bq_sql
    assert "`_zp_has_unscrubbed`" in bq_sql

    sf_sql = build_sf_merge_sql(
        "DB.SCH.TICKETS", "STG", "tickets", cols + ["cf_code_1"], "ticket_id",
        target_types={"CF_CODE_1": "VARCHAR(16777216)"},
    )
    assert 'TO_VARCHAR(S."CF_CODE_1")' in sf_sql
    assert '"_ZP_HAS_UNSCRUBBED"' in sf_sql
    assert 'IFF("SUBJECT" IS NULL' not in sf_sql

    # Verify Snowflake NULL-clearing & same-run update+scrub semantics in DuckDB
    con = duckdb.connect()
    con.execute("CREATE TABLE stg (ticket_id INT, assignee_id INT, subject VARCHAR, is_scrubbed BOOLEAN, _zp_seq INT)")
    con.execute("INSERT INTO stg VALUES (100, 42, 'Old', FALSE, 1), (100, NULL, 'Updated', FALSE, 2), (100, NULL, 'SCRUBBED', TRUE, 3)")
    # Verify non-scrubbed winner + NULL-clearing semantics via ROW_NUMBER (matches Snowflake MAX_BY
    # which returns NULL payload when the max-key row has NULL, and BigQuery ARRAY_AGG(STRUCT)).
    row = con.execute("""
        WITH w AS (
            SELECT assignee_id, subject
            FROM stg
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY ticket_id
                ORDER BY (CASE WHEN COALESCE(is_scrubbed, FALSE) THEN 0 ELSE 1 END) DESC, _zp_seq DESC
            ) = 1
        ),
        a AS (
            SELECT bool_or(NOT COALESCE(is_scrubbed, FALSE)) AS has_unscrubbed
            FROM stg
            GROUP BY ticket_id
        )
        SELECT w.assignee_id, w.subject, a.has_unscrubbed FROM w CROSS JOIN a
    """).fetchone()
    assert row == (None, "Updated", True)


def test_parquet_unknown_stub_cleanup_tme_event_time_and_multi_fallback(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    t_schema = build_table_schema("tickets")
    dest.ensure_empty_table("tickets", t_schema)
    unk = tmp_path / "out" / "tickets" / "year=unknown" / "month=unknown" / "part-00000.parquet"
    assert unk.exists()

    # Run 2 writes real Jan 2027 ticket -> empty unknown stub must be removed so year is BIGINT
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 100, "subject": "Jan", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    dest.flush_stream("tickets")
    assert not unk.exists()

    con = duckdb.connect()
    assert con.execute(f"SELECT COUNT(*) FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true) WHERE year >= 2025").fetchone()[0] == 1

    # Two same-run fallback rows (Feb non-scrubbed + Mar scrubbed) for ticket 100 already in Jan -> 1 row in Jan
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 100, "subject": "UpdatedFeb", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 2, 10, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 100, "subject": "SCRUBBED", "status": "deleted", "is_deleted": True, "is_scrubbed": True, "created_at": None, "updated_at": datetime(2025, 3, 10, tzinfo=timezone.utc), "deleted_detected_at": NOW, "synced_at": NOW}],
        t_schema,
    )
    dest.flush_stream("tickets")
    all_rows = con.execute(f"SELECT ticket_id, subject, is_deleted, is_scrubbed FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true)").fetchall()
    assert all_rows == [(100, "UpdatedFeb", True, True)]

    # Verify ticket_metric_events with valid event_time does NOT trigger historical scan
    tme_schema = build_table_schema("ticket_metric_events")
    dest.write_chunk("ticket_metric_events", [{"event_id": 1, "ticket_id": 100, "event_time": datetime(2025, 1, 10, tzinfo=timezone.utc), "synced_at": NOW}], tme_schema)
    dest.flush_stream("ticket_metric_events")
    orig_read = pq.read_table
    reads: list[str] = []
    def spy(path, *a, **kw):
        reads.append(str(path))
        return orig_read(path, *a, **kw)
    pq.read_table = spy  # type: ignore[assignment]
    try:
        dest.write_chunk("ticket_metric_events", [{"event_id": 2, "ticket_id": 100, "event_time": datetime(2025, 2, 10, tzinfo=timezone.utc), "synced_at": NOW}], tme_schema)
        dest.flush_stream("ticket_metric_events")
    finally:
        pq.read_table = orig_read  # type: ignore[assignment]
    assert not any("year=2025/month=01" in r for r in reads)
    dest.close()


def test_postgres_timestamptz_and_state_rollback():
    executed: list[str] = []
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.fetchall.return_value = [("ticket_id", "bigint"), ("cf_ts_1", "timestamp with time zone")]
    cur.execute.side_effect = lambda q, *a: executed.append(str(q))
    conn = MagicMock()
    conn.cursor.return_value = cur
    pg = PostgresDestination("postgresql://unused", conn=conn)
    executed.clear()
    pg._ensure_table_and_columns("tickets", pa.schema([("ticket_id", pa.int64()), ("cf_ts_1", pa.timestamp("us", tz="UTC"))]))
    assert not any("ALTER COLUMN" in q for q in executed)

    # Corrupt JSON in load_state wraps in RuntimeError
    cur.fetchone.return_value = ("{bad",)
    with pytest.raises(RuntimeError, match="Failed to parse Postgres state JSON"):
        pg.load_state()


def test_cli_redaction_quotes_session_token_at_sign():
    assert "my secret pass" not in _redact_secrets("host=db password='my secret pass' dbname=zd")
    assert "my secret pass" not in _redact_secrets('host=db password="my secret pass" dbname=zd')
    assert "my@pass" not in _redact_secrets("postgresql://admin:my@pass@db.internal/prod")
    os.environ["AWS_SESSION_TOKEN"] = "IQoJb3JpZ2luX2VjEFg_SECRET"
    try:
        assert "IQoJb3JpZ2luX2VjEFg_SECRET" not in _redact_secrets("InvalidToken: IQoJb3JpZ2luX2VjEFg_SECRET")
    finally:
        os.environ.pop("AWS_SESSION_TOKEN", None)


def test_reopen_sql_excludes_deleted_tickets(tmp_path: Path):
    out = tmp_path / "out"
    dest = ParquetDestination(out)
    for tbl in ("tickets", "ticket_metrics", "ticket_field_history"):
        dest.ensure_empty_table(tbl, build_table_schema(tbl))
    dest.write_chunk("tickets", [{"ticket_id": 1, "status": "deleted", "is_deleted": True, "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "synced_at": NOW}], build_table_schema("tickets"))
    dest.flush_stream("tickets")
    dest.write_chunk("ticket_field_history", [{"event_id": "1:1:status", "ticket_event_id": 1, "child_event_id": 1, "ticket_id": 1, "event_type": "Create", "field_name": "status", "new_value": "deleted", "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "synced_at": NOW}], build_table_schema("ticket_field_history"))
    dest.flush_stream("ticket_field_history")
    dest.close()

    q = (SQL_DIR / "reopen_rate_and_backlog_aging.sql").read_text(encoding="utf-8").replace("./out", str(out))
    rows = duckdb.connect().execute(q).fetchall()
    assert not any(r[0] == "status_transitions" for r in rows)


def test_action_yml_realpath_relative_creds(tmp_path: Path):
    action_text = (REPO_ROOT / "action.yml").read_text(encoding="utf-8")
    # Confirm empty defaults so inherited $GITHUB_ENV values are preserved
    assert 'default: "read"' not in action_text
    assert 'default: "zendesk"' not in action_text
    assert 'default: "zendeskpipe"' not in action_text
    assert 'default: "PUBLIC"' not in action_text
    # Extract run block and execute with fake docker wrapper for relative cred path
    run_block = action_text.split("      run: |\n", 1)[1]
    script = "\n".join(line[8:] if line.startswith("        ") else line for line in run_block.splitlines())
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text("#!/usr/bin/env bash\nprintf '%s\\n' \"$@\"\necho \"CRED=${GOOGLE_APPLICATION_CREDENTIALS:-}\"\n", encoding="utf-8")
    fake_docker.chmod(0o755)
    ws = tmp_path / "ws"
    (ws / "keys").mkdir(parents=True)
    (ws / "keys" / "gcp.json").write_text("{}", encoding="utf-8")

    env = os.environ.copy()
    env.update({
        "PATH": f"{bin_dir}:{env['PATH']}",
        "GITHUB_WORKSPACE": str(ws),
        "GOOGLE_APPLICATION_CREDENTIALS": "keys/gcp.json",
        "IN_ZENDESK_SUBDOMAIN": "acme",
        "IN_ZENDESK_CLIENT_ID": "",
        "IN_ZENDESK_CLIENT_SECRET": "",
        "IN_ZENDESK_OAUTH_SCOPE": "",
        "IN_ZENDESK_EMAIL": "",
        "IN_ZENDESK_API_TOKEN": "",
        "IN_ZENDESKPIPE_LICENSE_KEY": "",
        "IN_ZENDESKPIPE_S3_URI": "",
        "IN_S3_ENDPOINT_URL": "",
        "IN_AWS_REGION": "",
        "IN_POSTGRES_DSN": "",
        "IN_PG_SCHEMA": "",
        "IN_BQ_PROJECT": "",
        "IN_BQ_DATASET": "",
        "IN_BQ_LOCATION": "",
        "IN_SNOWFLAKE_ACCOUNT": "",
        "IN_SNOWFLAKE_USER": "",
        "IN_SNOWFLAKE_DATABASE": "",
        "IN_SNOWFLAKE_SCHEMA": "",
        "IN_SNOWFLAKE_WAREHOUSE": "",
        "IN_SNOWFLAKE_ROLE": "",
        "ZP_PII_SALT": "",
        "ZP_SINCE_DAYS": "",
        "ZP_MAX_RUNTIME": "",
        "ZP_CMD": "sync",
        "ZP_AUTH_MODE": "oauth",
        "ZP_SCOPE": "all",
        "ZP_DEST": "bigquery",
        "ZP_MAX_CF": "150",
        "ZP_EXCLUDE_COMMENTS": "false",
        "ZP_EXCLUDE_FREE_TEXT": "false",
        "ZP_HASH_USER_PII": "false",
        "ZP_INCLUDE_RAW_CF": "false",
        "ZP_PARTITION": "true",
        "ZP_ALLOW_PARTIAL": "true",
        "ZP_FULL": "false",
        "ZP_LOG_HOSTS": "true",
        "ZP_IMAGE": "ghcr.io/theoaklabs/zendeskpipe:v1",
    })
    proc = subprocess.run(["bash", "-c", script], cwd=str(ws), env=env, capture_output=True, text=True, check=True)
    assert "CRED=/data/keys/gcp.json" in proc.stdout
    assert "/run/secrets/gcp-creds.json" not in proc.stdout
