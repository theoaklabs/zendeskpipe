"""Pass-3 regression tests for ZendeskPipe v1.1.2."""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import duckdb
import httpx
import pyarrow as pa
import pytest
import respx
from click.testing import CliRunner

from zendeskpipe.audit import run_audit
from zendeskpipe.cli import _redact_secrets, main
from zendeskpipe.destinations.base import unify_arrow_schemas
from zendeskpipe.destinations.bigquery import BigQueryDestination, _check_bq_ref, build_bq_merge_sql
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import PostgresDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination, parse_s3_uri
from zendeskpipe.destinations.snowflake import SnowflakeDestination, build_sf_merge_sql
from zendeskpipe.license import LicenseEntitlements, normalize_subdomain, validate_subdomain
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import (
    FieldCatalog,
    build_table_schema,
    parse_float,
    safe_json_dumps,
    transform_ticket,
    transform_ticket_event,
    transform_ticket_field,
    transform_ticket_metric_event,
)
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskAPIError, ZendeskAuthError, ZendeskClient, ZendeskForbiddenError

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _starter_entitlements() -> LicenseEntitlements:
    return LicenseEntitlements(
        tier="starter",
        org="Test Co",
        max_tickets=50_000,
        max_subdomains=1,
        allowed_destinations=("parquet", "s3", "postgres", "bigquery", "snowflake"),
        days_until_expiry=30,
        license_fingerprint="fp-starter",
    )


def _team_entitlements() -> LicenseEntitlements:
    return LicenseEntitlements(
        tier="team",
        org="Team Co",
        max_tickets=250_000,
        max_subdomains=3,
        allowed_destinations=("parquet", "s3", "postgres", "bigquery", "snowflake"),
        days_until_expiry=30,
        license_fingerprint="fp-team",
    )


class _StubClient:
    def __init__(
        self,
        subdomain: str = "acme",
        *,
        tickets_pages: list[IncrementalPage] | None = None,
        users_pages: list[IncrementalPage] | None = None,
        org_pages: list[IncrementalPage] | None = None,
        tme_pages: list[IncrementalPage] | None = None,
        te_pages: list[IncrementalPage] | None = None,
        sr_pages: list[IncrementalPage] | None = None,
        tme_exc: Exception | None = None,
        sr_exc: Exception | None = None,
    ) -> None:
        self.subdomain = subdomain
        self.contacted_hosts = [f"{subdomain}.zendesk.com"]
        self.tickets_pages = tickets_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.users_pages = users_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.org_pages = org_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.tme_pages = tme_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.te_pages = te_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.sr_pages = sr_pages or [IncrementalPage(items=[], end_of_stream=True, is_final=True)]
        self.tme_exc = tme_exc
        self.sr_exc = sr_exc
        self.max_pages_seen: dict[str, int | None] = {}
        self.sr_apply_lookback_seen: list[bool] = []

    def fetch_ticket_fields(self):
        return []

    def fetch_groups(self):
        return []

    def iter_tickets_cursor(self, **kw):
        self.max_pages_seen["tickets"] = kw.get("max_pages")
        yield from self.tickets_pages

    def iter_users_cursor(self, **kw):
        self.max_pages_seen["users"] = kw.get("max_pages")
        yield from self.users_pages

    def iter_organizations(self, **kw):
        self.max_pages_seen["organizations"] = kw.get("max_pages")
        yield from self.org_pages

    def iter_ticket_metric_events(self, **kw):
        self.max_pages_seen["ticket_metric_events"] = kw.get("max_pages")
        if self.tme_exc:
            raise self.tme_exc
        yield from self.tme_pages

    def iter_ticket_events(self, **kw):
        self.max_pages_seen["ticket_events"] = kw.get("max_pages")
        yield from self.te_pages

    def iter_satisfaction_ratings(self, **kw):
        self.max_pages_seen["satisfaction_ratings"] = kw.get("max_pages")
        self.sr_apply_lookback_seen.append(bool(kw.get("apply_lookback", True)))
        if self.sr_exc:
            raise self.sr_exc
        yield from self.sr_pages


def test_starter_incremental_sync_does_not_drop_child_events_or_cap_pages(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    ent = _starter_entitlements()
    cfg = SyncConfig(dest_name="parquet")

    # Run 1 syncs ticket 101
    c1 = _StubClient(
        tickets_pages=[
            IncrementalPage(
                items=[{"id": 101, "status": "open", "subject": "First", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                end_of_stream=True,
                is_final=True,
            )
        ]
    )
    r1 = run_sync(c1, dest, ent, cfg)
    assert r1.exit_code == 0
    # Paid Starter must NOT apply hard page caps
    assert c1.max_pages_seen["users"] is None
    assert c1.max_pages_seen["ticket_events"] is None
    assert c1.max_pages_seen["ticket_metric_events"] is None
    assert c1.max_pages_seen["satisfaction_ratings"] is None

    # Run 2 has 0 updated tickets, yet new SLA breach, history, comment, and CSAT for ticket 101
    c2 = _StubClient(
        tme_pages=[
            IncrementalPage(
                items=[{"id": 9001, "ticket_id": 101, "metric": "reply_time", "instance_id": 1, "type": "breach", "time": "2026-12-21T00:00:00Z"}],
                end_time=1_766_275_200,
                end_of_stream=True,
                is_final=True,
            )
        ],
        te_pages=[
            IncrementalPage(
                items=[
                    {
                        "id": 5001,
                        "ticket_id": 101,
                        "created_at": "2026-12-21T00:00:00Z",
                        "child_events": [
                            {"id": 1, "event_type": "Change", "status": "pending"},
                            {"id": 2, "event_type": "Comment", "body": "Followup", "public": True},
                        ],
                    }
                ],
                end_time=1_766_275_200,
                end_of_stream=True,
                is_final=True,
            )
        ],
        sr_pages=[
            IncrementalPage(
                items=[{"id": 7001, "ticket_id": 101, "score": "good", "created_at": "2026-12-21T00:00:00Z"}],
                end_time=1_766_275_200,
                end_of_stream=True,
                is_final=True,
            )
        ],
    )
    r2 = run_sync(c2, dest, ent, cfg)
    assert r2.exit_code == 0
    assert r2.rows_by_table["ticket_metric_events"] == 1
    assert r2.rows_by_table["ticket_field_history"] == 1
    assert r2.rows_by_table["ticket_comments"] == 1
    assert r2.rows_by_table["satisfaction_ratings"] == 1
    dest.close()


def test_satisfaction_ratings_skips_lookback_after_incomplete_run(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    sk = "https://acme.zendesk.com::all"
    state.advance_watermark_stream(sk, "satisfaction_ratings", 1_760_000_000, completed=False, rows_last_run=10, overlap_seconds=0)
    dest.save_state(state)

    client = _StubClient()
    run_sync(client, dest, _starter_entitlements(), SyncConfig(dest_name="parquet"))
    assert client.sr_apply_lookback_seen == [False]
    dest.close()


def test_multi_subdomain_guard_refuses_shared_destination(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "shared_out")
    ent = _team_entitlements()
    run_sync(_StubClient(subdomain="acme"), dest, ent, SyncConfig(dest_name="parquet"))
    with pytest.raises(ValueError, match="already contains state"):
        run_sync(_StubClient(subdomain="beta"), dest, ent, SyncConfig(dest_name="parquet"))
    dest.close()


def test_pii_and_free_text_hardening_and_int64_overflow():
    raw_fields = [
        {"id": 1001, "title": "Plan", "type": "tagger", "active": True},
        {"id": 1002, "title": "Legacy Card", "type": "creditcard", "active": True},
        {"id": 1003, "title": "Tracking ID", "type": "integer", "active": True},
        {"id": 1004, "title": "Ratio", "type": "decimal", "active": True},
    ]
    cat = FieldCatalog.build(raw_fields, {}, max_columns=2)
    # Overflow field (beyond max_columns=2) must NOT advertise warehouse_column_name
    f_overflow = transform_ticket_field(raw_fields[2], cat, synced_at=NOW)
    assert f_overflow["warehouse_column_name"] is None

    # Check int64 overflow returns None in typed column without crashing PyArrow
    cat_full = FieldCatalog.build(raw_fields, {}, max_columns=10)
    t_row = transform_ticket(
        {
            "id": 1,
            "status": "open",
            "requester_id": 77,
            "via": {"channel": "email", "source": {"from": {"address": "jane@example.com", "name": "Jane"}}},
            "custom_fields": [
                {"id": 1002, "value": "4111-XXXX-1111"},
                {"id": 1003, "value": 99999999999999999999},
                {"id": 1004, "value": float("nan")},
            ],
        },
        cat_full,
        synced_at=NOW,
        exclude_free_text=True,
        hash_user_pii=True,
    )
    assert t_row["via_source_from"] is None
    assert "4111-XXXX-1111" not in t_row["custom_fields_json"]
    assert "NaN" not in t_row["custom_fields_json"]
    # Ensure overflow int was nulled in typed column
    track_col = cat_full.by_id[1003].column_name
    assert t_row[track_col] is None

    # Also test hash_user_pii WITHOUT exclude_free_text strips via_source_from
    t_pii = transform_ticket(
        {
            "id": 2,
            "status": "open",
            "subject": "Hello",
            "via": {"channel": "email", "source": {"from": {"address": "jane@example.com"}}},
        },
        cat_full,
        synced_at=NOW,
        exclude_free_text=False,
        hash_user_pii=True,
    )
    assert t_pii["via_source_from"] is None

    # Event history allowlist blocks satisfaction_comment, recipient, current_collaborators, raw_subject
    h_rows, _ = transform_ticket_event(
        {
            "id": 10,
            "ticket_id": 1,
            "created_at": "2027-01-01T00:00:00Z",
            "child_events": [
                {
                    "id": 1,
                    "event_type": "Change",
                    "status": "solved",
                    "satisfaction_comment": "My SSN 123-45-6789",
                    "satisfaction_reason": "Rude",
                    "raw_subject": "Private raw subject",
                    "recipient": "jane@example.com",
                    "current_collaborators": "Bob <bob@example.com>",
                    "previous_value": "old secret",
                }
            ],
        },
        cat_full,
        synced_at=NOW,
        exclude_free_text=True,
        hash_user_pii=True,
    )
    by_field = {r["field_name"]: r["new_value"] for r in h_rows}
    assert by_field["status"] == "solved"
    for blocked in ("satisfaction_comment", "satisfaction_reason", "raw_subject", "recipient", "current_collaborators", "previous_value"):
        assert by_field[blocked] is None

    assert parse_float("NaN") is None
    assert parse_float("Infinity") is None
    assert safe_json_dumps({"x": float("inf"), "y": math.nan}) == '{"x": null, "y": null}'

    # Empty sla: {} must fall through to group_sla
    ev = transform_ticket_metric_event(
        {"id": 1, "ticket_id": 1, "type": "apply_group_sla", "sla": {}, "group_sla": {"policy": {"id": 9, "title": "Tier 1"}, "target": 15}},
        synced_at=NOW,
    )
    assert ev["sla_policy_id"] == 9
    assert ev["sla_policy_title"] == "Tier 1"
    assert ev["sla_target_minutes"] == 15


def test_subdomain_validation_and_same_host_hardening():
    assert normalize_subdomain("https://Acme.zendesk.com:443/admin") == "acme"
    assert validate_subdomain("https://Acme.zendesk.com:443/") == "acme"
    for bad in ("acme@evil.com", "acme:8443", "acme.evil.com", "acme\r\nHost: evil"):
        with pytest.raises(ValueError):
            validate_subdomain(bad)

    client = ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="tok", warn_legacy=False)
    # Non-443 port and userinfo rewritten cleanly to base URL
    assert client._enforce_same_host("https://acme.zendesk.com:8443/api/v2/tickets.json") == "https://acme.zendesk.com/api/v2/tickets.json"
    assert client._enforce_same_host("https://user:pass@acme.zendesk.com/api/v2/tickets.json") == "https://acme.zendesk.com/api/v2/tickets.json"
    client.close()


@respx.mock
def test_oauth_retry_malformed_expires_and_final_401_and_start_time_too_recent():
    # OAuth retries transient 503 and ignores boolean/inf expires_in
    tok_route = respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        side_effect=[
            httpx.Response(503, text="busy"),
            httpx.Response(200, json={"access_token": "tok1", "expires_in": True}),
            httpx.Response(200, json={"access_token": "tok2", "expires_in": 3600}),
        ]
    )
    t = 1_767_000_000.0
    client = ZendeskClient(
        "acme",
        auth_mode="oauth",
        client_id="cid",
        client_secret="sec",
        max_retries=1,
        wall_clock_fn=lambda: t,
        sleep_fn=lambda _: None,
    )
    info = client.ensure_auth()
    assert info["expires_in"] == 3600
    assert tok_route.call_count == 2

    # 401 occurring on the final retry attempt still refreshes once and succeeds
    get_route = respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        side_effect=[
            httpx.Response(503, text="err"),
            httpx.Response(401, text="expired"),
            httpx.Response(200, json={"groups": [{"id": 1, "name": "Support"}]}),
        ]
    )
    groups = client.fetch_groups()
    assert len(groups) == 1
    assert get_route.call_count == 3

    # Time-incremental stops cleanly when end_time >= run_cutoff even if count >= 1000
    big_items = [{"id": i, "ticket_id": i} for i in range(1000)]
    te_route = respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_events.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "ticket_events": big_items,
                "end_time": int(t) - 10,
                "end_of_stream": False,
                "next_page": f"https://acme.zendesk.com/api/v2/incremental/ticket_events.json?start_time={int(t) - 10}",
            },
        )
    )
    pages = list(client.iter_ticket_events(start_time=int(t) - 3600))
    assert len(pages) == 1
    assert pages[0].is_final is True
    assert te_route.call_count == 1

    # Initial cursor pre-seeded in seen_cursors (no duplicate fetch)
    cur_route = respx.get("https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json").mock(
        return_value=httpx.Response(
            200,
            json={"tickets": [], "after_cursor": "SAME", "end_of_stream": False, "after_url": "https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json?cursor=SAME"},
        )
    )
    cpages = list(client.iter_tickets_cursor(after_cursor="SAME"))
    assert len(cpages) == 1
    assert cur_route.call_count == 1
    client.close()


def test_parquet_hive_stub_cross_partition_scrub_and_corrupt_state(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    t_schema = build_table_schema("tickets")
    # Run 1 writes 0-row stub under year=unknown/month=unknown/
    dest.ensure_empty_table("tickets", t_schema)
    stub = tmp_path / "out" / "tickets" / "year=unknown" / "month=unknown" / "part-00000.parquet"
    assert stub.exists()

    # Run 2 writes real ticket in Jan 2025
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 100, "subject": "Real Issue", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 12, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    dest.flush_stream("tickets")

    # DuckDB hive_partitioning=true must work cleanly with no mismatch
    con = duckdb.connect()
    rows = con.execute(f"SELECT ticket_id, subject FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true)").fetchall()
    assert rows == [(100, "Real Issue")]

    # Run 3 writes GDPR-scrubbed ticket 100 with created_at=None, updated_at=Mar 2025
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 100, "subject": "SCRUBBED", "status": "deleted", "is_deleted": True, "is_scrubbed": True, "created_at": None, "updated_at": datetime(2025, 3, 15, tzinfo=timezone.utc), "deleted_detected_at": NOW, "synced_at": NOW}],
        t_schema,
    )
    dest.flush_stream("tickets")

    rows2 = con.execute(f"SELECT ticket_id, subject, is_deleted, is_scrubbed FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true)").fetchall()
    # Must be exactly 1 row (no duplicate), preserving real subject and marking scrubbed!
    assert rows2 == [(100, "Real Issue", True, True)]

    # Run 4: simultaneous update in Jan 2025 (ticket 101) AND scrub of ticket 100 in Mar 2025
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 101, "subject": "Another Jan Ticket", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 20, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 21, tzinfo=timezone.utc), "synced_at": NOW},
            {"ticket_id": 100, "subject": "SCRUBBED", "status": "deleted", "is_deleted": True, "is_scrubbed": True, "created_at": None, "updated_at": datetime(2025, 3, 25, tzinfo=timezone.utc), "deleted_detected_at": NOW, "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")
    rows3 = con.execute(f"SELECT ticket_id, subject, is_deleted, is_scrubbed FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true) ORDER BY ticket_id").fetchall()
    assert rows3 == [(100, "Real Issue", True, True), (101, "Another Jan Ticket", False, False)]

    # Run 5: same-run non-scrubbed ticket 102 in Jan 2025 + scrubbed ticket 102 in Mar 2025
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 102, "subject": "Same Run Real", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 25, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 26, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 102, "subject": "SCRUBBED", "status": "deleted", "is_deleted": True, "is_scrubbed": True, "created_at": None, "updated_at": datetime(2025, 3, 28, tzinfo=timezone.utc), "deleted_detected_at": NOW, "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")
    rows4 = con.execute(f"SELECT ticket_id, subject, is_deleted, is_scrubbed FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true) ORDER BY ticket_id").fetchall()
    assert rows4 == [
        (100, "Real Issue", True, True),
        (101, "Another Jan Ticket", False, False),
        (102, "Same Run Real", True, True),
    ]

    # Corrupt state file must raise RuntimeError (never silently wipe state)
    dest.state_path.write_text("{not-valid-json", encoding="utf-8")
    with pytest.raises(RuntimeError, match="Failed to read state file"):
        dest.load_state()
    dest.close()


def test_unify_schemas_numeric_and_timestamp_promotion():
    s1 = pa.schema([("id", pa.int64()), ("v", pa.int64()), ("ts", pa.timestamp("us", tz="UTC"))])
    s2 = pa.schema([("id", pa.int64()), ("v", pa.float64()), ("ts", pa.timestamp("ns", tz="UTC"))])
    u = unify_arrow_schemas(s1, s2)
    assert u.field("v").type == pa.float64()
    assert u.field("ts").type == pa.timestamp("us", tz="UTC")


def test_s3_parse_uri_collapses_slashes():
    assert parse_s3_uri("s3://my-bucket//a//b///") == ("my-bucket", "a/b")


def test_bigquery_and_snowflake_sql_builders_and_validation():
    assert _check_bq_ref("example.com:my-proj.my_ds.tickets") == "example.com:my-proj.my_ds.tickets"
    with pytest.raises(ValueError):
        _check_bq_ref("proj` ; DROP TABLE x --.ds.tbl")

    bq_sql = build_bq_merge_sql(
        "example.com:my-proj.ds.tickets",
        "example.com:my-proj.ds.__stg_tickets_1",
        "tickets",
        ["ticket_id", "subject", "status", "is_deleted", "is_scrubbed", "deleted_detected_at", "updated_at", "synced_at"],
        "ticket_id",
        target_types={"subject": "STRING", "ticket_id": "INT64"},
    )
    assert "ARRAY_AGG(STRUCT(`subject` AS v) ORDER BY CASE WHEN COALESCE(`is_scrubbed`" in bq_sql
    assert "SAFE_CAST(S.`subject` AS STRING)" in bq_sql

    sf_sql = build_sf_merge_sql(
        "DB.SCH.TICKETS",
        "ZP_STG_TICKETS_1",
        "tickets",
        ["ticket_id", "subject", "status", "is_deleted", "is_scrubbed", "deleted_detected_at", "updated_at", "synced_at"],
        "ticket_id",
    )
    assert 'MAX_BY("SUBJECT"' in sf_sql
    assert 'MIN("DELETED_DETECTED_AT")' in sf_sql

    # Snowflake _ensure_table queries DESCRIBE TABLE and adds missing columns on Run 2
    executed: list[str] = []
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.fetchall.return_value = [("TICKET_ID",), ("SUBJECT",)]
    cur.execute.side_effect = lambda q, *a: executed.append(q)
    conn = MagicMock()
    conn.cursor.return_value = cur
    sf = SnowflakeDestination(database="DB", schema="SCH", conn=conn)
    executed.clear()
    sf._ensure_table("DB.SCH.TICKETS", pa.schema([("ticket_id", pa.int64()), ("subject", pa.string()), ("cf_new_1", pa.string())]), is_temp=False)
    assert any("DESCRIBE TABLE DB.SCH.TICKETS" in q for q in executed)
    assert any('ALTER TABLE DB.SCH.TICKETS ADD COLUMN IF NOT EXISTS "CF_NEW_1" VARCHAR' in q for q in executed)


def test_audit_handles_403_and_normalizes_days():
    class _AuditClient:
        subdomain = "acme"
        auth_mode = "oauth"
        contacted_hosts = ["acme.zendesk.com"]
        _wall_clock = staticmethod(lambda: 1_767_000_000.0)

        def ensure_auth(self):
            return {"mode": "oauth", "expires_in": 3600}

        def fetch_counts(self, days=30):
            return {"total_tickets": 1000, "active_tickets_period": 700, "total_users": None, "total_organizations": 10}

        def fetch_ticket_fields(self):
            raise ZendeskForbiddenError("forbidden", status_code=403)

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(items=[{"ticket_id": 1, "child_events": [{"event_type": "Change"}]}], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            raise ZendeskForbiddenError("forbidden", status_code=403)

    report = run_audit(_AuditClient(), days=7)  # type: ignore[arg-type]
    assert report["counts"]["ticket_fields"] is None
    assert report["counts"]["total_users"] is None
    assert report["counts"]["active_tickets_30d_normalized"] == 3000
    assert report["projected_monthly_mar"]["ticket_metric_events"] == 0
    assert len(report["warnings"]) >= 3


def test_cli_redaction_and_bounds():
    assert "SUPERSECRET" not in _redact_secrets('URI: "postgresql://admin:SUPERSECRET@[::1:5432/db"')
    assert "PW1234" not in _redact_secrets("connection failed: password=PW1234 host=db")

    runner = CliRunner()
    res = runner.invoke(main, ["sync", "--subdomain", "acme", "--since-days", "-5"])
    assert res.exit_code != 0
    res2 = runner.invoke(main, ["sync", "--subdomain", "acme", "--max-runtime-minutes", "0"])
    assert res2.exit_code != 0
    res3 = runner.invoke(main, ["audit", "--subdomain", "https://", "--client-id", "a", "--client-secret", "b"])
    assert res3.exit_code == 1
    assert "Audit failed:" in res3.output


def test_all_6_sql_templates_adversarial_duckdb(tmp_path: Path):
    out = tmp_path / "out"
    dest = ParquetDestination(out)
    t_schema = build_table_schema("tickets")
    m_schema = build_table_schema("ticket_metrics")
    tme_schema = build_table_schema("ticket_metric_events")
    h_schema = build_table_schema("ticket_field_history")
    c_schema = build_table_schema("ticket_comments")
    u_schema = build_table_schema("users")
    o_schema = build_table_schema("organizations")
    g_schema = build_table_schema("groups")
    sr_schema = build_table_schema("satisfaction_ratings")
    tf_schema = build_table_schema("ticket_fields")

    for name, schema in [
        ("tickets", t_schema),
        ("ticket_metrics", m_schema),
        ("ticket_metric_events", tme_schema),
        ("ticket_field_history", h_schema),
        ("ticket_comments", c_schema),
        ("users", u_schema),
        ("organizations", o_schema),
        ("groups", g_schema),
        ("satisfaction_ratings", sr_schema),
        ("ticket_fields", tf_schema),
    ]:
        dest.ensure_empty_table(name, schema)

    dest.write_chunk("groups", [{"group_id": 1, "name": "Support", "synced_at": NOW}], g_schema)
    dest.flush_stream("groups")
    dest.write_chunk("organizations", [{"organization_id": 10, "name": "Acme Org", "synced_at": NOW}], o_schema)
    dest.flush_stream("organizations")
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 1, "group_id": 1, "organization_id": 10, "status": "open", "is_deleted": False, "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "synced_at": NOW},
            {"ticket_id": 2, "group_id": 1, "organization_id": 10, "status": "deleted", "is_deleted": True, "created_at": datetime(2026, 12, 2, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")
    dest.write_chunk(
        "ticket_metric_events",
        [
            # Breach without activate (lookback cutoff)
            {"event_id": 1, "ticket_id": 1, "metric": "reply_time", "instance_id": 1, "event_type": "apply_sla", "sla_policy_id": 5, "sla_policy_title": "VIP", "sla_target_seconds": 1800, "event_time": datetime(2026, 12, 1, tzinfo=timezone.utc), "deleted": False, "synced_at": NOW},
            {"event_id": 2, "ticket_id": 1, "metric": "reply_time", "instance_id": 1, "event_type": "breach", "event_time": datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc), "deleted": False, "synced_at": NOW},
            # Fulfill with NO SLA policy
            {"event_id": 3, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "event_type": "activate", "event_time": datetime(2026, 12, 1, tzinfo=timezone.utc), "deleted": False, "synced_at": NOW},
            {"event_id": 4, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "event_type": "fulfill", "event_time": datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc), "deleted": False, "synced_at": NOW},
        ],
        tme_schema,
    )
    dest.flush_stream("ticket_metric_events")
    dest.write_chunk(
        "ticket_field_history",
        [
            {"event_id": "1:1:status", "ticket_event_id": 1, "child_event_id": 1, "ticket_id": 1, "event_type": "Change", "field_name": "status", "new_value": "open", "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        h_schema,
    )
    dest.flush_stream("ticket_field_history")
    dest.write_chunk(
        "satisfaction_ratings",
        [
            {"rating_id": 1, "ticket_id": 1, "group_id": 1, "score": "unoffered", "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "synced_at": NOW},
            {"rating_id": 2, "ticket_id": 2, "group_id": 1, "score": "bad", "created_at": datetime(2026, 12, 2, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        sr_schema,
    )
    dest.flush_stream("satisfaction_ratings")
    dest.close()

    con = duckdb.connect()
    def _load(name: str) -> str:
        return (SQL_DIR / name).read_text(encoding="utf-8").replace("./out", str(out))

    con.execute(_load("ticket_sla_metrics_view.sql"))
    sla_rows = con.execute("SELECT metric, sla_state, is_in_flight FROM ticket_sla_metrics ORDER BY metric").fetchall()
    assert ("reply_time", "breached_in_flight", True) in sla_rows
    assert ("resolution_time", "no_sla", False) in sla_rows

    parity = con.execute(_load("sla_compliance_explore_parity.sql")).fetchall()
    vip_row = [r for r in parity if r[0] == "VIP"][0]
    assert vip_row[12] == 30.0  # avg_target_minutes derived from sla_target_seconds=1800

    reopen = con.execute(_load("reopen_rate_and_backlog_aging.sql")).fetchall()
    assert any(r[0] == "status_transitions" and r[1] == "(prior) -> open" for r in reopen)

    csat = con.execute(_load("csat_by_group_and_tag.sql")).fetchall()
    assert csat == []  # 'unoffered' excluded and deleted ticket 2 excluded

    con.execute(_load("reply_and_resolution_percentiles.sql")).fetchall()
    con.execute(_load("custom_field_and_mar_breakdown.sql")).fetchall()
