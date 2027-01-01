"""Regression tests for ZendeskPipe v1.1.0 fixes (deep-dive audit)."""

from __future__ import annotations

import base64
import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import httpx
import pyarrow as pa
import pytest
import respx
from click.testing import CliRunner
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from zendeskpipe.audit import estimate_fivetran_monthly_usd
from zendeskpipe.cli import main as cli_main
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.snowflake import SnowflakeDestination
from zendeskpipe.license import LicenseError, verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.transform import (
    FieldCatalog,
    build_table_schema,
    parse_timestamp,
    strip_nul_recursive,
    transform_organization,
    transform_satisfaction_rating,
    transform_ticket,
    transform_ticket_event,
    transform_ticket_metric_event,
)
from zendeskpipe.zendesk_client import (
    ZendeskAPIError,
    ZendeskAuthError,
    ZendeskClient,
    _parse_retry_after,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_retry_after_clamps_non_finite_and_large_values():
    assert math.isfinite(_parse_retry_after("inf", 1))
    assert math.isfinite(_parse_retry_after("nan", 1))
    assert _parse_retry_after("9999", 1) == 300.0
    assert _parse_retry_after("0", 1) == 0.5
    assert _parse_retry_after("5", 1) == 5.0


@respx.mock
def test_malformed_json_200_oauth_and_api():
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, content=b"<html>bad proxy</html>")
    )
    with ZendeskClient("acme", client_id="c", client_secret="s", sleep_fn=lambda _: None) as client:
        with pytest.raises(ZendeskAuthError, match="not valid JSON"):
            client.ensure_auth()

    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        return_value=httpx.Response(200, content=b"{not-json")
    )
    with ZendeskClient("acme", client_id="c", client_secret="s", max_retries=1, sleep_fn=lambda _: None) as client:
        with pytest.raises(ZendeskAPIError, match="invalid JSON"):
            client.fetch_groups()


@respx.mock
def test_time_incremental_continues_past_empty_page_when_not_eos():
    now_ts = int(datetime.now(timezone.utc).timestamp())
    t1 = now_ts - 3600
    t2 = now_ts - 1800
    t3 = now_ts - 600
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/organizations.json").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "organizations": [],
                    "end_time": t2,
                    "end_of_stream": False,
                    "next_page": f"https://acme.zendesk.com/api/v2/incremental/organizations.json?start_time={t2}",
                },
            ),
            httpx.Response(
                200,
                json={
                    "organizations": [{"id": 77, "name": "Recovered Org"}],
                    "end_time": t3,
                    "end_of_stream": True,
                },
            ),
        ]
    )
    with ZendeskClient("acme", client_id="c", client_secret="s", sleep_fn=lambda _: None) as client:
        pages = list(client.iter_organizations(start_time=t1))
    assert len(pages) == 2
    assert pages[1].items[0]["id"] == 77


def test_group_sla_parsing_and_timestamp_and_non_numeric_cf_and_nul():
    now = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
    ev = transform_ticket_metric_event(
        {
            "id": 9,
            "ticket_id": 100,
            "metric": "agent_work_time",
            "instance_id": 0,
            "type": "apply_group_sla",
            "time": "2027-01-01T11:00:00Z",
            "group_sla": {"id": 42, "title": "Group Tier 1", "target": 90, "target_in_seconds": 5400, "business_hours": False},
        },
        synced_at=now,
    )
    assert ev["sla_policy_id"] == 42
    assert ev["sla_policy_title"] == "Group Tier 1"
    assert ev["sla_target_minutes"] == 90
    assert ev["sla_target_seconds"] == 5400
    assert ev["sla_business_hours"] is False

    assert parse_timestamp(1700000000000) is None
    assert parse_timestamp(float("nan")) is None
    assert parse_timestamp(float("inf")) is None
    assert parse_timestamp(True) is None

    assert strip_nul_recursive({"a": ["x\x00y", {"k\x00": "v\x00"}]}) == {"a": ["xy", {"k": "v"}]}

    cat = FieldCatalog.build([], {})
    row = transform_ticket(
        {"id": 1, "subject": "ok", "custom_fields": [{"id": "not_int", "value": "skip"}, {"id": 99999, "value": "SECRET"}]},
        cat,
        synced_at=now,
        exclude_free_text=True,
    )
    assert row["custom_fields_json"] == "{}"

    h_rows, _ = transform_ticket_event(
        {"id": 10, "ticket_id": 1, "child_events": [{"id": 11, "event_type": "Change", "99999": "SECRET_HISTORY"}]},
        cat,
        synced_at=now,
        exclude_free_text=True,
    )
    assert h_rows[0]["new_value"] is None

    org = transform_organization(
        {"id": 2, "name": "Acme", "organization_fields": {"secret_note": "PRIVATE"}},
        synced_at=now,
        exclude_free_text=True,
    )
    assert org["organization_fields_json"] == "{}"

    sr = transform_satisfaction_rating(
        {"id": 3, "ticket_id": 1, "score": "bad", "comment": "PII", "reason": "SECRET_REASON", "reason_id": 5},
        synced_at=now,
        exclude_free_text=True,
    )
    assert sr["comment"] is None
    assert sr["reason"] is None
    assert sr["reason_id"] == 5


@respx.mock
def test_duplicate_ticket_ids_do_not_trip_free_tier_cap_and_empty_csat_sql(tmp_path: Path):
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    respx.get("https://acme.zendesk.com/api/v2/ticket_fields.json").mock(
        return_value=httpx.Response(200, json={"ticket_fields": [], "meta": {"has_more": False}})
    )
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        return_value=httpx.Response(200, json={"groups": [], "meta": {"has_more": False}})
    )
    batch1 = [{"id": i, "status": "open", "created_at": "2026-12-20T10:00:00Z", "updated_at": "2026-12-20T10:00:00Z"} for i in range(1, 601)]
    batch2 = [{"id": i, "status": "open", "created_at": "2026-12-20T10:00:00Z", "updated_at": "2026-12-20T11:00:00Z"} for i in range(1, 601)]
    respx.get("https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json").mock(
        side_effect=[
            httpx.Response(200, json={"tickets": batch1, "metric_sets": [], "after_cursor": "c1", "end_of_stream": False}),
            httpx.Response(200, json={"tickets": batch2, "metric_sets": [], "after_cursor": "c2", "end_of_stream": True}),
        ]
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/users/cursor.json").mock(
        return_value=httpx.Response(200, json={"users": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/organizations.json").mock(
        return_value=httpx.Response(200, json={"organizations": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json").mock(
        return_value=httpx.Response(200, json={"ticket_metric_events": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_events.json").mock(
        return_value=httpx.Response(200, json={"ticket_events": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(200, json={"satisfaction_ratings": [], "meta": {"has_more": False}})
    )

    out_dir = tmp_path / "out"
    ent = verify_license_key(None)
    dest = ParquetDestination(out_dir, partition_by_month=True)
    with ZendeskClient("acme", client_id="c", client_secret="s", sleep_fn=lambda _: None) as client:
        res = run_sync(client, dest, ent, SyncConfig(dest_name="parquet"))
    dest.close()

    # 600 unique tickets updated twice MUST NOT hit the 1,000-ticket cap!
    assert res.truncated is False
    assert res.exit_code == 0
    assert (out_dir / "satisfaction_ratings" / "part-00000.parquet").exists()

    con = duckdb.connect()
    csat_sql = (REPO_ROOT / "sql" / "csat_by_group_and_tag.sql").read_text(encoding="utf-8").replace("./out", str(out_dir))
    assert con.execute(csat_sql).fetchall() == []
    con.close()


def test_sql_reopened_sla_and_null_backlog_and_calendar_avg(tmp_path: Path):
    now = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
    out_dir = tmp_path / "out"
    dest = ParquetDestination(out_dir, partition_by_month=True)
    cat = FieldCatalog.build([], {})
    t_schema = build_table_schema("tickets", cat)
    m_schema = build_table_schema("ticket_metrics")
    me_schema = build_table_schema("ticket_metric_events")
    g_schema = build_table_schema("groups")
    h_schema = build_table_schema("ticket_field_history")

    dest.write_chunk("tickets", [
        transform_ticket({"id": 1, "status": "open", "created_at": "2027-01-01T10:00:00Z"}, cat, synced_at=now),
        transform_ticket({"id": 2, "status": "open", "created_at": None}, cat, synced_at=now),
    ], t_schema)
    dest.flush_stream("tickets")
    dest.write_chunk("ticket_metrics", [], m_schema)
    dest.ensure_empty_table("ticket_metrics", m_schema)
    dest.write_chunk("groups", [], g_schema)
    dest.ensure_empty_table("groups", g_schema)
    dest.write_chunk("ticket_field_history", [], h_schema)
    dest.ensure_empty_table("ticket_field_history", h_schema)

    dest.write_chunk("ticket_metric_events", [
        transform_ticket_metric_event({"id": 1, "ticket_id": 1, "metric": "requester_wait_time", "instance_id": 0, "type": "activate", "time": "2027-01-01T08:00:00Z"}, synced_at=now),
        transform_ticket_metric_event({"id": 2, "ticket_id": 1, "metric": "requester_wait_time", "instance_id": 0, "type": "apply_sla", "time": "2027-01-01T08:00:00Z", "sla": {"target": 60, "target_in_seconds": 3600, "business_hours": False, "policy": {"id": 1, "title": "Cal SLA"}}}, synced_at=now),
        transform_ticket_metric_event({"id": 3, "ticket_id": 1, "metric": "requester_wait_time", "instance_id": 0, "type": "fulfill", "time": "2027-01-01T08:20:00Z"}, synced_at=now),
        transform_ticket_metric_event({"id": 4, "ticket_id": 1, "metric": "requester_wait_time", "instance_id": 0, "type": "activate", "time": "2027-01-01T09:40:00Z"}, synced_at=now),
        transform_ticket_metric_event({"id": 5, "ticket_id": 1, "metric": "requester_wait_time", "instance_id": 0, "type": "update_status", "time": "2027-01-01T10:00:00Z", "status": {"calendar": 80, "business": 20}}, synced_at=now),
    ], me_schema)
    dest.flush_stream("ticket_metric_events")
    dest.close()

    con = duckdb.connect()
    sql_dir = REPO_ROOT / "sql"
    con.execute((sql_dir / "ticket_sla_metrics_view.sql").read_text(encoding="utf-8").replace("./out", str(out_dir)))
    row = con.execute("SELECT is_fulfilled, is_in_flight, sla_state FROM ticket_sla_metrics").fetchone()
    assert row == (False, True, "active")

    parity = con.execute((sql_dir / "sla_compliance_explore_parity.sql").read_text(encoding="utf-8").replace("./out", str(out_dir))).fetchone()
    # avg_elapsed_minutes should use calendar_minutes (80.0) when sla_business_hours = FALSE
    assert parity[9] == 80.0

    aging = con.execute((sql_dir / "reopen_rate_and_backlog_aging.sql").read_text(encoding="utf-8").replace("./out", str(out_dir))).fetchall()
    buckets = {r[1]: r[2] for r in aging if r[0] == "backlog_aging"}
    assert buckets.get("00_unknown") == 1
    con.close()


def test_snowflake_pk_lookup_and_license_bool_and_audit_floor():
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.__exit__.return_value = False
    conn = MagicMock()
    conn.cursor.return_value = cur
    dest = SnowflakeDestination(database="ANALYTICS", schema="ZENDESK", conn=conn)
    dest._ensure_table("ANALYTICS.ZENDESK.TICKETS", pa.schema([pa.field("ticket_id", pa.int64())]))
    executed = [" ".join(str(a[0]).split()) for a, _ in cur.execute.call_args_list]
    assert any('"TICKET_ID" NUMBER(38,0) PRIMARY KEY' in q for q in executed)

    priv = Ed25519PrivateKey.generate()
    pub_b64 = base64.b64encode(priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)).decode("ascii")
    payload = {
        "tier": "starter",
        "org": "Acme",
        "max_subdomains": True,
        "expires_at": (datetime.now(timezone.utc) + timedelta(days=30)).isoformat(),
    }
    p_b64 = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    sig_b64 = base64.urlsafe_b64encode(priv.sign(p_b64.encode())).rstrip(b"=").decode()
    ent = verify_license_key(f"ZP1.{p_b64}.{sig_b64}", public_key_b64=pub_b64)
    # Boolean True MUST NOT override Starter's max_subdomains=1
    assert ent.max_subdomains == 1 and type(ent.max_subdomains) is int

    assert estimate_fivetran_monthly_usd(0) == 0.0
    assert estimate_fivetran_monthly_usd(1_000) == 5.0
    assert estimate_fivetran_monthly_usd(800_000) == 400.0


def test_cli_help_shows_envvars():
    runner = CliRunner()
    res = runner.invoke(cli_main, ["doctor", "--help"])
    assert res.exit_code == 0
    assert "ZENDESK_SUBDOMAIN" in res.output
    assert "ZENDESK_CLIENT_ID" in res.output
    assert "ZENDESK_CLIENT_SECRET" in res.output
    res_sync = runner.invoke(cli_main, ["sync", "--help"])
    assert "ZENDESKPIPE_S3_URI" in res_sync.output
    assert "SNOWFLAKE_ACCOUNT" in res_sync.output
