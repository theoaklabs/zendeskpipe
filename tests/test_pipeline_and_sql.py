"""Tests for pipeline orchestration, Free Sandbox caps, CLI, action.yml, and DuckDB SQL pack."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb
import httpx
import respx
from click.testing import CliRunner

from zendeskpipe.cli import main as cli_main
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.license import verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.zendesk_client import ZendeskClient

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_action_yml_description_under_125_chars():
    action_text = (REPO_ROOT / "action.yml").read_text(encoding="utf-8")
    desc_line = [ln for ln in action_text.splitlines() if ln.startswith("description:")][0]
    desc = desc_line.split(":", 1)[1].strip().strip('"').strip("'")
    assert 10 <= len(desc) < 125, f"action.yml description length={len(desc)}: {desc}"


@respx.mock
def test_pipeline_free_sandbox_cap_and_duckdb_sql_starter_pack(tmp_path: Path):
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    respx.get("https://acme.zendesk.com/api/v2/ticket_fields.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "ticket_fields": [
                    {
                        "id": 101,
                        "title": "Product",
                        "type": "tagger",
                        "removable": True,
                        "active": True,
                        "position": 1,
                        "custom_field_options": [{"name": "ZendeskPipe", "value": "zp"}],
                    }
                ],
                "meta": {"has_more": False},
                "links": {"next": None},
            },
        )
    )
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "groups": [{"id": 10, "name": "Tier 1", "default": True, "is_public": True, "deleted": False}],
                "meta": {"has_more": False},
                "links": {"next": None},
            },
        )
    )
    # Plan-gated 403 on sla_policies must skip gracefully!
    respx.get("https://acme.zendesk.com/api/v2/slas/policies.json").mock(
        return_value=httpx.Response(403, json={"error": "Forbidden"})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "tickets": [
                    {
                        "id": 1,
                        "subject": "Test Ticket",
                        "status": "solved",
                        "priority": "normal",
                        "group_id": 10,
                        "organization_id": 50,
                        "custom_fields": [{"id": 101, "value": "zp"}],
                        "created_at": "2026-12-10T10:00:00Z",
                        "updated_at": "2026-12-10T11:00:00Z",
                    }
                ],
                "metric_sets": [
                    {
                        "id": 1001,
                        "ticket_id": 1,
                        "reopens": 1,
                        "replies": 2,
                        "reply_time_in_minutes": {"calendar": 15, "business": 15},
                        "full_resolution_time_in_minutes": {"calendar": 60, "business": 60},
                    }
                ],
                "after_cursor": "cur1",
                "end_of_stream": True,
            },
        )
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/users/cursor.json").mock(
        return_value=httpx.Response(
            200,
            json={"users": [{"id": 5, "name": "Agent", "email": "a@acme.com", "role": "agent"}], "end_of_stream": True},
        )
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/organizations.json").mock(
        return_value=httpx.Response(
            200,
            json={"organizations": [{"id": 50, "name": "Acme Org"}], "end_of_stream": True, "end_time": 1797600000},
        )
    )
    # Include BOTH a `measure` row AND a legitimate instance_id=0 `resolution_time` cycle!
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "ticket_metric_events": [
                    {"id": 1, "ticket_id": 1, "metric": "reply_time", "instance_id": 0, "type": "measure", "time": "2026-12-10T10:00:00Z"},
                    {"id": 2, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "type": "activate", "time": "2026-12-10T10:00:00Z"},
                    {"id": 3, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "type": "apply_sla", "time": "2026-12-10T10:00:00Z", "sla": {"target": 120, "target_in_seconds": 7200, "business_hours": True, "policy": {"id": 9, "title": "Default SLA"}}},
                    {"id": 4, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "type": "fulfill", "time": "2026-12-10T11:00:00Z"},
                    {"id": 5, "ticket_id": 1, "metric": "resolution_time", "instance_id": 0, "type": "update_status", "time": "2026-12-10T11:00:00Z", "status": {"calendar": 60, "business": 60}},
                ],
                "end_of_stream": True,
                "end_time": 1797600000,
            },
        )
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_events.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "ticket_events": [
                    {
                        "id": 77,
                        "ticket_id": 1,
                        "updater_id": 5,
                        "timestamp": 1796896800,
                        "generated_timestamp": 1796896800,
                        "child_events": [
                            {"id": 78, "event_type": "Create", "via": "Mail", "status": "open"},
                            {"id": 79, "event_type": "Change", "via": "Web", "status": "solved"},
                        ],
                    }
                ],
                "end_of_stream": True,
                "end_time": 1797600000,
            },
        )
    )
    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "satisfaction_ratings": [
                    {"id": 500, "ticket_id": 1, "group_id": 10, "score": "good", "created_at": "2026-12-10T12:00:00Z"}
                ],
                "meta": {"has_more": False},
                "links": {"next": None},
            },
        )
    )

    out_dir = tmp_path / "out"
    ent = verify_license_key(None)
    dest = ParquetDestination(out_dir, partition_by_month=True)
    with ZendeskClient("acme", client_id="c", client_secret="s", sleep_fn=lambda _: None) as client:
        res = run_sync(client, dest, ent, SyncConfig(dest_name="parquet"))
    dest.close()

    assert res.exit_code == 0
    assert "sla_policies" in res.skipped_streams
    assert res.effective_since_days == 30
    assert res.contacted_hosts == ["acme.zendesk.com"]

    # Execute ALL 6 SQL starter queries against real Parquet output via DuckDB!
    con = duckdb.connect()
    sql_dir = REPO_ROOT / "sql"
    view_sql = (sql_dir / "ticket_sla_metrics_view.sql").read_text(encoding="utf-8").replace("./out", str(out_dir))
    con.execute(view_sql)

    sla_rows = con.execute("SELECT metric, instance_id, sla_state, business_minutes FROM ticket_sla_metrics").fetchall()
    # Phantom `reply_time` measure row MUST be filtered out; legitimate `resolution_time` instance_id=0 MUST be kept!
    assert sla_rows == [("resolution_time", 0, "achieved", 60)]

    for name in (
        "sla_compliance_explore_parity.sql",
        "reply_and_resolution_percentiles.sql",
        "reopen_rate_and_backlog_aging.sql",
        "csat_by_group_and_tag.sql",
        "custom_field_and_mar_breakdown.sql",
    ):
        q = (sql_dir / name).read_text(encoding="utf-8").replace("./out", str(out_dir))
        rows = con.execute(q).fetchall()
        assert len(rows) >= 1, f"{name} returned no rows"
    con.close()


@respx.mock
def test_cli_audit_and_doctor_and_check_license():
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800, "scope": "read"})
    )
    respx.get("https://acme.zendesk.com/api/v2/tickets/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": 80_000}})
    )
    respx.get("https://acme.zendesk.com/api/v2/users/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": 5_000}})
    )
    respx.get("https://acme.zendesk.com/api/v2/organizations/count.json").mock(
        return_value=httpx.Response(200, json={"count": {"value": 200}})
    )
    respx.get("https://acme.zendesk.com/api/v2/search/count.json").mock(
        return_value=httpx.Response(200, json={"count": 40_000})
    )
    respx.get("https://acme.zendesk.com/api/v2/ticket_fields.json").mock(
        return_value=httpx.Response(200, json={"ticket_fields": [], "meta": {"has_more": False}})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_events.json").mock(
        return_value=httpx.Response(200, json={"ticket_events": [], "end_of_stream": True, "end_time": 1797600000})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json").mock(
        return_value=httpx.Response(200, json={"ticket_metric_events": [], "end_of_stream": True, "end_time": 1797600000})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json").mock(
        return_value=httpx.Response(200, json={"tickets": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/users/cursor.json").mock(
        return_value=httpx.Response(200, json={"users": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/organizations.json").mock(
        return_value=httpx.Response(200, json={"organizations": [], "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        return_value=httpx.Response(200, json={"groups": [], "meta": {"has_more": False}})
    )
    respx.get("https://acme.zendesk.com/api/v2/slas/policies.json").mock(
        return_value=httpx.Response(403, json={"error": "Forbidden"})
    )
    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(200, json={"satisfaction_ratings": [], "meta": {"has_more": False}})
    )

    runner = CliRunner()
    env = {"ZENDESK_SUBDOMAIN": "acme", "ZENDESK_CLIENT_ID": "c", "ZENDESK_CLIENT_SECRET": "s"}

    r_audit = runner.invoke(cli_main, ["audit", "--log-http-hosts"], env=env)
    assert r_audit.exit_code == 0, r_audit.output
    assert "EXCEEDED" in r_audit.output
    assert "Starter" in r_audit.output

    r_doc = runner.invoke(cli_main, ["doctor", "--log-http-hosts"], env=env)
    assert r_doc.exit_code == 0, r_doc.output
    assert "[SKIPPED_403_PLAN] sla_policies" in r_doc.output

    r_lic = runner.invoke(cli_main, ["check-license"])
    assert r_lic.exit_code == 0, r_lic.output
    assert "tier=free" in r_lic.output
