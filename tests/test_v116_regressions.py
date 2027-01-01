"""Pass-7 surgical regression tests for ZendeskPipe v1.1.6."""

from __future__ import annotations

import base64
import builtins
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import httpx
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
import respx
from click.testing import CliRunner
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from zendeskpipe.audit import run_audit
from zendeskpipe.cli import _redact_secrets, main as cli_main
from zendeskpipe.destinations.bigquery import BigQueryDestination, _check_bq_ref
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import PostgresDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.destinations.snowflake import SnowflakeDestination
from zendeskpipe.license import LicenseEntitlements, LicenseError, verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import build_table_schema
from zendeskpipe.zendesk_client import (
    IncrementalPage,
    ZendeskAPIError,
    ZendeskAuthError,
    ZendeskClient,
)

NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
SK = "https://acme.zendesk.com::all"


def _ent(tier: str, max_tickets: int | None) -> LicenseEntitlements:
    return LicenseEntitlements(
        tier=tier,
        org="Test Co",
        max_tickets=max_tickets,
        max_subdomains=1,
        allowed_destinations=("parquet", "s3", "postgres", "bigquery", "snowflake"),
        days_until_expiry=30,
        license_fingerprint=f"fp-{tier}",
    )


class _StubClient:
    subdomain = "acme"
    contacted_hosts = ["acme.zendesk.com"]

    def __init__(
        self,
        *,
        ticket_pages=None,
        user_pages=None,
        org_pages=None,
        tme_pages=None,
        te_pages=None,
        sr_pages=None,
        fail_users=None,
    ) -> None:
        self.ticket_pages = ticket_pages
        self.user_pages = user_pages
        self.org_pages = org_pages
        self.tme_pages = tme_pages
        self.te_pages = te_pages
        self.sr_pages = sr_pages
        self.fail_users = fail_users
        self.calls: dict[str, list[dict]] = {}

    def fetch_ticket_fields(self):
        return []

    def fetch_groups(self):
        return []

    def _rec(self, name: str, kw: dict) -> None:
        self.calls.setdefault(name, []).append(dict(kw))

    def iter_tickets_cursor(self, **kw):
        self._rec("tickets", kw)
        if self.ticket_pages is not None:
            yield from self.ticket_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_users_cursor(self, **kw):
        self._rec("users", kw)
        if self.fail_users is not None:
            raise self.fail_users
        if self.user_pages is not None:
            yield from self.user_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_organizations(self, **kw):
        self._rec("organizations", kw)
        if self.org_pages is not None:
            yield from self.org_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_metric_events(self, **kw):
        self._rec("ticket_metric_events", kw)
        if self.tme_pages is not None:
            yield from self.tme_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_events(self, **kw):
        self._rec("ticket_events", kw)
        if self.te_pages is not None:
            yield from self.te_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_satisfaction_ratings(self, **kw):
        self._rec("satisfaction_ratings", kw)
        if self.sr_pages is not None:
            yield from self.sr_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)


def test_h1a_free_exit_0_then_paid_resets_to_epoch_0(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    c1 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_FREE_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=[
            IncrementalPage(
                items=[{"id": 10, "name": "Alice"}],
                after_cursor="U_FREE_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ],
    )
    r1 = run_sync(c1, dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r1.exit_code == 0
    saved = dest.load_state().source_entry(SK)
    assert saved.get("checkpoint_tier") == "free"
    assert "initial_start_epoch" not in saved

    # Paid upgrade without --full-refresh must reset Free's 30-day checkpoints
    c2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_PAID_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ]
    )
    r2 = run_sync(c2, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 0
    assert c2.calls["tickets"][0]["start_time"] == 0
    assert c2.calls["tickets"][0]["after_cursor"] is None
    assert c2.calls["users"][0]["start_time"] == 0
    assert c2.calls["users"][0]["after_cursor"] is None
    assert dest.load_state().source_entry(SK).get("checkpoint_tier") == "starter"
    dest.close()


def test_h1b_free_exit3_then_exit2_then_paid_resets(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    entry = state.source_entry(SK)
    entry["initial_start_epoch"] = int(time.time()) - 30 * 86400
    entry["initial_start_tier"] = "free"
    entry["checkpoint_tier"] = "free"
    state.set_cursor_stream(SK, "tickets", "T_FREE_PARTIAL", completed=False, rows_last_run=1)
    dest.save_state(state)

    # Free Run 2 hits max_tickets -> exit 2 (truncated), must preserve checkpoint_tier="free"
    c2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[
                    {"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                    {"id": 2, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                ],
                after_cursor="T_FREE_TRUNC",
                end_of_stream=False,
                is_final=False,
            )
        ]
    )
    r2 = run_sync(c2, dest, _ent("free", 1), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 2
    assert r2.truncated is True
    assert dest.load_state().source_entry(SK).get("checkpoint_tier") == "free"

    # Paid Run 3 without --full-refresh must reset cleanly to epoch 0
    c3 = _StubClient()
    r3 = run_sync(c3, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r3.exit_code == 0
    assert c3.calls["tickets"][0]["start_time"] == 0
    assert c3.calls["tickets"][0]["after_cursor"] is None
    dest.close()


def test_h1c_free_child_page_cap_sets_exit_2_and_truncated(tmp_path: Path, capsys):
    dest = ParquetDestination(tmp_path / "out")
    u_pages = [
        IncrementalPage(
            items=[{"id": i, "name": f"U{i}"}],
            after_cursor=f"U_CUR_{i}",
            end_of_stream=False,
            is_final=(i == 5),
        )
        for i in range(1, 6)
    ]
    c = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T1",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=u_pages,
    )
    res = run_sync(c, dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert res.exit_code == 2
    assert res.truncated is True
    assert "Reached Free Sandbox page cap on 'users'" in capsys.readouterr().err
    dest.close()


def test_h2_mid_sync_crash_persists_metadata_and_prevents_split_brain(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    t_before = int(time.time())
    c1 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_CRASH_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ],
        fail_users=ZendeskAPIError("HTTP 500 boom", status_code=500),
    )
    with pytest.raises(ZendeskAPIError, match="HTTP 500 boom"):
        run_sync(c1, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=30))

    crashed_entry = dest.load_state().source_entry(SK)
    assert crashed_entry["initial_since_days"] == 30
    assert crashed_entry["checkpoint_tier"] == "starter"
    saved_start = crashed_entry["initial_start_epoch"]
    assert abs(saved_start - (t_before - 30 * 86400)) < 120

    # Changing --since-days after mid-sync crash is rejected
    with pytest.raises(ValueError, match="Cannot widen --since-days"):
        run_sync(_StubClient(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    with pytest.raises(ValueError, match="Cannot narrow --since-days"):
        run_sync(_StubClient(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=7))

    # Resuming without --since-days starts users at saved 30d epoch (no split-brain epoch 0)
    c2 = _StubClient()
    r2 = run_sync(c2, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 0
    assert c2.calls["users"][0]["start_time"] == saved_start
    dest.close()


@respx.mock
def test_h3_audit_raises_on_401_and_m3_rejects_huge_days():
    respx.get("https://acme.zendesk.com/api/v2/tickets/count.json").mock(
        return_value=httpx.Response(401, json={"error": "Couldn't authenticate you"})
    )
    with ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="BAD") as client:
        with pytest.raises(ZendeskAuthError):
            run_audit(client, days=30)
        with pytest.raises(ValueError, match="between 1 and 3650"):
            run_audit(client, days=10_000)

    res = CliRunner().invoke(
        cli_main,
        ["audit", "--subdomain", "acme", "--auth-mode", "api-token", "--email", "a@b.com", "--api-token", "BAD", "--days", "10000"],
    )
    assert res.exit_code == 2


def test_h4_and_m6_parquet_and_s3_refuse_populated_root_delete_and_survive_corrupt_stub(tmp_path: Path):
    # Local Parquet
    p_dir = tmp_path / "local"
    p_unpart = ParquetDestination(p_dir, partition_by_month=False)
    t_schema = build_table_schema("tickets")
    p_unpart.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "KeepMe", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    p_unpart.flush_stream("tickets")
    p_unpart.close()

    p_part = ParquetDestination(p_dir, partition_by_month=True)
    p_part.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Refusing to delete populated unpartitioned file"):
        p_part.flush_stream("tickets")
    assert (p_dir / "tickets" / "part-00000.parquet").exists()
    p_part.close()

    # S3 Parquet (via SubTreeFileSystem)
    s3_root = tmp_path / "s3"
    s3_root.mkdir()
    sub_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())
    s3_unpart = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=False)
    s3_unpart.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "KeepMeS3", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    s3_unpart.flush_stream("tickets")
    s3_unpart.close()

    s3_part = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=True)
    s3_part.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "NewS3", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Refusing to delete populated unpartitioned file"):
        s3_part.flush_stream("tickets")
    assert (s3_root / "bkt" / "zp" / "tickets" / "part-00000.parquet").exists()
    s3_part.close()

    # M6: Corrupt year=unknown/month=unknown stub does not crash S3ParquetDestination
    s3_root2 = tmp_path / "s3_corrupt"
    unk_dir = s3_root2 / "bkt" / "zp" / "tickets" / "year=unknown" / "month=unknown"
    unk_dir.mkdir(parents=True)
    (unk_dir / "part-00000.parquet").write_bytes(b"not-parquet")
    sub_fs2 = pafs.SubTreeFileSystem(str(s3_root2), pafs.LocalFileSystem())
    s3_c = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs2, partition_by_month=True)
    s3_c.write_chunk(
        "tickets",
        [{"ticket_id": 9, "subject": "Ok", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    s3_c.flush_stream("tickets")
    assert (s3_root2 / "bkt" / "zp" / "tickets" / "year=2025" / "month=03" / "part-00000.parquet").exists()
    s3_c.close()

    # 0-row legacy stub is still cleaned up
    p_empty = tmp_path / "local_empty"
    pe = ParquetDestination(p_empty, partition_by_month=False)
    pe.ensure_empty_table("tickets", t_schema)
    pe.close()
    assert (p_empty / "tickets" / "part-00000.parquet").exists()
    pe2 = ParquetDestination(p_empty, partition_by_month=True)
    pe2.write_chunk(
        "tickets",
        [{"ticket_id": 5, "subject": "Ok", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 4, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 4, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    pe2.flush_stream("tickets")
    assert not (p_empty / "tickets" / "part-00000.parquet").exists()
    pe2.close()


def test_m1_lookback_cursor_epoch_zero_is_active_checkpoint(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    e = state.source_entry(SK)
    e["initial_start_epoch"] = 0
    e["initial_start_tier"] = "starter"
    sr = state.get_stream(SK, "satisfaction_ratings")
    sr["watermark_epoch"] = 0
    sr["completed"] = False
    sr["lookback_cursor_epoch"] = 0
    dest.save_state(state)

    with pytest.raises(ValueError, match="Cannot narrow --since-days"):
        run_sync(_StubClient(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=7))

    # Also triggers Free -> Paid reset
    e["initial_start_tier"] = "free"
    e["checkpoint_tier"] = "free"
    dest.save_state(state)
    c = _StubClient()
    res = run_sync(c, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert res.exit_code == 0
    assert c.calls["satisfaction_ratings"][0]["start_time"] == 0
    dest.close()


def test_m2_csat_no_lookback_on_fresh_run_and_resumes_via_next_link(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    c1 = _StubClient()
    r1 = run_sync(c1, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=30))
    assert r1.exit_code == 0
    assert c1.calls["satisfaction_ratings"][0]["apply_lookback"] is False

    # Incomplete CSAT run with next_link resumes directly from next_link without lookback
    state = dest.load_state()
    sr = state.get_stream(SK, "satisfaction_ratings")
    sr["completed"] = False
    sr["next_link"] = "https://acme.zendesk.com/api/v2/satisfaction_ratings.json?page[after]=CBP_TOK"
    dest.save_state(state)

    c2 = _StubClient()
    r2 = run_sync(c2, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 0
    assert c2.calls["satisfaction_ratings"][0]["next_link"].endswith("CBP_TOK")
    assert c2.calls["satisfaction_ratings"][0]["apply_lookback"] is False
    assert "next_link" not in dest.load_state().get_stream(SK, "satisfaction_ratings")
    dest.close()


def test_m4_postgres_skips_create_schema_when_exists_and_closes_on_init_error(monkeypatch):
    executed: list[str] = []
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.fetchone.return_value = (1,)
    cur.execute.side_effect = lambda q, *a: executed.append(str(q))
    conn = MagicMock()
    conn.cursor.return_value = cur
    PostgresDestination("postgresql://unused", schema="zendesk", conn=conn)
    assert any("pg_namespace" in q for q in executed)
    assert not any("CREATE SCHEMA" in q for q in executed)

    # Owned connection closed if init DDL fails
    bad_cur = MagicMock()
    bad_cur.__enter__.return_value = bad_cur
    bad_cur.execute.side_effect = RuntimeError("init boom")
    bad_conn = MagicMock()
    bad_conn.cursor.return_value = bad_cur
    monkeypatch.setattr("zendeskpipe.destinations.postgres.psycopg.connect", lambda *a, **kw: bad_conn)
    with pytest.raises(RuntimeError, match="init boom"):
        PostgresDestination("postgresql://unused", schema="zendesk")
    bad_conn.rollback.assert_called_once()
    bad_conn.close.assert_called_once()


def test_m5_ticket_sla_metrics_unmeasured_is_in_flight_false(tmp_path: Path):
    out = tmp_path / "out"
    dest = ParquetDestination(out)
    tme_schema = build_table_schema("ticket_metric_events")
    dest.write_chunk(
        "ticket_metric_events",
        [
            {
                "event_id": 1,
                "ticket_id": 42,
                "metric": "first_reply_time",
                "instance_id": 0,
                "event_type": "apply_sla",
                "event_time": datetime(2027, 1, 1, 10, 0, tzinfo=timezone.utc),
                "sla_policy_id": 100,
                "sla_policy_title": "Standard",
                "sla_target_minutes": 60.0,
                "sla_target_seconds": 3600,
                "sla_business_hours": True,
                "synced_at": NOW,
            }
        ],
        tme_schema,
    )
    dest.flush_stream("ticket_metric_events")
    dest.close()

    sql_path = Path(__file__).resolve().parent.parent / "sql" / "ticket_sla_metrics_view.sql"
    sql_text = sql_path.read_text(encoding="utf-8").replace("./out/", f"{out.as_posix()}/")
    con = duckdb.connect()
    con.execute(sql_text)
    row = con.execute(
        "SELECT ticket_id, sla_state, is_fulfilled, is_paused, is_in_flight FROM ticket_sla_metrics"
    ).fetchone()
    assert row == (42, "unmeasured", False, False, False)


def test_m7_and_m8_cli_optional_extras_and_non_finite_budget(monkeypatch):
    runner = CliRunner()
    # M8: nan and inf rejected with exit code 2
    for bad in ("nan", "inf", "-inf"):
        r = runner.invoke(
            cli_main,
            ["sync", "--subdomain", "acme", "--client-id", "c", "--client-secret", "s", "--max-runtime-minutes", bad],
        )
        assert r.exit_code == 2

    # M7: optional extra hints actually fire when third-party import is missing inside __init__
    real_import = builtins.__import__

    def _block_google(name, *args, **kwargs):
        if name == "google.cloud" or name.startswith("google.cloud."):
            raise ModuleNotFoundError("No module named 'google'", name="google")
        return real_import(name, *args, **kwargs)

    def _block_sf(name, *args, **kwargs):
        if name == "snowflake.connector" or name.startswith("snowflake."):
            raise ModuleNotFoundError("No module named 'snowflake'", name="snowflake")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _block_google)
    r_bq = runner.invoke(
        cli_main,
        ["sync", "--subdomain", "acme", "--client-id", "c", "--client-secret", "s", "--dest", "bigquery", "--bq-project", "myproj"],
    )
    assert r_bq.exit_code == 2
    assert "zendeskpipe[bigquery]" in r_bq.output

    monkeypatch.setattr(builtins, "__import__", _block_sf)
    r_sf = runner.invoke(
        cli_main,
        [
            "sync",
            "--subdomain", "acme", "--client-id", "c", "--client-secret", "s",
            "--dest", "snowflake",
            "--sf-account", "acct", "--sf-user", "u", "--sf-database", "db", "--sf-warehouse", "wh",
        ],
    )
    assert r_sf.exit_code == 2
    assert "zendeskpipe[snowflake]" in r_sf.output


def test_m9_action_yml_workspace_with_glob_chars(tmp_path: Path):
    action_text = (Path(__file__).resolve().parent.parent / "action.yml").read_text(encoding="utf-8")
    ws = tmp_path / "my ws [1]"
    keys = ws / "keys"
    keys.mkdir(parents=True)
    key_file = keys / "sf.p8"
    key_file.write_text("DUMMY", encoding="utf-8")

    # Verify lines using quoted prefix stripping are present and bash -n passes
    assert '"/data/${CRED_ABS#"${WORKSPACE}/"}"' in action_text
    assert '"/data/${KEY_ABS#"${WORKSPACE}/"}"' in action_text

    script = f"""
set -euo pipefail
WORKSPACE="$(realpath "{ws}")"
KEY_ABS="$(realpath "{key_file}")"
case "${{KEY_ABS}}" in
  "${{WORKSPACE}}/"*)
    OUT="/data/${{KEY_ABS#"${{WORKSPACE}}/"}}"
    ;;
  *)
    OUT="WRONG"
    ;;
esac
echo "$OUT"
"""
    proc = subprocess.run(["bash", "-c", script], check=True, capture_output=True, text=True)
    assert proc.stdout.strip() == "/data/keys/sf.p8"


def test_low_cleanups_license_redaction_bq_ref_and_finally_masking():
    # Strict base64url + canonical fingerprint + invalid truthy subdomain
    sk = Ed25519PrivateKey.generate()
    pub_b64 = base64.urlsafe_b64encode(sk.public_key().public_bytes_raw()).decode("ascii").rstrip("=")
    payload = {"tier": "starter", "org": "Acme", "expires_at": "2030-01-01T00:00:00Z", "subdomain": "acme"}
    payload_b64 = base64.urlsafe_b64encode(json.dumps(payload).encode("utf-8")).decode("ascii").rstrip("=")
    sig_b64 = base64.urlsafe_b64encode(sk.sign(payload_b64.encode("ascii"))).decode("ascii").rstrip("=")
    good_key = f"ZP1.{payload_b64}.{sig_b64}"
    ent = verify_license_key(good_key, public_key_b64=pub_b64, subdomain="acme")
    assert ent.tier == "starter"
    with pytest.raises(LicenseError, match="Invalid base64url"):
        verify_license_key(f"{good_key}!!!!", public_key_b64=pub_b64)
    with pytest.raises(LicenseError, match="scoped to subdomain"):
        verify_license_key(good_key, public_key_b64=pub_b64, subdomain="...")

    # Escaped quote in libpq password
    assert "barsecret" not in _redact_secrets(r"conninfo host=db password='foo\'barsecret' user=app")

    # BigQuery 4-part non-domain ref rejected
    with pytest.raises(ValueError, match="Unsafe BigQuery"):
        _check_bq_ref("a.b.c.d")

    # Snowflake finally cleanup does not mask original MERGE error
    sf = object.__new__(SnowflakeDestination)
    sf.database = "DB"
    sf.schema = "SC"
    sf._staging_tables = {"tickets": "ZP_STG_T"}
    sf._schemas = {"tickets": build_table_schema("tickets")}
    sf._ensured_cols = {"ZP_STG_T": set()}
    sf._target_types = {}
    sf_cur = MagicMock()
    sf_cur.__enter__.return_value = sf_cur
    sf_cur.execute.side_effect = [RuntimeError("ORIG_MERGE_ERR"), ConnectionError("DROP_ERR")]
    sf_conn = MagicMock()
    sf_conn.cursor.return_value = sf_cur
    sf.conn = sf_conn
    with pytest.raises(RuntimeError, match="ORIG_MERGE_ERR"):
        sf.flush_stream("tickets")

    # BigQuery finally cleanup does not mask original MERGE error
    bq = object.__new__(BigQueryDestination)
    bq.project = "proj"
    bq.dataset = "ds"
    bq._staging_tables = {"tickets": "proj.ds.stg"}
    bq._schemas = {"tickets": build_table_schema("tickets")}
    bq._target_types = {}
    bq_client = MagicMock()
    bq_client.query.side_effect = RuntimeError("ORIG_BQ_ERR")
    bq_client.delete_table.side_effect = ConnectionError("BQ_DROP_ERR")
    bq.client = bq_client
    with pytest.raises(RuntimeError, match="ORIG_BQ_ERR"):
        bq.flush_stream("tickets")
