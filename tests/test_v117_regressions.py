"""Pass-8 surgical regression tests for ZendeskPipe v1.1.7."""

from __future__ import annotations

import builtins
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pyarrow.fs as pafs
import pytest
import respx
from click.testing import CliRunner

from zendeskpipe.cli import _redact_secrets, main as cli_main
from zendeskpipe.destinations.bigquery import (
    BigQueryDestination,
    _check_bq_ident,
    _check_bq_project,
    _check_bq_ref,
)
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import _check_ident as pg_check_ident
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.destinations.snowflake import (
    SnowflakeDestination,
    _check_ident as sf_check_ident,
)
from zendeskpipe.license import LicenseEntitlements
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import build_table_schema
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskAPIError, ZendeskClient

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

    def __init__(self, *, ticket_pages=None, user_pages=None) -> None:
        self.ticket_pages = ticket_pages
        self.user_pages = user_pages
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
        if self.user_pages is not None:
            yield from self.user_pages
        else:
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_organizations(self, **kw):
        self._rec("organizations", kw)
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_metric_events(self, **kw):
        self._rec("ticket_metric_events", kw)
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_ticket_events(self, **kw):
        self._rec("ticket_events", kw)
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    def iter_satisfaction_ratings(self, **kw):
        self._rec("satisfaction_ratings", kw)
        yield IncrementalPage(items=[], end_of_stream=True, is_final=True)


def test_m1_paid_truncated_run_preserves_partial_initial_start(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    saved_start = int(time.time()) - 90 * 86400
    state = SyncState()
    e = state.source_entry(SK)
    e["initial_start_epoch"] = saved_start
    e["initial_start_tier"] = "starter"
    e["checkpoint_tier"] = "starter"
    e["initial_since_days"] = 90
    state.set_cursor_stream(SK, "tickets", "T_10K", completed=False, rows_last_run=100)
    dest.save_state(state)

    # Paid run hits max_tickets -> exit 2 (truncated): must preserve initial_start_* metadata
    c2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[
                    {"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                    {"id": 2, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                ],
                after_cursor="T_NEW",
                end_of_stream=False,
                is_final=False,
            )
        ]
    )
    r2 = run_sync(c2, dest, _ent("starter", 1), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 2
    saved = dest.load_state().source_entry(SK)
    assert saved["initial_start_epoch"] == saved_start
    assert saved["initial_since_days"] == 90
    assert saved["checkpoint_tier"] == "starter"

    # Team upgrade must still reject narrowing --since-days 7 and resume users at 90d epoch
    with pytest.raises(ValueError, match="Cannot narrow --since-days"):
        run_sync(_StubClient(), dest, _ent("team", 250_000), SyncConfig(dest_name="parquet", since_days=7))
    c3 = _StubClient()
    r3 = run_sync(c3, dest, _ent("team", 250_000), SyncConfig(dest_name="parquet"))
    assert r3.exit_code == 0
    assert c3.calls["users"][0]["start_time"] == saved_start
    dest.close()


def test_m2_accidental_free_run_over_paid_state_keeps_paid_checkpoint_tier(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    c1 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_PAID_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=[
            IncrementalPage(
                items=[{"id": 10, "name": "Alice"}],
                after_cursor="U_PAID_CUR",
                end_of_stream=True,
                is_final=True,
            )
        ],
    )
    r1 = run_sync(c1, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r1.exit_code == 0
    assert dest.load_state().source_entry(SK)["checkpoint_tier"] == "starter"

    # Accidental Free run hitting max_tickets (exit 2) must keep checkpoint_tier="starter"
    c2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[
                    {"id": 2, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                    {"id": 3, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"},
                ],
                after_cursor="T_FREE",
                end_of_stream=False,
                is_final=False,
            )
        ]
    )
    r2 = run_sync(c2, dest, _ent("free", 1), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 2
    assert dest.load_state().source_entry(SK)["checkpoint_tier"] == "starter"

    # Accidental Free non-truncated run (exit 0) must also keep checkpoint_tier="starter"
    c2b = _StubClient()
    r2b = run_sync(c2b, dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r2b.exit_code == 0
    assert dest.load_state().source_entry(SK)["checkpoint_tier"] == "starter"

    # Next Paid run must resume from T_PAID_CUR and U_PAID_CUR without resetting
    c3 = _StubClient()
    r3 = run_sync(c3, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r3.exit_code == 0
    assert c3.calls["tickets"][0]["after_cursor"] == "T_PAID_CUR"
    assert c3.calls["users"][0]["after_cursor"] == "U_PAID_CUR"
    dest.close()


def test_m3_fail_closed_on_unreadable_root_stub(tmp_path: Path):
    t_schema = build_table_schema("tickets")

    # Local corrupt non-empty root file fails closed (NOT deleted)
    p_dir = tmp_path / "local_corrupt"
    root_dir = p_dir / "tickets"
    root_dir.mkdir(parents=True)
    root_file = root_dir / "part-00000.parquet"
    root_file.write_bytes(b"corrupt-data" * 100)
    dest = ParquetDestination(p_dir, partition_by_month=True)
    dest.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(RuntimeError, match="Cannot inspect existing unpartitioned file"):
        dest.flush_stream("tickets")
    assert root_file.exists()
    dest.close()

    # S3 transient read error fails closed (NOT deleted)
    s3_root = tmp_path / "s3_flaky"
    s3_tbl = s3_root / "bkt" / "zp" / "tickets"
    s3_tbl.mkdir(parents=True)
    s3_file = s3_tbl / "part-00000.parquet"
    s3_file.write_bytes(b"dummy")
    base_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())

    class _FlakyReadFS:
        def get_file_info(self, arg):
            return base_fs.get_file_info(arg)

        def open_input_file(self, path):
            raise OSError("Transient S3 503 SlowDown")

        def delete_file(self, path):
            raise AssertionError("Must not delete file on transient read error")

    s3_dest = S3ParquetDestination("s3://bkt/zp", filesystem=_FlakyReadFS(), partition_by_month=True)
    s3_dest.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(RuntimeError, match="Cannot inspect existing unpartitioned object"):
        s3_dest.flush_stream("tickets")
    assert s3_file.exists()
    s3_dest.close()


def test_m4_reverse_layout_switch_partitioned_to_unpartitioned_rejected(tmp_path: Path):
    t_schema = build_table_schema("tickets")

    # Local Parquet
    p_dir = tmp_path / "local_rev"
    p1 = ParquetDestination(p_dir, partition_by_month=True)
    p1.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "Old", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    p1.flush_stream("tickets")
    p1.close()

    p2 = ParquetDestination(p_dir, partition_by_month=False)
    p2.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "New", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 6, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets' from --partition-by-month to --no-partition-by-month"):
        p2.flush_stream("tickets")
    assert not (p_dir / "tickets" / "part-00000.parquet").exists()
    p2.close()

    # S3 Parquet
    s3_root = tmp_path / "s3_rev"
    s3_root.mkdir()
    sub_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())
    s1 = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=True)
    s1.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "Old", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    s1.flush_stream("tickets")
    s1.close()

    s2 = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=False)
    s2.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "New", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 6, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets' from --partition-by-month to --no-partition-by-month"):
        s2.flush_stream("tickets")
    assert not (s3_root / "bkt" / "zp" / "tickets" / "part-00000.parquet").exists()
    s2.close()


def test_m5_bigquery_close_swallows_cleanup_errors_and_cleans_remaining():
    bq = object.__new__(BigQueryDestination)
    bq._staging_tables = {"tickets": "p.d.s1", "users": "p.d.s2"}
    bq.client = MagicMock()
    bq.client.delete_table.side_effect = [ConnectionError("net down"), None]
    bq.close()
    assert bq.client.delete_table.call_count == 2
    assert bq._staging_tables == {}


def test_low1_regex_anchors_and_low2_snowflake_close_on_init_error(monkeypatch):
    with pytest.raises(ValueError):
        pg_check_ident("zendesk\n")
    with pytest.raises(ValueError):
        sf_check_ident("PUBLIC\n")
    with pytest.raises(ValueError):
        _check_bq_ident("tickets\n")
    with pytest.raises(ValueError):
        _check_bq_project("my-proj\n")
    with pytest.raises(ValueError):
        _check_bq_ref("my-proj.ds.tbl\n")
    with pytest.raises(ValueError):
        _check_bq_ref(".:proj.ds.tbl")

    # Snowflake __init__ closes owned conn on DDL failure
    bad_cur = MagicMock()
    bad_cur.__enter__.return_value = bad_cur
    bad_cur.execute.side_effect = RuntimeError("sf init boom")
    bad_conn = MagicMock()
    bad_conn.cursor.return_value = bad_cur
    fake_sf = MagicMock()
    fake_sf.connector.connect.return_value = bad_conn
    monkeypatch.setitem(__import__("sys").modules, "snowflake", fake_sf)
    monkeypatch.setitem(__import__("sys").modules, "snowflake.connector", fake_sf.connector)
    with pytest.raises(RuntimeError, match="sf init boom"):
        SnowflakeDestination(
            account="acct", user="u", database="db", schema="PUBLIC", warehouse="wh", password="pw"
        )
    bad_conn.close.assert_called_once()


def test_low3_cli_bigquery_namespace_importerror_and_low4_redaction(monkeypatch):
    real_import = builtins.__import__

    def _ns_importerror(name, *args, **kwargs):
        if name == "google.cloud" and args and args[2] and "bigquery" in args[2]:
            raise ImportError("cannot import name 'bigquery' from 'google.cloud'", name="google.cloud")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _ns_importerror)
    res = CliRunner().invoke(
        cli_main,
        ["sync", "--subdomain", "acme", "--client-id", "c", "--client-secret", "s", "--dest", "bigquery", "--bq-project", "myproj"],
    )
    assert res.exit_code == 2
    assert "zendeskpipe[bigquery]" in res.output

    # Unterminated quoted password= redacted
    assert "truncated_secret" not in _redact_secrets("host=db password='truncated_secret_no_quote")
    assert "truncated_secret" not in _redact_secrets('host=db password="truncated_secret_no_quote')

    # Doctor redacts secret straddling character 200 BEFORE truncating
    long_secret = "MY_SUPER_SECRET_TOKEN_999"
    long_err = ("x" * 195) + long_secret + " tail"
    monkeypatch.setattr(
        "zendeskpipe.cli._build_client",
        lambda *a, **kw: MagicMock(
            __enter__=lambda s: s,
            __exit__=lambda s, *e: False,
            subdomain="acme",
            ensure_auth=lambda: {"mode": "api-token"},
            probe_endpoints=lambda **k: [{"endpoint": "tickets_cursor", "status": "ERROR", "detail": long_err}],
            contacted_hosts=["acme.zendesk.com"],
        ),
    )
    d_res = CliRunner().invoke(
        cli_main,
        ["doctor", "--subdomain", "acme", "--auth-mode", "api-token", "--email", "a@b.com", "--api-token", long_secret, "--json-output"],
    )
    assert d_res.exit_code == 1
    assert "MY_SUPER" not in d_res.output
    assert "MY_" not in d_res.output


@respx.mock
def test_low5_csat_normalizes_next_link_and_low6_free_resume_effective_since_days(tmp_path: Path, capsys):
    # Low #5: _enforce_same_host return value is used (foreign /api/v2/ URL rewritten to same host)
    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(200, json={"satisfaction_ratings": [], "meta": {"has_more": False}})
    )
    with ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="tok") as client:
        pages = list(
            client.iter_satisfaction_ratings(
                next_link="https://other.zendesk.com/api/v2/satisfaction_ratings.json?page[after]=TOK1"
            )
        )
    assert len(pages) == 1
    assert client.contacted_hosts == ["acme.zendesk.com"]

    # Low #6: Free resume after --since-days 7 reports effective_since_days=7 without logging 30d default
    dest = ParquetDestination(tmp_path / "out")
    state = SyncState()
    e = state.source_entry(SK)
    e["initial_start_epoch"] = int(time.time()) - 7 * 86400
    e["initial_start_tier"] = "free"
    e["checkpoint_tier"] = "free"
    e["initial_since_days"] = 7
    state.set_cursor_stream(SK, "tickets", "T_FREE_7D", completed=False, rows_last_run=5)
    dest.save_state(state)

    r = run_sync(_StubClient(), dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r.exit_code == 0
    assert r.effective_since_days == 7
    assert "applying --since-days 30" not in capsys.readouterr().err
    dest.close()
