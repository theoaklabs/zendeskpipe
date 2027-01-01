"""Pass-9 surgical regression tests for ZendeskPipe v1.1.8."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pyarrow.fs as pafs
import pytest
import respx

from zendeskpipe.cli import _redact_secrets
from zendeskpipe.destinations.bigquery import BigQueryDestination
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.license import LicenseEntitlements, validate_subdomain
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.transform import SAFE_CF_COL_RE, build_table_schema
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskClient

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


def test_m1_accidental_free_over_completed_paid_does_not_poison_30d_state(tmp_path: Path, capsys):
    dest = ParquetDestination(tmp_path / "out")
    # Run 1: Paid starter completes cleanly (exit 0), leaving checkpoint_tier="starter"
    c1 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_PAID_1",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=[
            IncrementalPage(
                items=[{"id": 10, "name": "Alice"}],
                after_cursor="U_PAID_1",
                end_of_stream=True,
                is_final=True,
            )
        ],
    )
    r1 = run_sync(c1, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    assert r1.exit_code == 0
    assert dest.load_state().source_entry(SK)["checkpoint_tier"] == "starter"

    # Run 2: accidental Free run without license key hitting child page cap (exit 2)
    u_pages = [
        IncrementalPage(
            items=[{"id": i, "name": f"U{i}"}],
            after_cursor=f"U_FREE_{i}",
            end_of_stream=False,
            is_final=(i == 5),
        )
        for i in range(1, 6)
    ]
    c2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 2, "status": "open", "created_at": "2026-12-25T00:00:00Z", "updated_at": "2026-12-25T00:00:00Z"}],
                after_cursor="T_PAID_2",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=u_pages,
    )
    r2 = run_sync(c2, dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r2.exit_code == 2
    assert r2.effective_since_days is None
    assert "applying --since-days 30" not in capsys.readouterr().err
    saved = dest.load_state().source_entry(SK)
    assert saved["checkpoint_tier"] == "starter"
    assert "initial_start_epoch" not in saved
    assert "initial_since_days" not in saved
    assert "initial_start_tier" not in saved

    # Run 3a: restored Paid with --since-days 90 succeeds (no 30->90 error)
    c3a = _StubClient()
    r3a = run_sync(c3a, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    assert r3a.exit_code == 0

    # Run 3b: restored Paid without --since-days starts uncheckpointed organizations at epoch 0
    c3b = _StubClient()
    r3b = run_sync(c3b, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r3b.exit_code == 0
    assert r3b.effective_since_days is None
    assert c3b.calls["organizations"][0]["start_time"] == 0
    dest.close()


def test_low1_s3_unpartitioned_prefix_with_year_month_allowed(tmp_path: Path):
    s3_root = tmp_path / "s3_ym"
    s3_root.mkdir()
    sub_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())
    t_schema = build_table_schema("tickets")
    uri = "s3://bkt/year=2026/month=12/zp"
    for tid in (1, 2):
        dest = S3ParquetDestination(uri, filesystem=sub_fs, partition_by_month=False)
        dest.write_chunk(
            "tickets",
            [{"ticket_id": tid, "subject": f"T{tid}", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2026, 12, tid, tzinfo=timezone.utc), "updated_at": datetime(2026, 12, tid, tzinfo=timezone.utc), "synced_at": NOW}],
            t_schema,
        )
        dest.flush_stream("tickets")
        dest.close()
    assert (s3_root / "bkt" / "year=2026" / "month=12" / "zp" / "tickets" / "part-00000.parquet").exists()


def test_low2_low3_two_pass_reverse_guard_and_empty_dir_cleanup(tmp_path: Path):
    t_schema = build_table_schema("tickets")

    # Local Parquet: 0-row month=01 alongside populated month=02 raises WITHOUT deleting month=01
    p_dir = tmp_path / "local_twopass"
    p_init = ParquetDestination(p_dir, partition_by_month=True)
    p_init.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "Keep", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    p_init.flush_stream("tickets")
    p_init.close()
    # Add 0-row month=01 stub
    stub_01 = p_dir / "tickets" / "year=2025" / "month=01" / "part-00000.parquet"
    stub_01.parent.mkdir(parents=True)
    import pyarrow.parquet as pq
    pq.write_table(t_schema.empty_table(), stub_01)

    p_rev = ParquetDestination(p_dir, partition_by_month=False)
    p_rev.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets'"):
        p_rev.flush_stream("tickets")
    assert stub_01.exists()
    p_rev.close()

    # Local Parquet: ONLY 0-row stub cleans up file AND empty year=/month= dirs
    p_only0 = tmp_path / "local_only0"
    p0 = ParquetDestination(p_only0, partition_by_month=True)
    p0.ensure_empty_table("tickets", t_schema)
    p0.close()
    p0_rev = ParquetDestination(p_only0, partition_by_month=False)
    p0_rev.write_chunk(
        "tickets",
        [{"ticket_id": 9, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    p0_rev.flush_stream("tickets")
    p0_rev.close()
    assert not (p_only0 / "tickets" / "year=unknown").exists()

    # S3 two-pass: 0-row month=01 alongside populated month=02 raises WITHOUT deleting month=01
    s3_root = tmp_path / "s3_twopass"
    s3_root.mkdir()
    sub_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())
    s_init = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=True)
    s_init.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "Keep", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    s_init.flush_stream("tickets")
    s_init.close()
    s3_stub_01 = s3_root / "bkt" / "zp" / "tickets" / "year=2025" / "month=01" / "part-00000.parquet"
    s3_stub_01.parent.mkdir(parents=True)
    pq.write_table(t_schema.empty_table(), s3_stub_01)

    s_rev = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=False)
    s_rev.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 3, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets'"):
        s_rev.flush_stream("tickets")
    assert s3_stub_01.exists()
    s_rev.close()


def test_low3_redact_secrets_trailing_backslash_and_newline():
    assert "truncated_secret" not in _redact_secrets("host=db password='truncated_secret\\")
    assert "truncated_secret" not in _redact_secrets('host=db password="truncated_secret\\')
    redacted_nl = _redact_secrets("host=db password='line1\\\nline2' dbname=app")
    assert "line1" not in redacted_nl and "line2" not in redacted_nl and "dbname=app" in redacted_nl
    redacted_esc = _redact_secrets("host=db password='foo\\\\' user=app")
    assert "foo" not in redacted_esc and "user=app" in redacted_esc


@respx.mock
def test_low4_csat_normalizes_next_page_links_before_seen():
    route = respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "satisfaction_ratings": [],
                "meta": {"has_more": True},
                "links": {"next": "https://other.zendesk.com/api/v2/satisfaction_ratings.json?page[after]=SAME"},
            },
        )
    )
    with ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="tok") as client:
        pages = list(
            client.iter_satisfaction_ratings(
                next_link="https://other.zendesk.com/api/v2/satisfaction_ratings.json?page[after]=SAME"
            )
        )
    assert len(pages) == 1
    assert route.call_count == 1
    assert pages[0].after_cursor is None


def test_low5_subdomain_and_cf_regex_anchors():
    with pytest.raises(ValueError):
        validate_subdomain("acme\n.zendesk.com")
    assert SAFE_CF_COL_RE.match("cf_foo_1\n") is None
    assert SAFE_CF_COL_RE.match("cf_foo_1") is not None


def test_low6_bigquery_owns_client_closed_on_close_and_init_error(monkeypatch):
    # Caller-supplied client is NOT closed
    ext_client = MagicMock()
    bq_ext = BigQueryDestination("my-proj", "ds", client=ext_client)
    bq_ext.close()
    ext_client.close.assert_not_called()

    # Owned client IS closed on close()
    owned_client = MagicMock()
    fake_bq = MagicMock()
    fake_bq.Client.return_value = owned_client
    fake_google = MagicMock()
    fake_google.cloud.bigquery = fake_bq
    monkeypatch.setitem(__import__("sys").modules, "google", fake_google)
    monkeypatch.setitem(__import__("sys").modules, "google.cloud", fake_google.cloud)
    monkeypatch.setitem(__import__("sys").modules, "google.cloud.bigquery", fake_bq)
    bq_owned = BigQueryDestination("my-proj", "ds")
    bq_owned.close()
    owned_client.close.assert_called_once()

    # Owned client IS closed if _ensure_dataset fails
    fail_client = MagicMock()
    fail_client.create_dataset.side_effect = RuntimeError("bq init boom")
    fake_bq.Client.return_value = fail_client
    with pytest.raises(RuntimeError, match="bq init boom"):
        BigQueryDestination("my-proj", "ds")
    fail_client.close.assert_called_once()
