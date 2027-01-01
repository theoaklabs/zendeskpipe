"""Pass-10 surgical regression tests for ZendeskPipe v1.1.9."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
import respx

from zendeskpipe.cli import _redact_secrets
from zendeskpipe.destinations.bigquery import BigQueryDestination
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.license import LicenseEntitlements, _B64URL_RE
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import FieldCatalog, build_table_schema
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


def test_m1_paid_exit3_no_streams_then_free_tags_free_and_paid_resets(tmp_path: Path):
    # Scenario T8: Paid exit 3 (streams={}) --since-days 90 -> Free exit 2 -> Paid --since-days 90
    dest = ParquetDestination(tmp_path / "t8")
    st = SyncState()
    e = st.source_entry(SK)
    e["checkpoint_tier"] = "starter"
    e["initial_start_tier"] = "starter"
    e["initial_start_epoch"] = int(time.time()) - 90 * 86400
    e["initial_since_days"] = 90
    dest.save_state(st)

    u_pages = [
        IncrementalPage(
            items=[{"id": i, "name": f"U{i}"}],
            after_cursor=f"U_FREE_{i}",
            end_of_stream=False,
            is_final=(i == 5),
        )
        for i in range(1, 6)
    ]
    c_free = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 1, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_FREE_30",
                end_of_stream=True,
                is_final=True,
            )
        ],
        user_pages=u_pages,
    )
    r_free = run_sync(c_free, dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r_free.exit_code == 2
    assert dest.load_state().source_entry(SK)["checkpoint_tier"] == "free"

    c_paid = _StubClient()
    r_paid = run_sync(c_paid, dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    assert r_paid.exit_code == 0
    assert c_paid.calls["tickets"][0]["after_cursor"] is None
    assert c_paid.calls["users"][0]["after_cursor"] is None
    dest.close()

    # Scenario T16: Paid exit 3 (streams={}, full backfill) -> Free exit 0 -> Paid full backfill resets to epoch 0
    dest2 = ParquetDestination(tmp_path / "t16")
    st2 = SyncState()
    e2 = st2.source_entry(SK)
    e2["checkpoint_tier"] = "starter"
    e2["initial_start_tier"] = "starter"
    e2["initial_start_epoch"] = 0
    dest2.save_state(st2)

    c_free2 = _StubClient(
        ticket_pages=[
            IncrementalPage(
                items=[{"id": 2, "status": "open", "created_at": "2026-12-20T00:00:00Z", "updated_at": "2026-12-20T00:00:00Z"}],
                after_cursor="T_FREE_0",
                end_of_stream=True,
                is_final=True,
            )
        ]
    )
    r_free2 = run_sync(c_free2, dest2, _ent("free", 1000), SyncConfig(dest_name="parquet"))
    assert r_free2.exit_code == 0
    assert dest2.load_state().source_entry(SK)["checkpoint_tier"] == "free"

    c_paid2 = _StubClient()
    r_paid2 = run_sync(c_paid2, dest2, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert r_paid2.exit_code == 0
    assert c_paid2.calls["tickets"][0]["start_time"] == 0
    assert c_paid2.calls["tickets"][0]["after_cursor"] is None
    dest2.close()


def test_cli_redaction_redos_and_escaped_quotes():
    t0 = time.monotonic()
    big = "a" * 50_000
    assert _redact_secrets(big) == big
    assert (time.monotonic() - t0) < 0.2

    r_dbl = _redact_secrets("host=db password='my''secret' user=app")
    assert "secret" not in r_dbl and "user=app" in r_dbl
    r_dbl2 = _redact_secrets('host=db password="my""secret" user=app')
    assert "secret" not in r_dbl2 and "user=app" in r_dbl2
    r_esc_s = _redact_secrets(r"host=db password=\'mysecret\' user=app")
    assert "mysecret" not in r_esc_s and "user=app" in r_esc_s
    r_esc_d = _redact_secrets(r'host=db password=\"mysecret\" user=app')
    assert "mysecret" not in r_esc_d and "user=app" in r_esc_d


def test_parquet_external_file_and_s3_leading_slash_reverse_guards(tmp_path: Path):
    t_schema = build_table_schema("tickets")

    # Local external data.parquet in partition dir blocks reverse switch
    p_dir = tmp_path / "local_ext"
    ext_file = p_dir / "tickets" / "year=2025" / "month=01" / "data.parquet"
    ext_file.parent.mkdir(parents=True)
    pq.write_table(
        t_schema.empty_table().append_column("x", [[]]) if False else pa_one_row(t_schema),
        ext_file,
    )
    p = ParquetDestination(p_dir, partition_by_month=False)
    p.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 1, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 1, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets'"):
        p.flush_stream("tickets")
    p.close()

    # S3 wrapper returning leading-slash info.path is normalized and blocked
    s3_root = tmp_path / "s3_slash"
    s3_root.mkdir()
    base_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())
    s_init = S3ParquetDestination("s3://bkt/zp", filesystem=base_fs, partition_by_month=True)
    s_init.write_chunk(
        "tickets",
        [{"ticket_id": 1, "subject": "Keep", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    s_init.flush_stream("tickets")
    s_init.close()

    class _LeadingSlashFS:
        def get_file_info(self, arg):
            res = base_fs.get_file_info(arg)
            if isinstance(res, list):
                out = []
                for item in res:
                    out.append(pafs.FileInfo("/" + item.path.lstrip("/"), item.type, size=item.size))
                return out
            return pafs.FileInfo("/" + res.path.lstrip("/"), res.type, size=res.size)

        def open_input_file(self, path):
            return base_fs.open_input_file(path.lstrip("/"))

        def delete_file(self, path):
            return base_fs.delete_file(path.lstrip("/"))

    s_rev = S3ParquetDestination("s3://bkt/zp", filesystem=_LeadingSlashFS(), partition_by_month=False)
    s_rev.write_chunk(
        "tickets",
        [{"ticket_id": 2, "subject": "New", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 2, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        t_schema,
    )
    with pytest.raises(ValueError, match="Cannot switch 'tickets'"):
        s_rev.flush_stream("tickets")
    s_rev.close()


def pa_one_row(schema):
    from zendeskpipe.destinations.base import rows_to_typed_table
    return rows_to_typed_table(
        [{"ticket_id": 1, "subject": "Ext", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 5, tzinfo=timezone.utc), "synced_at": NOW}],
        schema,
    )


def test_bigquery_close_base_exception_and_idempotent():
    bq = object.__new__(BigQueryDestination)
    bq._owns_client = True
    bq._staging_tables = {"tickets": "p.d.s1"}
    bq.client = MagicMock()
    bq.client.delete_table.side_effect = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        bq.close()
    assert bq._staging_tables == {}
    bq.client.close.assert_called_once()
    bq.close()
    bq.client.close.assert_called_once()


@respx.mock
def test_client_port_443_frag_normalization_5xx_retry_after_and_non_str_links():
    csat_route = respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        return_value=httpx.Response(
            200,
            json={
                "satisfaction_ratings": [],
                "meta": {"has_more": True},
                "links": {"next": "https://acme.zendesk.com:443/api/v2/satisfaction_ratings.json?page[after]=T1#frag"},
            },
        )
    )
    sleeps: list[float] = []
    srv_calls = {"n": 0}

    def _flaky_groups(req):
        srv_calls["n"] += 1
        if srv_calls["n"] == 1:
            return httpx.Response(503, headers={"Retry-After": "3"}, json={"error": "busy"})
        return httpx.Response(200, json={"groups": [{"id": 1}], "meta": {"has_more": True}, "links": {"next": 123}})

    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(side_effect=_flaky_groups)

    with ZendeskClient(
        "acme", auth_mode="api-token", email="a@b.com", api_token="tok", sleep_fn=sleeps.append
    ) as client:
        pages = list(
            client.iter_satisfaction_ratings(
                next_link="https://acme.zendesk.com/api/v2/satisfaction_ratings.json?page[after]=T1"
            )
        )
        assert len(pages) == 1
        assert csat_route.call_count == 1
        groups = client.fetch_groups()
        assert groups == [{"id": 1}]
        assert 3.0 in sleeps


def test_b64url_anchor_and_non_string_pinned_map():
    assert _B64URL_RE.match("AAAA\n") is None
    assert _B64URL_RE.match("AAAA") is not None

    pinned = {"1001": 12345}  # type: ignore[dict-item]
    cat = FieldCatalog.build(
        [{"id": 1001, "title": "Plan", "type": "tagger", "removable": True}],
        pinned,
    )
    assert isinstance(pinned["1001"], str)
    assert pinned["1001"].startswith("cf_")
    assert 1001 in cat.by_id
