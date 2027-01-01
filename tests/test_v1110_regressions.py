"""Pass-11 surgical regression tests for ZendeskPipe v1.1.10."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import httpx
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
import respx

from zendeskpipe.audit import run_audit
from zendeskpipe.cli import _redact_secrets
from zendeskpipe.destinations.base import rows_to_typed_table
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.destinations.snowflake import SnowflakeDestination
from zendeskpipe.license import LicenseEntitlements
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import FieldCatalog, build_table_schema
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskAPIError, ZendeskClient

NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
SK = "https://acme.zendesk.com::all"


def _one_ticket(schema, tid: int, subject: str, created_at: datetime | None, is_scrubbed: bool = False):
    return {
        "ticket_id": tid,
        "subject": subject,
        "status": "deleted" if is_scrubbed else "open",
        "is_deleted": is_scrubbed,
        "is_scrubbed": is_scrubbed,
        "created_at": created_at,
        "updated_at": datetime(2025, 2, 15, tzinfo=timezone.utc),
        "synced_at": NOW,
    }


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


def test_s3_cross_partition_relocation_leading_slash(tmp_path: Path):
    t_schema = build_table_schema("tickets")
    s3_root = tmp_path / "s3_reloc"
    s3_root.mkdir()
    base_fs = pafs.SubTreeFileSystem(str(s3_root), pafs.LocalFileSystem())

    class _LeadingSlashFS:
        def get_file_info(self, arg):
            res = base_fs.get_file_info(arg)
            if isinstance(res, list):
                return [pafs.FileInfo("/" + i.path.lstrip("/"), i.type, size=i.size) for i in res]
            return pafs.FileInfo("/" + res.path.lstrip("/"), res.type, size=res.size)

        def open_input_file(self, path):
            return base_fs.open_input_file(path.lstrip("/"))

        def open_output_stream(self, path):
            return base_fs.open_output_stream(path.lstrip("/"))

        def create_dir(self, path, recursive=True):
            return base_fs.create_dir(path.lstrip("/"), recursive=recursive)

        def delete_file(self, path):
            return base_fs.delete_file(path.lstrip("/"))

    fs = _LeadingSlashFS()
    dest = S3ParquetDestination("s3://bkt/zp", filesystem=fs, partition_by_month=True)
    dest.write_chunk("tickets", [_one_ticket(t_schema, 100, "Original", datetime(2025, 1, 10, tzinfo=timezone.utc))], t_schema)
    dest.flush_stream("tickets")
    dest.write_chunk("tickets", [_one_ticket(t_schema, 100, "SCRUBBED", None, is_scrubbed=True)], t_schema)
    dest.flush_stream("tickets")
    dest.close()

    assert not (s3_root / "bkt" / "zp" / "tickets" / "s").exists()
    rows = duckdb.connect().execute(
        f"SELECT ticket_id, is_scrubbed FROM read_parquet('{s3_root}/bkt/zp/tickets/**/*.parquet', hive_partitioning=true)"
    ).fetchall()
    assert rows == [(100, True)]


def test_forward_and_reverse_layout_guards_parity(tmp_path: Path):
    t_schema = build_table_schema("tickets")

    # Local forward switch blocks external root other.parquet with rows
    p_fwd = tmp_path / "local_fwd"
    other = p_fwd / "tickets" / "other.parquet"
    other.parent.mkdir(parents=True)
    pq.write_table(rows_to_typed_table([_one_ticket(t_schema, 1, "Ext", datetime(2025, 1, 1, tzinfo=timezone.utc))], t_schema), other)
    dp = ParquetDestination(p_fwd, partition_by_month=True)
    dp.write_chunk("tickets", [_one_ticket(t_schema, 2, "New", datetime(2025, 2, 1, tzinfo=timezone.utc))], t_schema)
    with pytest.raises(ValueError, match="Refusing to delete populated unpartitioned file"):
        dp.flush_stream("tickets")
    dp.close()

    # Local forward switch does NOT delete 0-row external root file
    p_fwd0 = tmp_path / "local_fwd0"
    other0 = p_fwd0 / "tickets" / "other.parquet"
    other0.parent.mkdir(parents=True)
    pq.write_table(t_schema.empty_table(), other0)
    dp0 = ParquetDestination(p_fwd0, partition_by_month=True)
    dp0.write_chunk("tickets", [_one_ticket(t_schema, 2, "New", datetime(2025, 2, 1, tzinfo=timezone.utc))], t_schema)
    dp0.flush_stream("tickets")
    dp0.close()
    assert other0.exists()

    # S3 forward switch blocks external root other.parquet with rows
    s3_fwd = tmp_path / "s3_fwd"
    s_other = s3_fwd / "bkt" / "zp" / "tickets" / "other.parquet"
    s_other.parent.mkdir(parents=True)
    pq.write_table(rows_to_typed_table([_one_ticket(t_schema, 1, "Ext", datetime(2025, 1, 1, tzinfo=timezone.utc))], t_schema), s_other)
    sub_fs = pafs.SubTreeFileSystem(str(s3_fwd), pafs.LocalFileSystem())
    ds = S3ParquetDestination("s3://bkt/zp", filesystem=sub_fs, partition_by_month=True)
    ds.write_chunk("tickets", [_one_ticket(t_schema, 2, "New", datetime(2025, 2, 1, tzinfo=timezone.utc))], t_schema)
    with pytest.raises(ValueError, match="Refusing to delete populated unpartitioned file"):
        ds.flush_stream("tickets")
    ds.close()

    # Local reverse switch blocks nested year=2025/month=01/sub/part-00000.parquet and cleans empty nested dirs
    p_rev = tmp_path / "local_rev_nested"
    nested = p_rev / "tickets" / "year=2025" / "month=01" / "sub" / "part-00000.parquet"
    nested.parent.mkdir(parents=True)
    pq.write_table(rows_to_typed_table([_one_ticket(t_schema, 1, "Nest", datetime(2025, 1, 1, tzinfo=timezone.utc))], t_schema), nested)
    dr = ParquetDestination(p_rev, partition_by_month=False)
    dr.write_chunk("tickets", [_one_ticket(t_schema, 2, "New", datetime(2025, 2, 1, tzinfo=timezone.utc))], t_schema)
    with pytest.raises(ValueError, match="Cannot switch 'tickets'"):
        dr.flush_stream("tickets")
    dr.close()

    # Replace with 0-row nested stub and confirm full empty dir tree cleanup
    pq.write_table(t_schema.empty_table(), nested)
    dr2 = ParquetDestination(p_rev, partition_by_month=False)
    dr2.write_chunk("tickets", [_one_ticket(t_schema, 2, "New", datetime(2025, 2, 1, tzinfo=timezone.utc))], t_schema)
    dr2.flush_stream("tickets")
    dr2.close()
    assert not (p_rev / "tickets" / "year=2025").exists()


def test_snowflake_close_base_exception_and_idempotent():
    sf = object.__new__(SnowflakeDestination)
    sf._owns_conn = True
    sf._staging_tables = {"tickets": "ZP_STG_T1"}
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.execute.side_effect = KeyboardInterrupt()
    sf.conn = MagicMock()
    sf.conn.cursor.return_value = cur
    with pytest.raises(KeyboardInterrupt):
        sf.close()
    assert sf._staging_tables == {}
    assert sf._owns_conn is False
    sf.conn.close.assert_called_once()
    sf.close()
    sf.conn.close.assert_called_once()


def test_cli_redaction_empty_user_triple_backslash_and_redos():
    assert "mysecret" not in _redact_secrets("redis://:mysecret@host:6379/0")
    j_str = json.dumps('password="p\\"ret" dbname=prod')
    r_j = _redact_secrets(j_str)
    assert "ret" not in r_j and "dbname=prod" in r_j

    r_tri = _redact_secrets(r"password=\'sec\\\'ret\' dbname=prod")
    assert "ret" not in r_tri and "dbname=prod" in r_tri

    r_mis = _redact_secrets(r"password=\'mysecret' dbname=prod")
    assert "mysecret" not in r_mis and "dbname=prod" in r_mis

    r_trunc = _redact_secrets("password=\\'secret\\\\\\")
    assert "secret" not in r_trunc

    # Verify zero ReDoS on 50k adversarial strings
    t0 = time.monotonic()
    for payload in ("\\" * 50_000, "\\'" * 20_000, "a" * 50_000, "://:" * 10_000):
        _redact_secrets(payload)
    assert (time.monotonic() - t0) < 0.2


@respx.mock
def test_client_enforce_same_host_userinfo_params_cursors_and_hit_cap():
    with ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="tok") as client:
        with pytest.raises(ZendeskAPIError, match="Blocked outbound"):
            client._enforce_same_host("//evil.com/other")
        assert client._enforce_same_host("//evil.com/api/v2/tickets.json?a=1") == "https://acme.zendesk.com/api/v2/tickets.json?a=1"
        assert client._enforce_same_host("https://:@acme.zendesk.com/api/v2/tickets.json") == "https://acme.zendesk.com/api/v2/tickets.json"
        assert client._enforce_same_host("https://acme.zendesk.com:443/api/v2/tickets.json;p=1?a=2#f") == "https://acme.zendesk.com/api/v2/tickets.json;p=1?a=2"

    # Dict after_cursor does not crash; int after_cursor is coerced to str
    respx.get("https://acme.zendesk.com/api/v2/incremental/tickets/cursor.json").mock(
        return_value=httpx.Response(200, json={"tickets": [], "after_cursor": {"bad": 1}, "end_of_stream": False})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/users/cursor.json").mock(
        return_value=httpx.Response(200, json={"users": [], "after_cursor": 42, "end_of_stream": True})
    )
    respx.get("https://acme.zendesk.com/api/v2/incremental/organizations.json").mock(
        return_value=httpx.Response(
            200,
            json={"organizations": [], "end_time": 1000, "end_of_stream": False, "next_page": "https://evil.com/not-api"},
        )
    )
    with ZendeskClient("acme", auth_mode="api-token", email="a@b.com", api_token="tok") as client:
        tp = list(client.iter_tickets_cursor(start_time=0))
        assert len(tp) == 1 and tp[0].after_cursor is None
        up = list(client.iter_users_cursor(start_time=0))
        assert up[0].after_cursor == "42"
        # hit_cap=True must skip calling _enforce_same_host on next_page
        op = list(client.iter_organizations(start_time=0, max_pages=1))
        assert len(op) == 1


def test_audit_unknown_when_active_none_state_repair_transform_id_and_pipeline_cleanup(tmp_path: Path):
    # Audit explore_cap_status UNKNOWN when total_tickets <= 50_000 and active_tickets_period is None
    class _AuditStub:
        subdomain = "acme"
        auth_mode = "oauth"
        contacted_hosts = ["acme.zendesk.com"]

        def ensure_auth(self):
            return {"mode": "oauth"}

        def fetch_counts(self, days=30):
            return {"total_tickets": 100, "active_tickets_period": None, "total_users": 10, "total_organizations": 2}

        def fetch_ticket_fields(self):
            return []

        def iter_ticket_events(self, **kw):
            return iter(())

        def iter_ticket_metric_events(self, **kw):
            return iter(())

    rep = run_audit(_AuditStub(), days=30)  # type: ignore[arg-type]
    assert rep["zendesk_explore_50k_cap"] == "UNKNOWN"

    # state.get_field_column_map repairs non-dict in-place
    st = SyncState()
    st.source_entry(SK)["field_column_map"] = "corrupt"  # type: ignore[assignment]
    fmap = st.get_field_column_map(SK)
    fmap["1001"] = "cf_plan_1001"
    assert st.source_entry(SK)["field_column_map"] == {"1001": "cf_plan_1001"}

    # FieldCatalog.build skips non-numeric / bool ticket_fields id
    cat = FieldCatalog.build(
        [
            {"id": "not-an-int", "title": "Bad", "type": "text"},
            {"id": True, "title": "Bool", "type": "text"},
            {"id": 1001, "title": "Good", "type": "tagger", "removable": True},
        ],
        {},
    )
    assert list(cat.by_id.keys()) == [1001]

    # pipeline clears dangling checkpoint_tier when has_active_checkpoints=False and tickets fails after ticket_fields
    dest = ParquetDestination(tmp_path / "dangling")
    st2 = SyncState()
    e = st2.source_entry(SK)
    e["checkpoint_tier"] = "starter"
    dest.save_state(st2)

    class _FailTicketsClient:
        subdomain = "acme"
        contacted_hosts = ["acme.zendesk.com"]

        def fetch_ticket_fields(self):
            return []

        def fetch_groups(self):
            return []

        def iter_tickets_cursor(self, **kw):
            raise RuntimeError("tickets boom")

    with pytest.raises(RuntimeError, match="tickets boom"):
        run_sync(_FailTicketsClient(), dest, _ent("free", 1000), SyncConfig(dest_name="parquet"))  # type: ignore[arg-type]
    assert "checkpoint_tier" not in dest.load_state().source_entry(SK)
    dest.close()


def test_redact_password_kv_all_backslash_parities_and_redos():
    for q in ("'", '"'):
        open_q = "\\" + q
        for k in range(0, 9):
            bs = "\\" * k
            sample = f"password={open_q}sec{bs}{open_q} dbname=prod"
            redacted = _redact_secrets(sample)
            assert "sec" not in redacted, f"Leaked secret for q={q!r}, k={k}: {redacted!r}"
            if (k + 1) % 4 != 3:
                assert redacted == "password=*** dbname=prod", f"Unexpected output for q={q!r}, k={k}: {redacted!r}"

    # Specific Pass-12 regression cases
    assert _redact_secrets(r"password=\'sec\\' dbname=prod") == "password=*** dbname=prod"
    assert _redact_secrets(r'password=\"sec\\" dbname=prod') == "password=*** dbname=prod"
    assert _redact_secrets(r"password=\'sec\\\\\\' dbname=prod") == "password=*** dbname=prod"
    assert _redact_secrets(r"password=\'my secret\\' next=1") == "password=*** next=1"
    assert _redact_secrets(json.dumps('password="p\\"ret" dbname=prod')) == '"password=*** dbname=prod"'
    assert _redact_secrets(r"password=\'sec\\\'ret\' dbname=prod") == "password=*** dbname=prod"
    assert _redact_secrets(r"password=\'mysecret' dbname=prod") == "password=*** dbname=prod"
    assert _redact_secrets("password='' dbname=prod") == "password=*** dbname=prod"
    assert _redact_secrets("password=") == "password="

    # Linear-time check on 50k adversarial inputs
    t0 = time.monotonic()
    for payload in (
        "password=\\'" + "\\\\" * 15_000 + "'",
        "password='" + "\\" * 50_000,
        "password=" + "a" * 50_000,
        "a" * 50_000 + "\\'",
    ):
        _redact_secrets(payload)
    assert (time.monotonic() - t0) < 0.2
