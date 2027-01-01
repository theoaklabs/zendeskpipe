"""Pass-5 surgical regression tests for ZendeskPipe v1.1.4."""

from __future__ import annotations

import base64
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.snowflake import build_sf_merge_sql
from zendeskpipe.license import LicenseEntitlements, LicenseError, verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.state import SyncState
from zendeskpipe.transform import build_table_schema
from zendeskpipe.zendesk_client import IncrementalPage, ZendeskForbiddenError

NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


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


def test_snowflake_no_try_cast_on_matching_non_varchar_cf_types():
    cols = [
        "ticket_id", "status", "is_deleted", "is_scrubbed", "deleted_detected_at", "updated_at", "synced_at",
        "cf_num", "cf_flt", "cf_bool", "cf_date", "cf_ts", "cf_str", "cf_s2n", "cf_n2s", "cf_n2f",
    ]
    tgt = {
        "CF_NUM": "NUMBER(38,0)",
        "CF_FLT": "FLOAT",
        "CF_BOOL": "BOOLEAN",
        "CF_DATE": "DATE",
        "CF_TS": "TIMESTAMP_TZ(9)",
        "CF_STR": "VARCHAR(16777216)",
        "CF_S2N": "NUMBER(38,0)",
        "CF_N2S": "VARCHAR(16777216)",
        "CF_N2F": "FLOAT",
    }
    src = {
        "CF_NUM": "NUMBER(38,0)",
        "CF_FLT": "FLOAT",
        "CF_BOOL": "BOOLEAN",
        "CF_DATE": "DATE",
        "CF_TS": "TIMESTAMP_TZ",
        "CF_STR": "VARCHAR",
        "CF_S2N": "VARCHAR",
        "CF_N2S": "NUMBER(38,0)",
        "CF_N2F": "NUMBER(38,0)",
    }
    sql = build_sf_merge_sql("DB.SCH.TICKETS", "STG", "tickets", cols, "ticket_id", target_types=tgt, source_types=src)
    # Matching non-VARCHAR (and matching VARCHAR) must emit ZERO casts
    for col in ("CF_NUM", "CF_FLT", "CF_BOOL", "CF_DATE", "CF_TS", "CF_STR"):
        assert f'TRY_CAST(S."{col}"' not in sql
        assert f'TO_VARCHAR(S."{col}"' not in sql
    # Differing types use safe Snowflake-valid conversions
    assert 'TRY_CAST(S."CF_S2N" AS NUMBER(38,0))' in sql
    assert 'TO_VARCHAR(S."CF_N2S")' in sql
    assert 'TRY_CAST(TO_VARCHAR(S."CF_N2F") AS FLOAT)' in sql


def test_free_partial_to_paid_upgrade_and_since_days_widening(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    sk = "https://acme.zendesk.com::all"
    state = SyncState()
    entry = state.source_entry(sk)
    entry["initial_start_epoch"] = int(time.time()) - 30 * 86400
    entry["initial_start_tier"] = "free"
    state.set_cursor_stream(sk, "tickets", "CUR_FREE_30D", completed=False, rows_last_run=5)
    dest.save_state(state)

    seen: dict[str, tuple] = {}

    class _Client:
        subdomain = "acme"
        contacted_hosts = ["acme.zendesk.com"]

        def fetch_ticket_fields(self):
            return []

        def fetch_groups(self):
            return []

        def iter_tickets_cursor(self, **kw):
            seen["tickets"] = (kw.get("start_time"), kw.get("after_cursor"))
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_users_cursor(self, **kw):
            seen["users"] = (kw.get("start_time"), kw.get("after_cursor"))
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_organizations(self, **kw):
            seen["orgs"] = (kw.get("start_time"),)
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_satisfaction_ratings(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    res = run_sync(_Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert res.exit_code == 0
    assert seen["tickets"] == (0, None)
    assert seen["users"] == (0, None)
    assert seen["orgs"] == (0,)

    # Widening --since-days 30 -> 90 on an existing partial checkpoint must raise ValueError
    state2 = SyncState()
    e2 = state2.source_entry(sk)
    e2["initial_start_epoch"] = int(time.time()) - 30 * 86400
    e2["initial_start_tier"] = "starter"
    state2.set_cursor_stream(sk, "tickets", "CUR_30D", completed=False, rows_last_run=10)
    dest.save_state(state2)
    with pytest.raises(ValueError, match="Cannot widen --since-days"):
        run_sync(_Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=90))
    dest.close()


def test_mid_stream_403_on_page_2_raises_instead_of_silent_skip(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")

    class _Mid403Client:
        subdomain = "acme"
        contacted_hosts = ["acme.zendesk.com"]

        def fetch_ticket_fields(self):
            return []

        def fetch_groups(self):
            return []

        def iter_tickets_cursor(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_users_cursor(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_organizations(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(
                items=[{"id": 1, "ticket_id": 1, "created_at": "2027-01-01T00:00:00Z", "child_events": [{"id": 1, "event_type": "Change", "status": "open"}]}],
                end_time=1_767_000_000,
                end_of_stream=False,
                is_final=False,
            )
            raise ZendeskForbiddenError("Forbidden on page 2", status_code=403)

        def iter_satisfaction_ratings(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    with pytest.raises(ZendeskForbiddenError, match="Forbidden on page 2"):
        run_sync(_Mid403Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    dest.close()


def test_parquet_multi_fallback_preserves_arrival_order(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    t_schema = build_table_schema("tickets")
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 100, "subject": "OrigJan", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "synced_at": NOW},
            {"ticket_id": 200, "subject": "OrigJan2", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")

    # Chunk 1 arrives with later updated_at (Mar/Apr), Chunk 2 arrives with earlier updated_at (Feb)
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 100, "subject": "UpdatedMar", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 3, 10, tzinfo=timezone.utc), "synced_at": NOW},
            {"ticket_id": 200, "subject": "OldWriteApr", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 4, 10, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 100, "subject": "SCRUBBED", "status": "deleted", "is_deleted": True, "is_scrubbed": True, "created_at": None, "updated_at": datetime(2025, 2, 10, tzinfo=timezone.utc), "deleted_detected_at": NOW, "synced_at": NOW},
            {"ticket_id": 200, "subject": "NewWriteFeb", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 2, 10, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")
    rows = duckdb.connect().execute(
        f"SELECT ticket_id, subject, status, is_deleted, is_scrubbed FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true) ORDER BY ticket_id"
    ).fetchall()
    assert rows == [
        (100, "UpdatedMar", "deleted", True, True),
        (200, "NewWriteFeb", "solved", False, False),
    ]
    dest.close()


def test_license_rejects_non_dict_signed_payload():
    sk = Ed25519PrivateKey.generate()
    pub_b64 = base64.urlsafe_b64encode(sk.public_key().public_bytes_raw()).decode("ascii").rstrip("=")
    payload_b64 = base64.urlsafe_b64encode(json.dumps(["not", "a", "dict"]).encode("utf-8")).decode("ascii").rstrip("=")
    sig_b64 = base64.urlsafe_b64encode(sk.sign(payload_b64.encode("ascii"))).decode("ascii").rstrip("=")
    with pytest.raises(LicenseError, match="JSON object"):
        verify_license_key(f"ZP1.{payload_b64}.{sig_b64}", public_key_b64=pub_b64)


def test_since_days_narrow_rejected_and_same_value_resumes_cleanly(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    sk = "https://acme.zendesk.com::all"
    saved_start = int(time.time()) - 30 * 86400
    state = SyncState()
    entry = state.source_entry(sk)
    entry["initial_start_epoch"] = saved_start
    entry["initial_start_tier"] = "starter"
    entry["initial_since_days"] = 30
    state.set_cursor_stream(sk, "tickets", "CUR_30D", completed=False, rows_last_run=10)
    dest.save_state(state)

    seen: dict[str, tuple] = {}

    class _Client:
        subdomain = "acme"
        contacted_hosts = ["acme.zendesk.com"]

        def fetch_ticket_fields(self):
            return []

        def fetch_groups(self):
            return []

        def iter_tickets_cursor(self, **kw):
            seen["tickets"] = (kw.get("start_time"), kw.get("after_cursor"))
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_users_cursor(self, **kw):
            seen["users"] = (kw.get("start_time"), kw.get("after_cursor"))
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_organizations(self, **kw):
            seen["orgs"] = (kw.get("start_time"),)
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_satisfaction_ratings(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    # Narrowing 30 -> 7 without --full-refresh must raise ValueError
    with pytest.raises(ValueError, match="Cannot narrow --since-days"):
        run_sync(_Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=7))

    # Reusing the exact same --since-days 30 resumes using saved_start seamlessly and clears on completion
    res = run_sync(_Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet", since_days=30))
    assert res.exit_code == 0
    assert seen["users"] == (saved_start, None)
    assert seen["orgs"] == (saved_start,)
    final_entry = dest.load_state().source_entry(sk)
    assert "initial_since_days" not in final_entry
    assert "initial_start_epoch" not in final_entry

    # Also verify reset_source pops initial_since_days
    st = SyncState()
    e = st.source_entry(sk)
    e["initial_since_days"] = 30
    st.reset_source(sk)
    assert "initial_since_days" not in st.source_entry(sk)
    dest.close()


def test_free_to_paid_reset_when_lookback_cursor_is_only_checkpoint(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    sk = "https://acme.zendesk.com::all"
    state = SyncState()
    entry = state.source_entry(sk)
    entry["initial_start_epoch"] = int(time.time()) - 30 * 86400
    entry["initial_start_tier"] = "free"
    sr = state.get_stream(sk, "satisfaction_ratings")
    sr["lookback_cursor_epoch"] = int(time.time()) - 25 * 86400
    sr["completed"] = False
    dest.save_state(state)

    seen: dict[str, int | None] = {}

    class _Client:
        subdomain = "acme"
        contacted_hosts = ["acme.zendesk.com"]

        def fetch_ticket_fields(self):
            return []

        def fetch_groups(self):
            return []

        def iter_tickets_cursor(self, **kw):
            seen["tickets"] = kw.get("start_time")
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_users_cursor(self, **kw):
            seen["users"] = kw.get("start_time")
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_organizations(self, **kw):
            seen["orgs"] = kw.get("start_time")
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_metric_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_ticket_events(self, **kw):
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

        def iter_satisfaction_ratings(self, **kw):
            seen["satisfaction_ratings"] = kw.get("start_time")
            yield IncrementalPage(items=[], end_of_stream=True, is_final=True)

    res = run_sync(_Client(), dest, _ent("starter", 50_000), SyncConfig(dest_name="parquet"))
    assert res.exit_code == 0
    assert seen["tickets"] == 0
    assert seen["users"] == 0
    assert seen["orgs"] == 0
    assert seen["satisfaction_ratings"] == 0
    dest.close()


def test_parquet_numeric_chunk_seq_sort_past_six_digits(tmp_path: Path):
    dest = ParquetDestination(tmp_path / "out")
    t_schema = build_table_schema("tickets")
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 1, "subject": "OrigJan", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "updated_at": datetime(2025, 1, 10, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")

    # Simulate chunk sequence crossing 999999 -> 1000000 (lexicographic sort would put 1000000 before 999999!)
    dest._chunk_seq = 999998
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 1, "subject": "Chunk999999", "status": "open", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 4, 1, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.write_chunk(
        "tickets",
        [
            {"ticket_id": 1, "subject": "Chunk1000000", "status": "solved", "is_deleted": False, "is_scrubbed": False, "created_at": None, "updated_at": datetime(2025, 2, 1, tzinfo=timezone.utc), "synced_at": NOW},
        ],
        t_schema,
    )
    dest.flush_stream("tickets")

    rows = duckdb.connect().execute(
        f"SELECT ticket_id, subject, status FROM read_parquet('{tmp_path}/out/tickets/**/*.parquet', hive_partitioning=true)"
    ).fetchall()
    assert rows == [(1, "Chunk1000000", "solved")]
    dest.close()
