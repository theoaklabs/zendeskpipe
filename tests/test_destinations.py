"""Tests for all 5 destinations (Parquet, S3/R2, Postgres, BigQuery, Snowflake)."""

from __future__ import annotations

import stat
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from zendeskpipe.destinations.bigquery import build_bq_merge_sql
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import build_pg_upsert_sql
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.destinations.snowflake import SnowflakeDestination, build_sf_merge_sql
from zendeskpipe.transform import FieldCatalog, build_table_schema, transform_ticket


def _sample_tickets():
    now = datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)
    cat = FieldCatalog.build(
        [{"id": 101, "title": "Plan", "type": "tagger", "removable": True, "active": True, "position": 1, "custom_field_options": [{"name": "Pro", "value": "pro"}]}],
        {},
    )
    t1 = transform_ticket({"id": 1, "subject": "One", "status": "open", "created_at": "2026-12-01T10:00:00Z", "custom_fields": [{"id": 101, "value": "pro"}]}, cat, synced_at=now)
    t2 = transform_ticket({"id": 2, "subject": "Null Date", "status": "open", "created_at": None, "updated_at": None}, cat, synced_at=now)
    t1_scrub = transform_ticket({"id": 1, "subject": "SCRUBBED", "status": "deleted", "created_at": "2026-12-01T10:00:00Z", "custom_fields": [{"id": 101, "value": "X"}]}, cat, synced_at=now)
    return cat, build_table_schema("tickets", cat), t1, t2, t1_scrub


def test_parquet_monthly_partition_unknown_fallback_0644_and_scrub(tmp_path: Path):
    cat, schema, t1, t2, t1_scrub = _sample_tickets()
    dest = ParquetDestination(tmp_path / "out", partition_by_month=True)
    dest.write_chunk("tickets", [t1, t2], schema)
    dest.flush_stream("tickets")

    dec_file = tmp_path / "out" / "tickets" / "year=2026" / "month=12" / "part-00000.parquet"
    unk_file = tmp_path / "out" / "tickets" / "year=unknown" / "month=unknown" / "part-00000.parquet"
    assert dec_file.exists()
    assert unk_file.exists()
    assert stat.S_IMODE(dec_file.stat().st_mode) == 0o644

    # Repeat scrubbed sync preserves subject & cf_*
    dest.write_chunk("tickets", [t1_scrub], schema)
    dest.flush_stream("tickets")
    rows = pq.read_table(dec_file).to_pylist()
    assert len(rows) == 1
    assert rows[0]["subject"] == "One"
    assert rows[0]["is_scrubbed"] is True
    assert rows[0][cat.by_id[101].column_name] == "Pro"
    dest.close()


def test_s3_parquet_destination_with_local_fs_mock(tmp_path: Path):
    _, schema, t1, _, _ = _sample_tickets()
    root = tmp_path / "s3root"
    (root / "test-bucket").mkdir(parents=True)
    local_fs = pafs.SubTreeFileSystem(str(root), pafs.LocalFileSystem())
    dest = S3ParquetDestination("s3://test-bucket/zp", filesystem=local_fs)
    dest.write_chunk("tickets", [t1], schema)
    dest.flush_stream("tickets")
    dest.close()
    assert (root / "test-bucket" / "zp" / "tickets" / "year=2026" / "month=12" / "part-00000.parquet").exists()


def test_sql_merge_generators_have_qualify_and_idempotent_scrub_guard():
    cols = ["ticket_id", "subject", "status", "is_deleted", "is_scrubbed", "deleted_detected_at", "updated_at", "synced_at"]
    bq_sql = build_bq_merge_sql("p.d.tickets", "p.d.__stg_tickets_1", "tickets", cols, "ticket_id")
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY `ticket_id` ORDER BY `_zp_seq` DESC) = 1" in bq_sql
    assert "SELECT * EXCEPT(`_zp_seq`)" in bq_sql
    assert "CASE WHEN S.`is_scrubbed` THEN T.`subject` ELSE S.`subject` END" in bq_sql
    assert "COALESCE(T.`deleted_detected_at`, S.`deleted_detected_at`)" in bq_sql

    sf_sql = build_sf_merge_sql("DB.SC.TICKETS", "ZP_STG_TICKETS_1", "tickets", cols, "ticket_id")
    assert 'QUALIFY ROW_NUMBER() OVER (PARTITION BY "TICKET_ID" ORDER BY "_ZP_SEQ" DESC) = 1' in sf_sql
    assert 'EXCLUDE ("_ZP_SEQ")' in sf_sql
    assert 'CASE WHEN S."IS_SCRUBBED" THEN T."SUBJECT" ELSE S."SUBJECT" END' in sf_sql

    pg_sql = build_pg_upsert_sql("zendesk", "tickets", "tmp_zp_tickets", cols, "ticket_id").as_string(None)
    assert "ON CONFLICT" in pg_sql
    assert "EXCLUDED.is_scrubbed" in pg_sql
    assert "COALESCE" in pg_sql


def test_snowflake_destination_utc_put_copy_options():
    cur = MagicMock()
    cur.fetchone.return_value = None
    cur.__enter__.return_value = cur
    cur.__exit__.return_value = False
    conn = MagicMock()
    conn.cursor.return_value = cur

    _, schema, t1, _, _ = _sample_tickets()
    dest = SnowflakeDestination(database="ANALYTICS", schema="ZENDESK", conn=conn)
    dest.write_chunk("tickets", [t1], schema)
    dest.flush_stream("tickets")
    dest.close()

    executed = [" ".join(str(a[0]).split()) for a, _ in cur.execute.call_args_list]
    assert any("ALTER SESSION SET TIMEZONE = 'UTC'" in q for q in executed)
    assert any("AUTO_COMPRESS=FALSE" in q for q in executed)
    assert any("USE_LOGICAL_TYPE=TRUE" in q for q in executed)
    assert any("MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE" in q for q in executed)
    assert any("QUALIFY ROW_NUMBER()" in q for q in executed)
