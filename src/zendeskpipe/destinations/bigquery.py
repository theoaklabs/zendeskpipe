"""Google BigQuery destination with 25K-row Parquet staging loads & QUALIFY MERGE."""

from __future__ import annotations

import json
import os
import re
import tempfile
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from zendeskpipe.destinations.base import (
    SCRUBBED_OVERWRITE_COLS,
    dedupe_rows,
    rows_to_typed_table,
)
from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS

STATE_TABLE = "_zendeskpipe_state"
BQ_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
BQ_REF_PART_RE = re.compile(r"^[a-zA-Z0-9_-]{1,128}$")


def _check_bq_ident(name: str) -> str:
    if not BQ_IDENT_RE.match(name):
        raise ValueError(f"Unsafe BigQuery identifier: '{name}'")
    return name


def _check_bq_ref(ref: str) -> str:
    parts = ref.split(".")
    if not parts or not all(BQ_REF_PART_RE.match(p) for p in parts):
        raise ValueError(f"Unsafe BigQuery table reference: '{ref}'")
    return ref


def _arrow_to_bq_type(dtype: pa.DataType) -> str:
    if pa.types.is_int64(dtype):
        return "INT64"
    if pa.types.is_float64(dtype):
        return "FLOAT64"
    if pa.types.is_boolean(dtype):
        return "BOOL"
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP"
    return "STRING"


def build_bq_merge_sql(
    target_ref: str,
    staging_ref: str,
    table_name: str,
    col_names: list[str],
    pk: str,
) -> str:
    """Build deterministic BigQuery MERGE using _zp_seq QUALIFY dedupe & idempotent scrub guard."""
    _check_bq_ref(target_ref)
    _check_bq_ref(staging_ref)
    _check_bq_ident(pk)
    safe_cols = [_check_bq_ident(c) for c in col_names]
    update_clauses: list[str] = []
    for c in safe_cols:
        if c == pk:
            continue
        if table_name == "tickets" and c == "deleted_detected_at":
            update_clauses.append(
                f"T.`{c}` = COALESCE(T.`{c}`, S.`{c}`)"
            )
        elif table_name == "tickets" and c not in SCRUBBED_OVERWRITE_COLS:
            update_clauses.append(
                f"T.`{c}` = CASE WHEN S.`is_scrubbed` THEN T.`{c}` ELSE S.`{c}` END"
            )
        else:
            update_clauses.append(f"T.`{c}` = S.`{c}`")

    cols_sql = ", ".join(f"`{c}`" for c in col_names)
    vals_sql = ", ".join(f"S.`{c}`" for c in col_names)
    return (
        f"MERGE `{target_ref}` T "
        f"USING ("
        f"SELECT * EXCEPT(`_zp_seq`) FROM `{staging_ref}` "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY `{pk}` ORDER BY `_zp_seq` DESC) = 1"
        f") S "
        f"ON T.`{pk}` = S.`{pk}` "
        f"WHEN MATCHED THEN UPDATE SET {', '.join(update_clauses)} "
        f"WHEN NOT MATCHED THEN INSERT ({cols_sql}) VALUES ({vals_sql})"
    )


class BigQueryDestination:
    """BigQuery streaming staging loader (WRITE_APPEND + ALLOW_FIELD_ADDITION + per-stream MERGE)."""

    def __init__(
        self,
        project: str,
        dataset: str,
        *,
        location: str | None = None,
        client: Any | None = None,
    ) -> None:
        from google.cloud import bigquery  # type: ignore[import-untyped]

        self._bq = bigquery
        self.project = project
        self.dataset = dataset
        self.location = location
        self.client = client if client is not None else bigquery.Client(project=project, location=location)
        self._ensure_dataset()
        self._staging_tables: dict[str, str] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._seq = 0

    def _table_ref(self, table_name: str) -> str:
        return f"{self.project}.{self.dataset}.{table_name}"

    def _ensure_dataset(self) -> None:
        ds_ref = f"{self.project}.{self.dataset}"
        ds = self._bq.Dataset(ds_ref)
        if self.location:
            ds.location = self.location
        self.client.create_dataset(ds, exists_ok=True)
        state_schema = [
            self._bq.SchemaField("source_key", "STRING", mode="REQUIRED"),
            self._bq.SchemaField("state_json", "STRING", mode="REQUIRED"),
            self._bq.SchemaField("updated_at", "TIMESTAMP"),
        ]
        self.client.create_table(
            self._bq.Table(self._table_ref(STATE_TABLE), schema=state_schema),
            exists_ok=True,
        )

    def load_state(self) -> SyncState:
        query = (
            f"SELECT state_json FROM `{self._table_ref(STATE_TABLE)}` "
            "WHERE source_key = 'default' ORDER BY updated_at DESC LIMIT 1"
        )
        rows = list(self.client.query(query).result())
        if not rows:
            return SyncState()
        return SyncState.from_dict(json.loads(rows[0]["state_json"]))

    def save_state(self, state: SyncState) -> None:
        state_ref = self._table_ref(STATE_TABLE)
        payload = json.dumps(state.to_dict(), sort_keys=True)
        job_config = self._bq.QueryJobConfig(
            query_parameters=[
                self._bq.ScalarQueryParameter("payload", "STRING", payload),
            ]
        )
        query = (
            f"MERGE `{state_ref}` T "
            "USING (SELECT 'default' AS source_key, @payload AS state_json, CURRENT_TIMESTAMP() AS updated_at) S "
            "ON T.source_key = S.source_key "
            "WHEN MATCHED THEN UPDATE SET state_json = S.state_json, updated_at = S.updated_at "
            "WHEN NOT MATCHED THEN INSERT (source_key, state_json, updated_at) "
            "VALUES (S.source_key, S.state_json, S.updated_at)"
        )
        self.client.query(query, job_config=job_config).result()

    def _ensure_target_schema(self, table_name: str, schema: pa.Schema) -> None:
        ref = self._table_ref(table_name)
        bq_fields = [self._bq.SchemaField(f.name, _arrow_to_bq_type(f.type)) for f in schema]
        table = self.client.create_table(self._bq.Table(ref, schema=bq_fields), exists_ok=True)
        existing = {sf.name for sf in (table.schema or [])}
        additions = [sf for sf in bq_fields if sf.name not in existing]
        if additions:
            table.schema = list(table.schema or []) + additions
            self.client.update_table(table, ["schema"])

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        self._ensure_target_schema(table_name, schema)
        self._schemas[table_name] = schema

        staging_ref = self._staging_tables.get(table_name)
        if staging_ref is None:
            staging_ref = self._table_ref(f"__stg_{table_name}_{uuid.uuid4().hex[:8]}")
            self._staging_tables[table_name] = staging_ref

        seq_vals = list(range(self._seq + 1, self._seq + 1 + len(deduped)))
        self._seq += len(deduped)
        arrow_tbl = rows_to_typed_table(deduped, schema, seq_values=seq_vals)

        fd, tmp_path = tempfile.mkstemp(prefix=".zp_bq_", suffix=".parquet")
        os.close(fd)
        try:
            pq.write_table(arrow_tbl, tmp_path, compression="snappy")
            job_config = self._bq.LoadJobConfig(
                source_format=self._bq.SourceFormat.PARQUET,
                write_disposition=self._bq.WriteDisposition.WRITE_APPEND,
                schema_update_options=[self._bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
            )
            with open(tmp_path, "rb") as fh:
                self.client.load_table_from_file(fh, staging_ref, job_config=job_config).result()
        finally:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    def flush_stream(self, table_name: str) -> None:
        staging_ref = self._staging_tables.pop(table_name, None)
        schema = self._schemas.pop(table_name, None)
        if not staging_ref or schema is None:
            return
        target_ref = self._table_ref(table_name)
        pk = TABLE_PRIMARY_KEYS[table_name]
        col_names = [f.name for f in schema]
        merge_sql = build_bq_merge_sql(target_ref, staging_ref, table_name, col_names, pk)
        try:
            self.client.query(merge_sql).result()
        finally:
            self.client.delete_table(staging_ref, not_found_ok=True)

    def close(self) -> None:
        for ref in list(self._staging_tables.values()):
            self.client.delete_table(ref, not_found_ok=True)
        self._staging_tables.clear()
