"""Google BigQuery destination with 25K-row Parquet staging loads & QUALIFY MERGE."""

from __future__ import annotations

import json
import os
import re
import tempfile
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from zendeskpipe.destinations.base import (
    SCRUBBED_OVERWRITE_COLS,
    dedupe_rows,
    rows_to_typed_table,
    unify_arrow_schemas,
)
from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS

STATE_TABLE = "_zendeskpipe_state"
BQ_IDENT_RE = re.compile(r"\A[a-zA-Z_][a-zA-Z0-9_]{0,127}\Z")
BQ_PROJECT_RE = re.compile(
    r"\A(?:[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?:)?[a-zA-Z0-9_-]{1,128}\Z"
)
BQ_REF_PART_RE = re.compile(r"\A[a-zA-Z0-9_-]{1,128}\Z")


def _check_bq_ident(name: str) -> str:
    if not BQ_IDENT_RE.match(name):
        raise ValueError(f"Unsafe BigQuery identifier: '{name}'")
    return name


def _check_bq_project(project: str) -> str:
    if not project or not BQ_PROJECT_RE.match(project):
        raise ValueError(f"Unsafe BigQuery project ID: '{project}'")
    return project


def _check_bq_ref(ref: str) -> str:
    parts = ref.split(".")
    if len(parts) < 2:
        raise ValueError(f"Unsafe BigQuery table reference: '{ref}'")
    # Allow optional domain-scoped project prefix (e.g., example.com:my-proj.dataset.table).
    if len(parts) == 3:
        _check_bq_project(parts[0])
        rest = parts[1:]
    elif len(parts) > 3 and ":" in parts[-3]:
        proj = ".".join(parts[:-2])
        _check_bq_project(proj)
        rest = parts[-2:]
    elif len(parts) == 2:
        rest = parts
    else:
        raise ValueError(f"Unsafe BigQuery table reference: '{ref}'")
    if not all(BQ_REF_PART_RE.match(p) for p in rest):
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


BQ_TYPE_ALIASES = {
    "INTEGER": "INT64",
    "INT": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
}


def _normalize_bq_type(raw_type: str) -> str:
    up = str(raw_type).upper()
    return BQ_TYPE_ALIASES.get(up, up)


def build_bq_merge_sql(
    target_ref: str,
    staging_ref: str,
    table_name: str,
    col_names: list[str],
    pk: str,
    target_types: dict[str, str] | None = None,
) -> str:
    """Build deterministic BigQuery MERGE preserving non-scrubbed data & intentional NULLs across chunks."""
    _check_bq_ref(target_ref)
    _check_bq_ref(staging_ref)
    _check_bq_ident(pk)
    safe_cols = [_check_bq_ident(c) for c in col_names]
    tgt_map = {k.lower(): _normalize_bq_type(v) for k, v in (target_types or {}).items()}

    def _cast_expr(col: str, expr: str) -> str:
        t = tgt_map.get(col.lower())
        if t:
            return f"SAFE_CAST({expr} AS {t})"
        return expr

    update_clauses: list[str] = []
    for c in safe_cols:
        if c == pk:
            continue
        s_expr = _cast_expr(c, f"S.`{c}`")
        if table_name == "tickets" and c == "deleted_detected_at":
            update_clauses.append(
                f"T.`{c}` = COALESCE(T.`{c}`, {s_expr})"
            )
        elif table_name == "tickets" and c not in SCRUBBED_OVERWRITE_COLS:
            update_clauses.append(
                f"T.`{c}` = CASE WHEN S.`is_scrubbed` AND NOT S.`_zp_has_unscrubbed` THEN T.`{c}` ELSE {s_expr} END"
            )
        else:
            update_clauses.append(f"T.`{c}` = {s_expr}")

    if table_name == "tickets":
        agg_exprs: list[str] = [
            f"`{pk}`",
            "LOGICAL_OR(NOT COALESCE(`is_scrubbed`, FALSE)) AS `_zp_has_unscrubbed`",
        ]
        for c in safe_cols:
            if c == pk:
                continue
            if c == "deleted_detected_at":
                agg_exprs.append(f"MIN(`{c}`) AS `{c}`")
            elif c in SCRUBBED_OVERWRITE_COLS:
                agg_exprs.append(
                    f"ARRAY_AGG(STRUCT(`{c}` AS v) ORDER BY `_zp_seq` DESC LIMIT 1)[OFFSET(0)].v AS `{c}`"
                )
            else:
                agg_exprs.append(
                    f"ARRAY_AGG(STRUCT(`{c}` AS v) ORDER BY CASE WHEN COALESCE(`is_scrubbed`, FALSE) THEN 0 ELSE 1 END DESC, `_zp_seq` DESC LIMIT 1)[OFFSET(0)].v AS `{c}`"
                )
        using_sql = f"SELECT {', '.join(agg_exprs)} FROM `{staging_ref}` GROUP BY `{pk}`"
    else:
        using_sql = (
            f"SELECT * EXCEPT(`_zp_seq`) FROM `{staging_ref}` "
            f"QUALIFY ROW_NUMBER() OVER (PARTITION BY `{pk}` ORDER BY `_zp_seq` DESC) = 1"
        )

    cols_sql = ", ".join(f"`{c}`" for c in safe_cols)
    vals_sql = ", ".join(_cast_expr(c, f"S.`{c}`") for c in safe_cols)
    return (
        f"MERGE `{target_ref}` T "
        f"USING ({using_sql}) S "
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
        self.project = _check_bq_project(project)
        self.dataset = _check_bq_ident(dataset)
        self.location = location
        self._owns_client = client is None
        self.client = client if client is not None else bigquery.Client(project=self.project, location=location)
        try:
            self._ensure_dataset()
        except BaseException:
            if self._owns_client and callable(getattr(self.client, "close", None)):
                try:
                    self.client.close()
                except Exception:
                    pass
            raise
        self._staging_tables: dict[str, str] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._target_types: dict[str, dict[str, str]] = {}
        self._seq = 0

    def _table_ref(self, table_name: str) -> str:
        return _check_bq_ref(f"{self.project}.{self.dataset}.{_check_bq_ident(table_name)}")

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
        try:
            return SyncState.from_dict(json.loads(rows[0]["state_json"]))
        except (TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Failed to parse BigQuery state JSON in '{self._table_ref(STATE_TABLE)}': {exc}. "
                "Inspect/restore the state row or run with --full-refresh after clearing it."
            ) from exc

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
        existing_lower = {sf.name.lower() for sf in (table.schema or [])}
        additions = [sf for sf in bq_fields if sf.name.lower() not in existing_lower]
        if additions:
            table.schema = list(table.schema or []) + additions
            self.client.update_table(table, ["schema"])
        self._target_types[table_name] = {
            sf.name.lower(): _normalize_bq_type(sf.field_type) for sf in (table.schema or bq_fields)
        }

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Ensure an empty typed BigQuery table exists when a stream completes with no rows."""
        self._ensure_target_schema(table_name, schema)

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        self._ensure_target_schema(table_name, schema)
        if table_name in self._schemas:
            self._schemas[table_name] = unify_arrow_schemas(self._schemas[table_name], schema)
        else:
            self._schemas[table_name] = schema

        staging_ref = self._staging_tables.get(table_name)
        if staging_ref is None:
            staging_ref = self._table_ref(f"__stg_{table_name}_{uuid.uuid4().hex[:8]}")
            self._staging_tables[table_name] = staging_ref
            # Set 24h expiration so SIGKILLed runs do not leak staging tables indefinitely.
            try:
                stg_tbl = self._bq.Table(staging_ref)
                stg_tbl.expires = datetime.now(timezone.utc) + timedelta(hours=24)
                self.client.create_table(stg_tbl, exists_ok=True)
            except Exception:
                pass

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
        target_types = self._target_types.pop(table_name, None)
        if not staging_ref or schema is None:
            return
        target_ref = self._table_ref(table_name)
        pk = TABLE_PRIMARY_KEYS[table_name]
        col_names = [f.name for f in schema]
        merge_sql = build_bq_merge_sql(
            target_ref, staging_ref, table_name, col_names, pk, target_types=target_types
        )
        try:
            self.client.query(merge_sql).result()
        finally:
            try:
                self.client.delete_table(staging_ref, not_found_ok=True)
            except Exception:
                pass

    def close(self) -> None:
        try:
            for ref in list(self._staging_tables.values()):
                try:
                    self.client.delete_table(ref, not_found_ok=True)
                except Exception:
                    pass
        finally:
            self._staging_tables.clear()
            if getattr(self, "_owns_client", False) and callable(getattr(self.client, "close", None)):
                self._owns_client = False
                try:
                    self.client.close()
                except Exception:
                    pass
