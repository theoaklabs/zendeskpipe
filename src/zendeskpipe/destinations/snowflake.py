"""Snowflake destination with UTC session, Parquet PUT/COPY, and QUALIFY MERGE."""

from __future__ import annotations

import json
import os
import re
import tempfile
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from cryptography.hazmat.primitives import serialization

from zendeskpipe.destinations.base import (
    SCRUBBED_OVERWRITE_COLS,
    dedupe_rows,
    rows_to_typed_table,
)
from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS

IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")
STATE_TABLE = "_ZENDESKPIPE_STATE"


def _arrow_to_sf_type(dtype: pa.DataType) -> str:
    if pa.types.is_int64(dtype):
        return "NUMBER(38,0)"
    if pa.types.is_float64(dtype):
        return "FLOAT"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP_TZ"
    return "VARCHAR"


def _check_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"Unsafe Snowflake identifier: '{name}'")
    return name


def _check_sf_ref(ref: str) -> str:
    parts = ref.split(".")
    if not parts or not all(IDENT_RE.match(p) for p in parts):
        raise ValueError(f"Unsafe Snowflake table reference: '{ref}'")
    return ref


def build_sf_merge_sql(
    target_table: str,
    staging_table: str,
    table_name: str,
    col_names: list[str],
    pk: str,
) -> str:
    """Build deterministic Snowflake MERGE using _zp_seq QUALIFY dedupe & idempotent scrub guard."""
    _check_sf_ref(target_table)
    _check_sf_ref(staging_table)
    _check_ident(pk)
    safe_cols = [_check_ident(c) for c in col_names]
    update_clauses: list[str] = []
    for c in safe_cols:
        uc = c.upper()
        if c == pk:
            continue
        if table_name == "tickets" and c == "deleted_detected_at":
            update_clauses.append(f'T."{uc}" = COALESCE(T."{uc}", S."{uc}")')
        elif table_name == "tickets" and c not in SCRUBBED_OVERWRITE_COLS:
            update_clauses.append(
                f'T."{uc}" = CASE WHEN S."IS_SCRUBBED" THEN T."{uc}" ELSE S."{uc}" END'
            )
        else:
            update_clauses.append(f'T."{uc}" = S."{uc}"')

    up_pk = pk.upper()
    cols_sql = ", ".join(f'"{c.upper()}"' for c in col_names)
    vals_sql = ", ".join(f'S."{c.upper()}"' for c in col_names)
    return (
        f"MERGE INTO {target_table} T "
        f"USING ("
        f'SELECT * EXCLUDE ("_ZP_SEQ") FROM {staging_table} '
        f'QUALIFY ROW_NUMBER() OVER (PARTITION BY "{up_pk}" ORDER BY "_ZP_SEQ" DESC) = 1'
        f") S "
        f'ON T."{up_pk}" = S."{up_pk}" '
        f"WHEN MATCHED THEN UPDATE SET {', '.join(update_clauses)} "
        f"WHEN NOT MATCHED THEN INSERT ({cols_sql}) VALUES ({vals_sql})"
    )


def _load_private_key_der(key_path: str, passphrase: str | None) -> bytes:
    raw = Path(key_path).read_bytes()
    pwd = passphrase.encode("utf-8") if passphrase else None
    key = serialization.load_pem_private_key(raw, password=pwd)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


class SnowflakeDestination:
    """Snowflake adapter using UTC session, unquoted temp table stages, PUT/COPY, and MERGE."""

    def __init__(
        self,
        *,
        account: str = "",
        user: str = "",
        database: str = "",
        schema: str = "PUBLIC",
        warehouse: str = "",
        role: str | None = None,
        password: str | None = None,
        private_key_path: str | None = None,
        private_key_passphrase: str | None = None,
        conn: Any | None = None,
    ) -> None:
        self.database = _check_ident(database) if database else ""
        self.schema = _check_ident(schema)
        self._owns_conn = conn is None
        if conn is not None:
            self.conn = conn
        else:
            import snowflake.connector  # type: ignore[import-untyped]

            kwargs: dict[str, Any] = {
                "account": account,
                "user": user,
                "database": database,
                "schema": schema,
                "warehouse": warehouse,
            }
            if role:
                kwargs["role"] = role
            if private_key_path:
                kwargs["private_key"] = _load_private_key_der(
                    private_key_path, private_key_passphrase
                )
            elif password:
                kwargs["password"] = password
            else:
                raise ValueError(
                    "Snowflake requires SNOWFLAKE_PRIVATE_KEY_PATH (recommended) or SNOWFLAKE_PASSWORD."
                )
            self.conn = snowflake.connector.connect(**kwargs)

        with self.conn.cursor() as cur:
            cur.execute("ALTER SESSION SET TIMEZONE = 'UTC'")
            cur.execute(
                f"CREATE TABLE IF NOT EXISTS {self._fq(STATE_TABLE)} ("
                '"SOURCE_KEY" VARCHAR PRIMARY KEY, '
                '"STATE_JSON" VARCHAR NOT NULL, '
                '"UPDATED_AT" TIMESTAMP_TZ)'
            )

        self._staging_tables: dict[str, str] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._ensured_cols: dict[str, set[str]] = {}
        self._seq = 0

    def _fq(self, table_name: str) -> str:
        name = _check_ident(table_name).upper()
        if self.database:
            return f"{self.database.upper()}.{self.schema.upper()}.{name}"
        return f"{self.schema.upper()}.{name}"

    def load_state(self) -> SyncState:
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT \"STATE_JSON\" FROM {self._fq(STATE_TABLE)} WHERE \"SOURCE_KEY\" = 'default' LIMIT 1"
            )
            row = cur.fetchone()
        if not row or not row[0]:
            return SyncState()
        return SyncState.from_dict(json.loads(row[0]))

    def save_state(self, state: SyncState) -> None:
        payload = json.dumps(state.to_dict(), sort_keys=True)
        with self.conn.cursor() as cur:
            cur.execute(
                f"MERGE INTO {self._fq(STATE_TABLE)} T "
                "USING (SELECT 'default' AS \"SOURCE_KEY\", %s AS \"STATE_JSON\", CURRENT_TIMESTAMP() AS \"UPDATED_AT\") S "
                'ON T."SOURCE_KEY" = S."SOURCE_KEY" '
                'WHEN MATCHED THEN UPDATE SET "STATE_JSON" = S."STATE_JSON", "UPDATED_AT" = S."UPDATED_AT" '
                'WHEN NOT MATCHED THEN INSERT ("SOURCE_KEY", "STATE_JSON", "UPDATED_AT") '
                'VALUES (S."SOURCE_KEY", S."STATE_JSON", S."UPDATED_AT")',
                (payload,),
            )

    def _ensure_table(self, table_fq: str, schema: pa.Schema, *, is_temp: bool = False) -> None:
        pk = TABLE_PRIMARY_KEYS.get(table_fq.split(".")[-1].lower())
        col_defs = []
        for f in schema:
            sf_type = _arrow_to_sf_type(f.type)
            col_upper = _check_ident(f.name).upper()
            pk_sql = " PRIMARY KEY" if (not is_temp and pk and f.name == pk) else ""
            col_defs.append(f'"{col_upper}" {sf_type}{pk_sql}')
        if is_temp:
            col_defs.append('"_ZP_SEQ" NUMBER(38,0)')
        kind = "TEMPORARY TABLE" if is_temp else "TABLE"
        key = table_fq
        with self.conn.cursor() as cur:
            if key not in self._ensured_cols:
                cur.execute(f"CREATE {kind} IF NOT EXISTS {table_fq} ({', '.join(col_defs)})")
                self._ensured_cols[key] = {_check_ident(f.name).upper() for f in schema}
            else:
                known = self._ensured_cols[key]
                for f in schema:
                    col_upper = _check_ident(f.name).upper()
                    if col_upper not in known:
                        cur.execute(
                            f'ALTER TABLE {table_fq} ADD COLUMN IF NOT EXISTS "{col_upper}" {_arrow_to_sf_type(f.type)}'
                        )
                        known.add(col_upper)

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        target_fq = self._fq(table_name)
        self._ensure_table(target_fq, schema, is_temp=False)
        self._schemas[table_name] = schema

        stg_name = self._staging_tables.get(table_name)
        if stg_name is None:
            stg_name = f"ZP_STG_{table_name.upper()}_{uuid.uuid4().hex[:8].upper()}"
            self._staging_tables[table_name] = stg_name
        self._ensure_table(stg_name, schema, is_temp=True)

        seq_vals = list(range(self._seq + 1, self._seq + 1 + len(deduped)))
        self._seq += len(deduped)
        arrow_tbl = rows_to_typed_table(deduped, schema, seq_values=seq_vals)
        # Uppercase column names for MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE clarity.
        arrow_tbl = arrow_tbl.rename_columns([name.upper() for name in arrow_tbl.column_names])

        fd, tmp_path = tempfile.mkstemp(prefix="zp_sf_", suffix=".parquet")
        os.close(fd)
        try:
            pq.write_table(arrow_tbl, tmp_path, compression="snappy")
            uri = Path(tmp_path).resolve().as_uri()
            with self.conn.cursor() as cur:
                cur.execute(f"PUT {uri} @%{stg_name} AUTO_COMPRESS=FALSE")
                cur.execute(
                    f"COPY INTO {stg_name} FROM @%{stg_name} "
                    "FILE_FORMAT=(TYPE=PARQUET USE_LOGICAL_TYPE=TRUE) "
                    "MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE PURGE=TRUE"
                )
        finally:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    def flush_stream(self, table_name: str) -> None:
        stg_name = self._staging_tables.pop(table_name, None)
        schema = self._schemas.pop(table_name, None)
        if not stg_name or schema is None:
            return
        target_fq = self._fq(table_name)
        pk = TABLE_PRIMARY_KEYS[table_name]
        col_names = [f.name for f in schema]
        merge_sql = build_sf_merge_sql(target_fq, stg_name, table_name, col_names, pk)
        try:
            with self.conn.cursor() as cur:
                cur.execute(merge_sql)
        finally:
            with self.conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {stg_name}")
            self._ensured_cols.pop(stg_name, None)

    def close(self) -> None:
        for stg_name in list(self._staging_tables.values()):
            try:
                with self.conn.cursor() as cur:
                    cur.execute(f"DROP TABLE IF EXISTS {stg_name}")
            except Exception:
                pass
        self._staging_tables.clear()
        if self._owns_conn:
            self.conn.close()
