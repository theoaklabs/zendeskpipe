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
    unify_arrow_schemas,
)
from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS

IDENT_RE = re.compile(r"\A[a-zA-Z_][a-zA-Z0-9_]{0,62}\Z")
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


def _sf_base_type(raw_type: str) -> str:
    up = str(raw_type).upper().strip()
    if up.startswith(("VARCHAR", "TEXT", "STRING", "CHAR")):
        return "VARCHAR"
    if up.startswith(("NUMBER", "INT", "BIGINT", "SMALLINT", "DECIMAL", "NUMERIC")):
        return "NUMBER"
    if up.startswith(("FLOAT", "DOUBLE", "REAL")):
        return "FLOAT"
    if up.startswith("BOOL"):
        return "BOOLEAN"
    if up == "DATE":
        return "DATE"
    if up.startswith("TIMESTAMP_TZ"):
        return "TIMESTAMP_TZ"
    if up.startswith("TIMESTAMP"):
        return "TIMESTAMP"
    return up


def build_sf_merge_sql(
    target_table: str,
    staging_table: str,
    table_name: str,
    col_names: list[str],
    pk: str,
    target_types: dict[str, str] | None = None,
    source_types: dict[str, str] | None = None,
) -> str:
    """Build deterministic Snowflake MERGE preserving non-scrubbed data & intentional NULLs across chunks."""
    _check_sf_ref(target_table)
    _check_sf_ref(staging_table)
    _check_ident(pk)
    safe_cols = [_check_ident(c) for c in col_names]
    tgt_map = {k.upper(): v.upper() for k, v in (target_types or {}).items()}
    src_map = {k.upper(): v.upper() for k, v in (source_types or {}).items()}

    def _cast_expr(col: str, expr: str) -> str:
        uc = col.upper()
        t = tgt_map.get(uc)
        if not t or not col.startswith("cf_"):
            return expr
        tgt_base = _sf_base_type(t)
        src_raw = src_map.get(uc)
        src_base = _sf_base_type(src_raw) if src_raw else None
        if src_base is not None and src_base == tgt_base:
            return expr
        if tgt_base == "VARCHAR":
            return f"TO_VARCHAR({expr})"
        if src_base == "VARCHAR":
            return f"TRY_CAST({expr} AS {t})"
        return f"TRY_CAST(TO_VARCHAR({expr}) AS {t})"

    update_clauses: list[str] = []
    for c in safe_cols:
        uc = c.upper()
        if c == pk:
            continue
        s_expr = _cast_expr(c, f'S."{uc}"')
        if table_name == "tickets" and c == "deleted_detected_at":
            update_clauses.append(f'T."{uc}" = COALESCE(T."{uc}", {s_expr})')
        elif table_name == "tickets" and c not in SCRUBBED_OVERWRITE_COLS:
            update_clauses.append(
                f'T."{uc}" = CASE WHEN S."IS_SCRUBBED" AND NOT S."_ZP_HAS_UNSCRUBBED" THEN T."{uc}" ELSE {s_expr} END'
            )
        else:
            update_clauses.append(f'T."{uc}" = {s_expr}')

    up_pk = pk.upper()
    if table_name == "tickets":
        agg_exprs: list[str] = [
            f'"{up_pk}"',
            'BOOLOR_AGG(NOT COALESCE("IS_SCRUBBED", FALSE)) AS "_ZP_HAS_UNSCRUBBED"',
        ]
        for c in safe_cols:
            if c == pk:
                continue
            uc = c.upper()
            if c == "deleted_detected_at":
                agg_exprs.append(f'MIN("{uc}") AS "{uc}"')
            elif c in SCRUBBED_OVERWRITE_COLS:
                agg_exprs.append(f'MAX_BY("{uc}", "_ZP_SEQ") AS "{uc}"')
            else:
                agg_exprs.append(
                    f'MAX_BY("{uc}", IFF(COALESCE("IS_SCRUBBED", FALSE), 0, 1) * 1000000000000 + "_ZP_SEQ") AS "{uc}"'
                )
        using_sql = f'SELECT {", ".join(agg_exprs)} FROM {staging_table} GROUP BY "{up_pk}"'
    else:
        using_sql = (
            f'SELECT * EXCLUDE ("_ZP_SEQ") FROM {staging_table} '
            f'QUALIFY ROW_NUMBER() OVER (PARTITION BY "{up_pk}" ORDER BY "_ZP_SEQ" DESC) = 1'
        )

    cols_sql = ", ".join(f'"{c.upper()}"' for c in safe_cols)
    vals_sql = ", ".join(_cast_expr(c, f'S."{c.upper()}"') for c in safe_cols)
    return (
        f"MERGE INTO {target_table} T "
        f"USING ({using_sql}) S "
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
                "enable_server_session_keep_alive_auto_detection": False,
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

        try:
            with self.conn.cursor() as cur:
                cur.execute("ALTER SESSION SET TIMEZONE = 'UTC'")
                if self.database:
                    try:
                        cur.execute(
                            f"CREATE SCHEMA IF NOT EXISTS {self.database.upper()}.{self.schema.upper()}"
                        )
                    except Exception:
                        pass
                cur.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._fq(STATE_TABLE)} ("
                    '"SOURCE_KEY" VARCHAR PRIMARY KEY, '
                    '"STATE_JSON" VARCHAR NOT NULL, '
                    '"UPDATED_AT" TIMESTAMP_TZ)'
                )
            if callable(getattr(self.conn, "commit", None)):
                self.conn.commit()
        except BaseException:
            if self._owns_conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
            raise

        self._staging_tables: dict[str, str] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._ensured_cols: dict[str, set[str]] = {}
        self._target_types: dict[str, dict[str, str]] = {}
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
        try:
            return SyncState.from_dict(json.loads(row[0]))
        except (TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Failed to parse Snowflake state JSON in '{self._fq(STATE_TABLE)}': {exc}. "
                "Inspect/restore the state row or run with --full-refresh after clearing it."
            ) from exc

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
        if callable(getattr(self.conn, "commit", None)):
            self.conn.commit()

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
                known: set[str] = set()
                col_types: dict[str, str] = {}
                if not is_temp:
                    cur.execute(f"DESCRIBE TABLE {table_fq}")
                    desc_rows = cur.fetchall() or []
                    for r in desc_rows:
                        if r and r[0]:
                            cname = str(r[0]).upper()
                            known.add(cname)
                            if len(r) > 1 and r[1]:
                                col_types[cname] = str(r[1]).upper()
                if not known:
                    known = {_check_ident(f.name).upper() for f in schema}
                if not is_temp:
                    for f in schema:
                        col_types.setdefault(_check_ident(f.name).upper(), _arrow_to_sf_type(f.type))
                    self._target_types[key] = col_types
                self._ensured_cols[key] = known
            known = self._ensured_cols[key]
            for f in schema:
                col_upper = _check_ident(f.name).upper()
                if col_upper not in known:
                    sf_t = _arrow_to_sf_type(f.type)
                    cur.execute(
                        f'ALTER TABLE {table_fq} ADD COLUMN IF NOT EXISTS "{col_upper}" {sf_t}'
                    )
                    known.add(col_upper)
                    if not is_temp:
                        self._target_types.setdefault(key, {})[col_upper] = sf_t

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Ensure an empty typed Snowflake table exists when a stream completes with no rows."""
        self._ensure_table(self._fq(table_name), schema, is_temp=False)
        if callable(getattr(self.conn, "commit", None)):
            self.conn.commit()

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        target_fq = self._fq(table_name)
        self._ensure_table(target_fq, schema, is_temp=False)
        if table_name in self._schemas:
            self._schemas[table_name] = unify_arrow_schemas(self._schemas[table_name], schema)
        else:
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
            raw_posix = str(Path(tmp_path).resolve().as_posix()).replace("'", "\\'")
            with self.conn.cursor() as cur:
                cur.execute(f"PUT 'file://{raw_posix}' @%{stg_name} AUTO_COMPRESS=FALSE")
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
        merge_sql = build_sf_merge_sql(
            target_fq,
            stg_name,
            table_name,
            col_names,
            pk,
            target_types=self._target_types.get(target_fq),
            source_types={f.name.upper(): _arrow_to_sf_type(f.type) for f in schema},
        )
        try:
            with self.conn.cursor() as cur:
                cur.execute(merge_sql)
            if callable(getattr(self.conn, "commit", None)):
                self.conn.commit()
        finally:
            try:
                with self.conn.cursor() as cur:
                    cur.execute(f"DROP TABLE IF EXISTS {stg_name}")
            except Exception:
                pass
            self._ensured_cols.pop(stg_name, None)

    def close(self) -> None:
        try:
            for stg_name in list(self._staging_tables.values()):
                try:
                    with self.conn.cursor() as cur:
                        cur.execute(f"DROP TABLE IF EXISTS {stg_name}")
                except Exception:
                    pass
        finally:
            self._staging_tables.clear()
            if getattr(self, "_owns_conn", False) and callable(getattr(self.conn, "close", None)):
                self._owns_conn = False
                try:
                    self.conn.close()
                except Exception:
                    pass
