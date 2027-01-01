"""PostgreSQL destination using 5,000-row TEMP COPY + idempotent ON CONFLICT upserts."""

from __future__ import annotations

import json
import re
from typing import Any

import pyarrow as pa
import psycopg
from psycopg import sql

from zendeskpipe.destinations.base import SCRUBBED_OVERWRITE_COLS, dedupe_rows
from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS, strip_nul

IDENT_RE = re.compile(r"\A[a-zA-Z_][a-zA-Z0-9_]{0,62}\Z")
STATE_TABLE = "_zendeskpipe_state"


def _arrow_to_pg_type(dtype: pa.DataType) -> str:
    if pa.types.is_int64(dtype):
        return "BIGINT"
    if pa.types.is_float64(dtype):
        return "DOUBLE PRECISION"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP WITH TIME ZONE"
    return "TEXT"


def _check_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier: '{name}'")
    return name


def build_pg_upsert_sql(
    schema_name: str,
    table_name: str,
    temp_name: str,
    col_names: list[str],
    pk: str,
) -> sql.Composed:
    """Build parameterized ON CONFLICT upsert SQL with idempotent scrubbed-ticket preservation."""
    safe_schema = _check_ident(schema_name)
    safe_table = _check_ident(table_name)
    safe_temp = _check_ident(temp_name)
    safe_pk = _check_ident(pk)
    safe_cols = [_check_ident(c) for c in col_names]

    col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in safe_cols)
    set_clauses: list[sql.Composed] = []
    for c in safe_cols:
        if c == safe_pk:
            continue
        if table_name == "tickets" and c == "deleted_detected_at":
            expr = sql.SQL("{col} = COALESCE({tgt}.{col}, EXCLUDED.{col})").format(
                col=sql.Identifier(c),
                tgt=sql.Identifier(safe_schema, safe_table),
            )
        elif table_name == "tickets" and c not in SCRUBBED_OVERWRITE_COLS:
            expr = sql.SQL(
                "{col} = CASE WHEN EXCLUDED.is_scrubbed THEN {tgt}.{col} ELSE EXCLUDED.{col} END"
            ).format(
                col=sql.Identifier(c),
                tgt=sql.Identifier(safe_schema, safe_table),
            )
        else:
            expr = sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
        set_clauses.append(expr)

    return sql.SQL(
        "INSERT INTO {tgt} ({cols}) SELECT {cols} FROM {tmp} "
        "ON CONFLICT ({pk}) DO UPDATE SET {updates}"
    ).format(
        tgt=sql.Identifier(safe_schema, safe_table),
        cols=col_idents,
        tmp=sql.Identifier(safe_temp),
        pk=sql.Identifier(safe_pk),
        updates=sql.SQL(", ").join(set_clauses),
    )


class PostgresDestination:
    """psycopg v3 PostgreSQL adapter streaming 5K-row COPY batches into TEMP tables."""

    BATCH_SIZE = 5_000

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "zendesk",
        conn: Any | None = None,
    ) -> None:
        self.schema = _check_ident(schema)
        self._owns_conn = conn is None
        self.conn = conn if conn is not None else psycopg.connect(dsn, autocommit=False)
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM pg_namespace WHERE nspname = %s",
                    (self.schema,),
                )
                if cur.fetchone() is None:
                    cur.execute(
                        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self.schema))
                    )
                cur.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {} ("
                        "source_key TEXT PRIMARY KEY, "
                        "state_json TEXT NOT NULL, "
                        "updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()"
                        ")"
                    ).format(sql.Identifier(self.schema, STATE_TABLE))
                )
            self.conn.commit()
        except BaseException:
            try:
                self.conn.rollback()
            except Exception:
                pass
            if self._owns_conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
            raise
        self._ensured_cols: dict[str, dict[str, str]] = {}

    def load_state(self) -> SyncState:
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    sql.SQL("SELECT state_json FROM {} WHERE source_key = 'default'").format(
                        sql.Identifier(self.schema, STATE_TABLE)
                    )
                )
                row = cur.fetchone()
            self.conn.commit()
        except BaseException:
            try:
                self.conn.rollback()
            except Exception:
                pass
            raise
        if not row or not row[0]:
            return SyncState()
        try:
            return SyncState.from_dict(json.loads(row[0]))
        except (TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Failed to parse Postgres state JSON in '{self.schema}.{STATE_TABLE}': {exc}. "
                "Inspect/restore the state row or run with --full-refresh after clearing it."
            ) from exc

    def save_state(self, state: SyncState) -> None:
        payload = json.dumps(state.to_dict(), sort_keys=True)
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    sql.SQL(
                        "INSERT INTO {} (source_key, state_json, updated_at) "
                        "VALUES ('default', %s, NOW()) "
                        "ON CONFLICT (source_key) DO UPDATE "
                        "SET state_json = EXCLUDED.state_json, updated_at = NOW()"
                    ).format(sql.Identifier(self.schema, STATE_TABLE)),
                    (payload,),
                )
            self.conn.commit()
        except BaseException:
            try:
                self.conn.rollback()
            except Exception:
                pass
            raise

    def _ensure_table_and_columns(self, table_name: str, schema: pa.Schema) -> dict[str, str]:
        """Ensure target table and columns exist, returning effective target PG column types."""
        safe_table = _check_ident(table_name)
        pk = _check_ident(TABLE_PRIMARY_KEYS[table_name])
        desired = {_check_ident(f.name): _arrow_to_pg_type(f.type) for f in schema}

        if table_name not in self._ensured_cols:
            col_defs = [
                sql.SQL("{} {}{}").format(
                    sql.Identifier(c),
                    sql.SQL(pg_type),
                    sql.SQL(" PRIMARY KEY") if c == pk else sql.SQL(""),
                )
                for c, pg_type in desired.items()
            ]
            with self.conn.cursor() as cur:
                cur.execute(
                    sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                        sql.Identifier(self.schema, safe_table),
                        sql.SQL(", ").join(col_defs),
                    )
                )
                cur.execute(
                    "SELECT column_name, data_type FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s",
                    (self.schema, safe_table),
                )
                existing_cols = {str(r[0]): str(r[1]).upper() for r in cur.fetchall()}
        else:
            existing_cols = dict(self._ensured_cols[table_name])

        with self.conn.cursor() as cur:
            for c, pg_type in desired.items():
                if c not in existing_cols:
                    cur.execute(
                        sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                            sql.Identifier(self.schema, safe_table),
                            sql.Identifier(c),
                            sql.SQL(pg_type),
                        )
                    )
                    existing_cols[c] = pg_type
                elif c.startswith("cf_"):
                    cur_t = existing_cols[c]
                    if cur_t == pg_type:
                        continue
                    if cur_t in {"TEXT", "CHARACTER VARYING"}:
                        continue
                    if pg_type == "DOUBLE PRECISION" and cur_t in {"BIGINT", "INTEGER", "SMALLINT"}:
                        cur.execute(
                            sql.SQL(
                                "ALTER TABLE {} ALTER COLUMN {} TYPE DOUBLE PRECISION USING {}::DOUBLE PRECISION"
                            ).format(
                                sql.Identifier(self.schema, safe_table),
                                sql.Identifier(c),
                                sql.Identifier(c),
                            )
                        )
                        existing_cols[c] = "DOUBLE PRECISION"
                    elif pg_type in {"BIGINT", "INTEGER", "SMALLINT"} and cur_t == "DOUBLE PRECISION":
                        # Keep target DOUBLE PRECISION; temp table uses DOUBLE PRECISION.
                        continue
                    else:
                        # Widen any other incompatible cf_* conflict to TEXT on target + temp.
                        cur.execute(
                            sql.SQL(
                                "ALTER TABLE {} ALTER COLUMN {} TYPE TEXT USING {}::TEXT"
                            ).format(
                                sql.Identifier(self.schema, safe_table),
                                sql.Identifier(c),
                                sql.Identifier(c),
                            )
                        )
                        existing_cols[c] = "TEXT"
        return existing_cols

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Ensure a 0-row typed Postgres table exists when a stream completes with no rows."""
        try:
            cols = self._ensure_table_and_columns(table_name, schema)
            self.conn.commit()
            self._ensured_cols[table_name] = cols
        except BaseException:
            try:
                self.conn.rollback()
            except Exception:
                pass
            raise

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        pk = TABLE_PRIMARY_KEYS[table_name]
        col_names = [f.name for f in schema]
        temp_name = f"tmp_zp_{table_name}"

        try:
            target_types = self._ensure_table_and_columns(table_name, schema)
            self.conn.commit()
            self._ensured_cols[table_name] = target_types
        except BaseException:
            try:
                self.conn.rollback()
            except Exception:
                pass
            raise

        effective_types: dict[str, str] = {}
        for f in schema:
            desired_t = _arrow_to_pg_type(f.type)
            tgt_t = target_types.get(f.name, desired_t)
            if f.name.startswith("cf_") and tgt_t in {"TEXT", "CHARACTER VARYING"}:
                effective_types[f.name] = "TEXT"
            elif f.name.startswith("cf_") and tgt_t == "DOUBLE PRECISION":
                effective_types[f.name] = "DOUBLE PRECISION"
            else:
                effective_types[f.name] = desired_t

        temp_col_defs = sql.SQL(", ").join(
            sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(effective_types[c]))
            for c in col_names
        )

        for start in range(0, len(deduped), self.BATCH_SIZE):
            batch = deduped[start : start + self.BATCH_SIZE]
            try:
                with self.conn.cursor() as cur:
                    cur.execute(
                        sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
                            sql.Identifier(temp_name), temp_col_defs
                        )
                    )
                    copy_sql = sql.SQL("COPY {} ({}) FROM STDIN").format(
                        sql.Identifier(temp_name),
                        sql.SQL(", ").join(sql.Identifier(c) for c in col_names),
                    )
                    with cur.copy(copy_sql) as copy:
                        for row in batch:
                            vals = []
                            for c in col_names:
                                v = strip_nul(row.get(c))
                                if v is not None and effective_types[c] == "TEXT" and not isinstance(v, str):
                                    v = str(v)
                                vals.append(v)
                            copy.write_row(tuple(vals))
                    cur.execute(
                        build_pg_upsert_sql(self.schema, table_name, temp_name, col_names, pk)
                    )
                self.conn.commit()
            except BaseException:
                try:
                    self.conn.rollback()
                except Exception:
                    pass
                raise

    def flush_stream(self, table_name: str) -> None:
        # Postgres commits per 5K-row COPY batch.
        return

    def close(self) -> None:
        if self._owns_conn:
            self.conn.close()
