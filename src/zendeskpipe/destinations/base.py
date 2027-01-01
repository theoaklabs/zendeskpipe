"""Shared destination protocol, chunk dedupe, partition keys, and scrubbed-ticket merge helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Protocol

import pyarrow as pa

from zendeskpipe.state import SyncState
from zendeskpipe.transform import TABLE_PRIMARY_KEYS

SCRUBBED_OVERWRITE_COLS = frozenset(
    {"status", "is_deleted", "is_scrubbed", "updated_at", "synced_at"}
)


class SyncDestination(Protocol):
    def load_state(self) -> SyncState: ...
    def save_state(self, state: SyncState) -> None: ...
    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None: ...
    def flush_stream(self, table_name: str) -> None: ...
    def close(self) -> None: ...


def partition_key_for_row(table_name: str, row: dict[str, Any]) -> str:
    """Resolve Hive partition key with safe fallback for null timestamps."""
    ts: Any = None
    if table_name == "ticket_metric_events":
        ts = row.get("event_time")
    else:
        ts = row.get("created_at") or row.get("updated_at") or row.get("deleted_detected_at")
    if isinstance(ts, datetime):
        dt = ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        return f"year={dt.year:04d}/month={dt.month:02d}"
    return "year=unknown/month=unknown"


def dedupe_rows(table_name: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Last-write-wins Python deduplication by primary key within a chunk."""
    pk = TABLE_PRIMARY_KEYS[table_name]
    out: dict[Any, dict[str, Any]] = {}
    for row in rows:
        key = row.get(pk)
        if key is None:
            continue
        prev = out.get(key)
        if prev is not None and table_name == "tickets":
            out[key] = merge_ticket_row(prev, row)
        else:
            out[key] = row
    return list(out.values())


def merge_ticket_row(existing: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """Idempotent scrubbed-ticket merge (safe across Day 30 and Day 35+ repeat syncs)."""
    incoming_scrubbed = bool(incoming.get("is_scrubbed"))
    merged = dict(existing)
    for col, new_val in incoming.items():
        if col == "deleted_detected_at":
            merged[col] = existing.get(col) if existing.get(col) is not None else new_val
        elif col in SCRUBBED_OVERWRITE_COLS or col == "ticket_id":
            merged[col] = new_val
        elif incoming_scrubbed:
            merged[col] = existing.get(col)
        else:
            merged[col] = new_val
    return merged


def rows_to_typed_table(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    seq_values: list[int] | None = None,
) -> pa.Table:
    """Build strictly typed PyArrow Table from row dicts (zero pa.null() columns)."""
    cols: dict[str, list[Any]] = {}
    for field in schema:
        cols[field.name] = [r.get(field.name) for r in rows]
    table = pa.table(cols, schema=schema)
    if seq_values is not None:
        table = table.append_column("_zp_seq", pa.array(seq_values, type=pa.int64()))
    return table


def unify_arrow_schemas(left: pa.Schema, right: pa.Schema) -> pa.Schema:
    """Unify two PyArrow schemas safely (numeric/timestamp promotion, else string)."""
    merged_fields: list[pa.Field] = []
    left_map = {f.name: f.type for f in left}
    right_map = {f.name: f.type for f in right}
    seen: set[str] = set()
    for name in [f.name for f in left] + [f.name for f in right]:
        if name in seen:
            continue
        seen.add(name)
        lt = left_map.get(name)
        rt = right_map.get(name)
        if lt is None:
            merged_fields.append(pa.field(name, rt))
        elif rt is None or lt == rt:
            merged_fields.append(pa.field(name, lt))
        elif pa.types.is_null(lt):
            merged_fields.append(pa.field(name, rt))
        elif pa.types.is_null(rt):
            merged_fields.append(pa.field(name, lt))
        elif (pa.types.is_integer(lt) and pa.types.is_floating(rt)) or (
            pa.types.is_floating(lt) and pa.types.is_integer(rt)
        ):
            merged_fields.append(pa.field(name, pa.float64()))
        elif pa.types.is_timestamp(lt) and pa.types.is_timestamp(rt):
            merged_fields.append(pa.field(name, pa.timestamp("us", tz="UTC")))
        else:
            merged_fields.append(pa.field(name, pa.string()))
    return pa.schema(merged_fields)


def align_row_value(val: Any, target_type: pa.DataType) -> Any:
    if val is None:
        return None
    if pa.types.is_string(target_type) and not isinstance(val, str):
        return str(val)
    if pa.types.is_floating(target_type) and isinstance(val, int) and not isinstance(val, bool):
        return float(val)
    return val
