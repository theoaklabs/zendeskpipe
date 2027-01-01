"""Monthly-partitioned DuckDB-ready local Parquet destination with 0o644 atomic writes."""

from __future__ import annotations

import json
import os
import shutil
import stat
import tempfile
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from zendeskpipe.destinations.base import (
    align_row_value,
    dedupe_rows,
    merge_ticket_row,
    partition_key_for_row,
    rows_to_typed_table,
    unify_arrow_schemas,
)
from zendeskpipe.state import SyncState, atomic_write_json
from zendeskpipe.transform import PARTITIONED_TABLES, TABLE_PRIMARY_KEYS

STATE_FILENAME = "_zendeskpipe_state.json"


def atomic_write_parquet(target_path: Path, table: pa.Table) -> None:
    """Atomically write Snappy Parquet with 0o644 permissions for Docker host access."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".zp_pq_", suffix=".tmp", dir=str(target_path.parent)
    )
    os.close(fd)
    try:
        pq.write_table(table, tmp_name, compression="snappy")
        os.chmod(
            tmp_name,
            stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH,
        )
        os.replace(tmp_name, target_path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


class ParquetDestination:
    """Local Parquet writer compacting only modified monthly partitions per stream."""

    def __init__(self, output_dir: str | Path, *, partition_by_month: bool = True) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.partition_by_month = partition_by_month
        self.state_path = self.output_dir / STATE_FILENAME
        self._stage_root = Path(tempfile.mkdtemp(prefix=".zp_stage_"))
        self._dirty: dict[str, dict[str, list[Path]]] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._chunk_seq = 0

    def load_state(self) -> SyncState:
        if not self.state_path.exists():
            return SyncState()
        try:
            return SyncState.from_dict(json.loads(self.state_path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            return SyncState()

    def save_state(self, state: SyncState) -> None:
        atomic_write_json(self.state_path, state.to_dict())

    def _target_file(self, table_name: str, part_key: str) -> Path:
        if part_key:
            return self.output_dir / table_name / part_key / "part-00000.parquet"
        return self.output_dir / table_name / "part-00000.parquet"

    def write_chunk(self, table_name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        deduped = dedupe_rows(table_name, rows)
        if not deduped:
            return

        if table_name in self._schemas:
            self._schemas[table_name] = unify_arrow_schemas(self._schemas[table_name], schema)
        else:
            self._schemas[table_name] = schema

        grouped: dict[str, list[dict[str, Any]]] = {}
        if self.partition_by_month and table_name in PARTITIONED_TABLES:
            for r in deduped:
                pkey = partition_key_for_row(table_name, r)
                grouped.setdefault(pkey, []).append(r)
        else:
            grouped[""] = deduped

        table_dirty = self._dirty.setdefault(table_name, {})
        for pkey, part_rows in grouped.items():
            self._chunk_seq += 1
            safe_part = pkey.replace("/", "_") if pkey else "all"
            stage_file = self._stage_root / f"{table_name}_{safe_part}_{self._chunk_seq:06d}.parquet"
            arrow_tbl = rows_to_typed_table(part_rows, schema)
            pq.write_table(arrow_tbl, stage_file, compression="snappy")
            table_dirty.setdefault(pkey, []).append(stage_file)

    def flush_stream(self, table_name: str) -> None:
        table_dirty = self._dirty.pop(table_name, None)
        if not table_dirty:
            return
        pk = TABLE_PRIMARY_KEYS[table_name]
        base_schema = self._schemas.get(table_name)

        for pkey, stage_files in sorted(table_dirty.items()):
            target = self._target_file(table_name, pkey)
            existing_rows: list[dict[str, Any]] = []
            unified = base_schema
            if target.exists():
                existing_tbl = pq.read_table(target)
                unified = (
                    unify_arrow_schemas(existing_tbl.schema, unified)
                    if unified is not None
                    else existing_tbl.schema
                )
                existing_rows = existing_tbl.to_pylist()

            merged_by_pk: dict[Any, dict[str, Any]] = {}
            for row in existing_rows:
                k = row.get(pk)
                if k is not None:
                    merged_by_pk[k] = row

            for sf in stage_files:
                chunk_tbl = pq.read_table(sf)
                unified = (
                    unify_arrow_schemas(unified, chunk_tbl.schema)
                    if unified is not None
                    else chunk_tbl.schema
                )
                for row in chunk_tbl.to_pylist():
                    k = row.get(pk)
                    if k is None:
                        continue
                    prev = merged_by_pk.get(k)
                    if prev is not None and table_name == "tickets":
                        merged_by_pk[k] = merge_ticket_row(prev, row)
                    else:
                        merged_by_pk[k] = row
                try:
                    sf.unlink()
                except OSError:
                    pass

            if not merged_by_pk or unified is None:
                continue

            ordered_rows = [
                {
                    f.name: align_row_value(row.get(f.name), f.type)
                    for f in unified
                }
                for _, row in sorted(merged_by_pk.items(), key=lambda kv: str(kv[0]))
            ]
            final_tbl = rows_to_typed_table(ordered_rows, unified)
            atomic_write_parquet(target, final_tbl)

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Write a 0-row typed Parquet file when a stream completes cleanly with no rows."""
        table_dir = self.output_dir / table_name
        if table_dir.exists() and any(table_dir.rglob("*.parquet")):
            return
        empty_tbl = rows_to_typed_table([], schema)
        atomic_write_parquet(self._target_file(table_name, ""), empty_tbl)

    def close(self) -> None:
        shutil.rmtree(self._stage_root, ignore_errors=True)
