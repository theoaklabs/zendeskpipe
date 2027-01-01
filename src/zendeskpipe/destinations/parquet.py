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
    """Atomically write Snappy Parquet with fsync and 0o644 permissions for Docker host access."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".zp_pq_", suffix=".tmp", dir=str(target_path.parent)
    )
    os.close(fd)
    try:
        pq.write_table(table, tmp_name, compression="snappy")
        with open(tmp_name, "rb+") as fh:
            os.fsync(fh.fileno())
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
        except FileNotFoundError:
            return SyncState()
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Failed to read state file '{self.state_path}': {exc}. "
                "Inspect/restore the file or explicitly remove it before running --full-refresh."
            ) from exc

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
        is_partitioned = self.partition_by_month and table_name in PARTITIONED_TABLES

        # Guard legacy unpartitioned root files: two-pass fail-closed, delete only 0-row part-00000.parquet.
        if is_partitioned and any(pkey for pkey in table_dirty):
            tbl_dir = self.output_dir / table_name
            if tbl_dir.exists():
                empty_root_stub: Path | None = None
                for root_file in sorted(tbl_dir.glob("*.parquet")):
                    if not root_file.is_file():
                        continue
                    try:
                        root_rows = pq.read_metadata(root_file).num_rows
                    except Exception as exc:
                        raise RuntimeError(
                            f"Cannot inspect existing unpartitioned file '{root_file}' before switching "
                            f"to --partition-by-month ({exc}). Refusing to delete it automatically; "
                            "inspect or remove it manually, or use a separate --output-dir."
                        ) from exc
                    if root_rows > 0:
                        raise ValueError(
                            f"Refusing to delete populated unpartitioned file '{root_file}' "
                            f"({root_rows:,} rows) when switching to --partition-by-month. "
                            "Use a separate --output-dir or clear the table directory and run --full-refresh."
                        )
                    if root_file.name == "part-00000.parquet":
                        empty_root_stub = root_file
                if empty_root_stub is not None:
                    try:
                        empty_root_stub.unlink()
                    except OSError:
                        pass

        # Guard reverse switch (--partition-by-month -> --no-partition-by-month) against duplicates.
        # Two-pass: validate all partitions before removing any 0-row stubs.
        if not is_partitioned and table_name in PARTITIONED_TABLES:
            tbl_dir = self.output_dir / table_name
            if tbl_dir.exists():
                empty_stubs: list[Path] = []
                for ep in sorted(tbl_dir.glob("year=*/month=*/**/*.parquet")):
                    if not ep.is_file():
                        continue
                    try:
                        p_rows = pq.read_metadata(ep).num_rows
                    except Exception as exc:
                        raise RuntimeError(
                            f"Cannot inspect existing partitioned file '{ep}' before switching "
                            f"to --no-partition-by-month ({exc}). Use a separate --output-dir."
                        ) from exc
                    if p_rows > 0:
                        raise ValueError(
                            f"Cannot switch '{table_name}' from --partition-by-month to --no-partition-by-month "
                            f"in-place because partitioned file '{ep}' contains {p_rows:,} existing row(s). "
                            "Use a separate --output-dir or clear the table directory and run --full-refresh."
                        )
                    empty_stubs.append(ep)
                for ep in empty_stubs:
                    try:
                        ep.unlink()
                    except OSError:
                        pass
                    cur = ep.parent
                    while cur != tbl_dir and cur.is_relative_to(tbl_dir):
                        try:
                            cur.rmdir()
                        except OSError:
                            break
                        cur = cur.parent

        # Load staged rows in global arrival order (chunk_seq encoded in stage filename suffix)
        # so multi-partition fallback relocation never reverses chunk arrival order.
        all_stage_entries: list[tuple[int, str, Path]] = []
        for pkey, stage_files in table_dirty.items():
            for sf in stage_files:
                try:
                    seq_key = int(sf.stem.rsplit("_", 1)[-1])
                except ValueError:
                    seq_key = 0
                all_stage_entries.append((seq_key, pkey, sf))
        all_stage_entries.sort(key=lambda item: item[0])

        incoming_by_part: dict[str, list[tuple[int, dict[str, Any]]]] = {}
        unified = base_schema
        row_seq = 0
        for _, pkey, sf in all_stage_entries:
            chunk_tbl = pq.read_table(sf)
            unified = (
                unify_arrow_schemas(unified, chunk_tbl.schema)
                if unified is not None
                else chunk_tbl.schema
            )
            for row in chunk_tbl.to_pylist():
                row_seq += 1
                incoming_by_part.setdefault(pkey, []).append((row_seq, row))
            try:
                sf.unlink()
            except OSError:
                pass

        if not incoming_by_part:
            return

        # Cross-partition relocation for rows missing their primary partition timestamp (or scrubbed tickets).
        if is_partitioned:
            # Remove leftover 0-row year=unknown/month=unknown stub once any real partition arrives
            # so Hive year/month partition types stay BIGINT and DuckDB SELECT * never mismatches.
            if any(pkey and pkey != "year=unknown/month=unknown" for pkey in incoming_by_part):
                unk_stub = self._target_file(table_name, "year=unknown/month=unknown")
                if unk_stub.exists():
                    try:
                        if pq.read_metadata(unk_stub).num_rows == 0:
                            unk_stub.unlink()
                            try:
                                unk_stub.parent.rmdir()
                                unk_stub.parent.parent.rmdir()
                            except OSError:
                                pass
                    except Exception:
                        pass

            def _missing_primary_ts(r: dict[str, Any]) -> bool:
                if table_name == "ticket_metric_events":
                    return r.get("event_time") is None
                return r.get("created_at") is None

            fallback_pks: dict[Any, set[str]] = {}
            for pkey, part_entries in incoming_by_part.items():
                for _, row in part_entries:
                    rv = row.get(pk)
                    if rv is None:
                        continue
                    needs_scan = (
                        (table_name == "tickets" and (bool(row.get("is_scrubbed")) or _missing_primary_ts(row)))
                        or (table_name != "tickets" and _missing_primary_ts(row))
                        or pkey == "year=unknown/month=unknown"
                    )
                    if needs_scan:
                        fallback_pks.setdefault(rv, set()).add(pkey)

            if fallback_pks:
                # 1. Relocate fallback rows ONLY when the same PK also arrived with a real primary
                # timestamp in another partition this run (never let one fallback claim another).
                incoming_pk_home: dict[Any, str] = {}
                for pkey, part_entries in sorted(incoming_by_part.items()):
                    if pkey == "year=unknown/month=unknown":
                        continue
                    for _, r in part_entries:
                        rk = r.get(pk)
                        if rk is None:
                            continue
                        if _missing_primary_ts(r):
                            continue
                        if table_name == "tickets" and bool(r.get("is_scrubbed")):
                            continue
                        incoming_pk_home.setdefault(rk, pkey)

                for k, home_pkey in incoming_pk_home.items():
                    src_pkeys = fallback_pks.pop(k, None)
                    if not src_pkeys:
                        continue
                    relocated: list[tuple[int, dict[str, Any]]] = []
                    for src_pkey in sorted(src_pkeys):
                        if src_pkey == home_pkey:
                            continue
                        src_entries = incoming_by_part.get(src_pkey, [])
                        kept_src: list[tuple[int, dict[str, Any]]] = []
                        for seq_r, r in src_entries:
                            if r.get(pk) == k:
                                relocated.append((seq_r, r))
                            else:
                                kept_src.append((seq_r, r))
                        if kept_src:
                            incoming_by_part[src_pkey] = kept_src
                        else:
                            incoming_by_part.pop(src_pkey, None)
                    if relocated:
                        incoming_by_part.setdefault(home_pkey, []).extend(relocated)

            if fallback_pks:
                table_dir = self.output_dir / table_name
                if table_dir.exists():
                    for pq_file in sorted(table_dir.rglob("part-00000.parquet")):
                        rel_parts = pq_file.relative_to(table_dir).parts
                        if len(rel_parts) < 3:
                            continue
                        existing_pkey = "/".join(rel_parts[:-1])
                        try:
                            pk_tbl = pq.read_table(pq_file, columns=[pk])
                        except Exception:
                            continue
                        disk_pks = set(pk_tbl.column(pk).to_pylist())
                        found = [k for k in (disk_pks & set(fallback_pks.keys()))]
                        if not found:
                            continue
                        relocated_disk: list[tuple[int, dict[str, Any]]] = []
                        for k in found:
                            src_pkeys = fallback_pks.pop(k, set())
                            for src_pkey in sorted(src_pkeys):
                                if src_pkey == existing_pkey:
                                    continue
                                src_entries = incoming_by_part.get(src_pkey, [])
                                kept_src = []
                                for seq_r, r in src_entries:
                                    if r.get(pk) == k:
                                        relocated_disk.append((seq_r, r))
                                    else:
                                        kept_src.append((seq_r, r))
                                if kept_src:
                                    incoming_by_part[src_pkey] = kept_src
                                else:
                                    incoming_by_part.pop(src_pkey, None)
                        if relocated_disk:
                            incoming_by_part.setdefault(existing_pkey, []).extend(relocated_disk)

        for pkey, part_entries in sorted(incoming_by_part.items()):
            target = self._target_file(table_name, pkey)
            existing_rows: list[dict[str, Any]] = []
            part_unified = unified
            if target.exists():
                existing_tbl = pq.read_table(target)
                part_unified = (
                    unify_arrow_schemas(existing_tbl.schema, part_unified)
                    if part_unified is not None
                    else existing_tbl.schema
                )
                existing_rows = existing_tbl.to_pylist()

            merged_by_pk: dict[Any, dict[str, Any]] = {}
            for row in existing_rows:
                k = row.get(pk)
                if k is not None:
                    merged_by_pk[k] = row

            for _, row in sorted(part_entries, key=lambda item: item[0]):
                k = row.get(pk)
                if k is None:
                    continue
                prev = merged_by_pk.get(k)
                if prev is not None and table_name == "tickets":
                    merged_by_pk[k] = merge_ticket_row(prev, row)
                else:
                    merged_by_pk[k] = row

            if not merged_by_pk or part_unified is None:
                continue

            ordered_rows = [
                {
                    f.name: align_row_value(row.get(f.name), f.type)
                    for f in part_unified
                }
                for _, row in sorted(merged_by_pk.items(), key=lambda kv: str(kv[0]))
            ]
            final_tbl = rows_to_typed_table(ordered_rows, part_unified)
            atomic_write_parquet(target, final_tbl)

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Write a 0-row typed Parquet file when a stream completes cleanly with no rows."""
        table_dir = self.output_dir / table_name
        if table_dir.exists() and any(table_dir.rglob("*.parquet")):
            return
        empty_tbl = rows_to_typed_table([], schema)
        part_key = (
            "year=unknown/month=unknown"
            if (self.partition_by_month and table_name in PARTITIONED_TABLES)
            else ""
        )
        atomic_write_parquet(self._target_file(table_name, part_key), empty_tbl)

    def close(self) -> None:
        shutil.rmtree(self._stage_root, ignore_errors=True)
