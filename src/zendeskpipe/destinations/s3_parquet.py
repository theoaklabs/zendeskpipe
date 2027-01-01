"""Monthly-partitioned S3 / Cloudflare R2 / MinIO Parquet destination."""

from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from zendeskpipe.destinations.base import (
    align_row_value,
    dedupe_rows,
    merge_ticket_row,
    partition_key_for_row,
    rows_to_typed_table,
    unify_arrow_schemas,
)
from zendeskpipe.state import SyncState
from zendeskpipe.transform import PARTITIONED_TABLES, TABLE_PRIMARY_KEYS

STATE_FILENAME = "_zendeskpipe_state.json"


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    parsed = urlparse(s3_uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Invalid S3 URI '{s3_uri}'. Expected s3://<bucket>/<prefix>.")
    prefix = re.sub(r"/+", "/", parsed.path).strip("/")
    return parsed.netloc, prefix


class S3ParquetDestination:
    """S3-compatible destination (AWS S3, Cloudflare R2, MinIO) compacting modified months only."""

    def __init__(
        self,
        s3_uri: str,
        *,
        endpoint_url: str | None = None,
        region: str | None = None,
        partition_by_month: bool = True,
        filesystem: Any | None = None,
    ) -> None:
        self.bucket, self.prefix = parse_s3_uri(s3_uri)
        self.partition_by_month = partition_by_month
        if filesystem is not None:
            self.fs = filesystem
        else:
            kwargs: dict[str, Any] = {}
            if region:
                kwargs["region"] = region
            if endpoint_url:
                kwargs["endpoint_override"] = endpoint_url
                kwargs["force_virtual_addressing"] = False
            self.fs = pafs.S3FileSystem(**kwargs)

        self._stage_root = Path(tempfile.mkdtemp(prefix=".zp_s3_stage_"))
        self._dirty: dict[str, dict[str, list[Path]]] = {}
        self._schemas: dict[str, pa.Schema] = {}
        self._chunk_seq = 0

    def _object_path(self, rel_path: str) -> str:
        rel = rel_path.lstrip("/")
        if self.prefix:
            return f"{self.bucket}/{self.prefix}/{rel}"
        return f"{self.bucket}/{rel}"

    def _state_path(self) -> str:
        return self._object_path(STATE_FILENAME)

    def _read_existing_parquet(self, obj_path: str) -> pa.Table | None:
        try:
            info = self.fs.get_file_info(obj_path)
            if info.type == pafs.FileType.NotFound:
                return None
            if info.type != pafs.FileType.File:
                raise OSError(f"Expected Parquet file at '{obj_path}', got {info.type}.")
            with self.fs.open_input_file(obj_path) as fh:
                return pq.read_table(fh)
        except FileNotFoundError:
            return None

    def load_state(self) -> SyncState:
        path = self._state_path()
        try:
            info = self.fs.get_file_info(path)
            if info.type == pafs.FileType.NotFound:
                return SyncState()
            if info.type != pafs.FileType.File:
                raise OSError(f"Expected state file at '{path}', got {info.type}.")
            with self.fs.open_input_stream(path) as fh:
                return SyncState.from_dict(json.loads(fh.read().decode("utf-8")))
        except FileNotFoundError:
            return SyncState()
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Failed to read S3 state file '{path}': {exc}. "
                "Inspect/restore the object or explicitly remove it before running --full-refresh."
            ) from exc

    def save_state(self, state: SyncState) -> None:
        path = self._state_path()
        parent = path.rsplit("/", 1)[0]
        if parent and parent != path:
            try:
                self.fs.create_dir(parent, recursive=True)
            except OSError:
                pass
        data = json.dumps(state.to_dict(), indent=2, sort_keys=True).encode("utf-8")
        with self.fs.open_output_stream(path) as fh:
            fh.write(data)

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
            pq.write_table(rows_to_typed_table(part_rows, schema), stage_file, compression="snappy")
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
            tbl_prefix = self._object_path(table_name)
            try:
                root_infos = self.fs.get_file_info(
                    pafs.FileSelector(tbl_prefix, recursive=False, allow_not_found=True)
                )
            except FileNotFoundError:
                root_infos = []
            except OSError as exc:
                raise RuntimeError(
                    f"Cannot list existing objects under '{tbl_prefix}' before switching "
                    f"to --partition-by-month ({exc}). Refusing to proceed automatically; "
                    "retry or use a separate --s3-uri prefix."
                ) from exc
            empty_root_stub: str | None = None
            for info in sorted(root_infos, key=lambda i: i.path):
                if info.type != pafs.FileType.File or not info.path.endswith(".parquet"):
                    continue
                try:
                    with self.fs.open_input_file(info.path) as fh:
                        root_rows = pq.read_metadata(fh).num_rows
                except Exception as exc:
                    raise RuntimeError(
                        f"Cannot inspect existing unpartitioned object '{info.path}' before switching "
                        f"to --partition-by-month ({exc}). Refusing to delete it automatically; "
                        "inspect or remove it manually, or use a separate --s3-uri prefix."
                    ) from exc
                if root_rows > 0:
                    raise ValueError(
                        f"Refusing to delete populated unpartitioned file '{info.path}' "
                        f"({root_rows:,} rows) when switching to --partition-by-month. "
                        "Use a separate --s3-uri prefix or clear the table prefix and run --full-refresh."
                    )
                if info.path.endswith("/part-00000.parquet") or info.path == f"{table_name}/part-00000.parquet":
                    empty_root_stub = info.path
            if empty_root_stub is not None:
                try:
                    self.fs.delete_file(empty_root_stub)
                except OSError:
                    pass

        # Guard reverse switch (--partition-by-month -> --no-partition-by-month) against duplicates.
        if not is_partitioned and table_name in PARTITIONED_TABLES:
            tbl_prefix = self._object_path(table_name)
            try:
                infos = self.fs.get_file_info(
                    pafs.FileSelector(tbl_prefix, recursive=True, allow_not_found=True)
                )
            except OSError as exc:
                raise RuntimeError(
                    f"Cannot list existing objects under '{tbl_prefix}' before switching "
                    f"to --no-partition-by-month ({exc}). Use a separate --s3-uri prefix."
                ) from exc
            prefix_slash = tbl_prefix.strip("/") + "/"
            empty_stubs: list[str] = []
            for info in infos:
                if info.type != pafs.FileType.File:
                    continue
                info_norm = info.path.lstrip("/")
                rel = info_norm[len(prefix_slash) :] if info_norm.startswith(prefix_slash) else info_norm
                if not (rel.startswith("year=") and "/month=" in rel and rel.endswith(".parquet")):
                    continue
                try:
                    with self.fs.open_input_file(info.path) as fh:
                        p_rows = pq.read_metadata(fh).num_rows
                except Exception as exc:
                    raise RuntimeError(
                        f"Cannot inspect existing partitioned object '{info.path}' before switching "
                        f"to --no-partition-by-month ({exc}). Use a separate --s3-uri prefix."
                    ) from exc
                if p_rows > 0:
                    raise ValueError(
                        f"Cannot switch '{table_name}' from --partition-by-month to --no-partition-by-month "
                        f"in-place because partitioned object '{info.path}' contains {p_rows:,} existing row(s). "
                        "Use a separate --s3-uri prefix or clear the table prefix and run --full-refresh."
                    )
                empty_stubs.append(info.path)
            for obj_path in empty_stubs:
                try:
                    self.fs.delete_file(obj_path)
                except OSError:
                    pass

        # Load staged rows in global arrival order (chunk_seq encoded in stage filename suffix).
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
            # Remove leftover 0-row year=unknown/month=unknown stub once any real partition arrives.
            if any(pkey and pkey != "year=unknown/month=unknown" for pkey in incoming_by_part):
                unk_stub = self._object_path(f"{table_name}/year=unknown/month=unknown/part-00000.parquet")
                try:
                    info = self.fs.get_file_info(unk_stub)
                    if info.type == pafs.FileType.File:
                        with self.fs.open_input_file(unk_stub) as fh:
                            if pq.read_metadata(fh).num_rows == 0:
                                self.fs.delete_file(unk_stub)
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
                # timestamp in another partition this run.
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
                table_path = self._object_path(table_name)
                try:
                    infos = self.fs.get_file_info(
                        pafs.FileSelector(table_path, recursive=True, allow_not_found=True)
                    )
                except FileNotFoundError:
                    infos = []
                for info in sorted(infos, key=lambda i: i.path):
                    if info.type != pafs.FileType.File or not info.path.endswith("/part-00000.parquet"):
                        continue
                    table_prefix_norm = table_path.strip("/") + "/"
                    info_norm = info.path.lstrip("/")
                    rel_part = (
                        info_norm[len(table_prefix_norm) :].strip("/")
                        if info_norm.startswith(table_prefix_norm)
                        else info_norm.strip("/")
                    )
                    if "/" not in rel_part:
                        continue
                    existing_pkey = rel_part.rsplit("/", 1)[0]
                    try:
                        with self.fs.open_input_file(info.path) as fh:
                            pk_tbl = pq.read_table(fh, columns=[pk])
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
            rel = f"{table_name}/{pkey}/part-00000.parquet" if pkey else f"{table_name}/part-00000.parquet"
            obj_path = self._object_path(rel)
            part_unified = unified
            merged_by_pk: dict[Any, dict[str, Any]] = {}

            existing_tbl = self._read_existing_parquet(obj_path)
            if existing_tbl is not None:
                part_unified = (
                    unify_arrow_schemas(existing_tbl.schema, part_unified)
                    if part_unified is not None
                    else existing_tbl.schema
                )
                for row in existing_tbl.to_pylist():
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
                {f.name: align_row_value(row.get(f.name), f.type) for f in part_unified}
                for _, row in sorted(merged_by_pk.items(), key=lambda kv: str(kv[0]))
            ]
            final_tbl = rows_to_typed_table(ordered_rows, part_unified)
            fd, tmp_name = tempfile.mkstemp(prefix=".zp_s3_out_", suffix=".parquet", dir=str(self._stage_root))
            os.close(fd)
            try:
                pq.write_table(final_tbl, tmp_name, compression="snappy")
                parent = obj_path.rsplit("/", 1)[0]
                if parent and parent != obj_path:
                    try:
                        self.fs.create_dir(parent, recursive=True)
                    except OSError:
                        pass
                with open(tmp_name, "rb") as src, self.fs.open_output_stream(obj_path) as dst:
                    shutil.copyfileobj(src, dst)
            finally:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass

    def ensure_empty_table(self, table_name: str, schema: pa.Schema) -> None:
        """Write a 0-row typed Parquet file on S3/R2 when a stream completes cleanly with no rows."""
        table_path = self._object_path(table_name)
        try:
            infos = self.fs.get_file_info(pafs.FileSelector(table_path, recursive=True, allow_not_found=True))
        except FileNotFoundError:
            infos = []
        if any(i.type == pafs.FileType.File and i.path.endswith(".parquet") for i in infos):
            return

        rel = (
            f"{table_name}/year=unknown/month=unknown/part-00000.parquet"
            if (self.partition_by_month and table_name in PARTITIONED_TABLES)
            else f"{table_name}/part-00000.parquet"
        )
        obj_path = self._object_path(rel)
        empty_tbl = rows_to_typed_table([], schema)
        fd, tmp_name = tempfile.mkstemp(prefix=".zp_s3_empty_", suffix=".parquet", dir=str(self._stage_root))
        os.close(fd)
        try:
            pq.write_table(empty_tbl, tmp_name, compression="snappy")
            parent = obj_path.rsplit("/", 1)[0]
            if parent and parent != obj_path:
                try:
                    self.fs.create_dir(parent, recursive=True)
                except OSError:
                    pass
            with open(tmp_name, "rb") as src, self.fs.open_output_stream(obj_path) as dst:
                shutil.copyfileobj(src, dst)
        finally:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass

    def close(self) -> None:
        shutil.rmtree(self._stage_root, ignore_errors=True)
