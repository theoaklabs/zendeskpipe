"""Multi-stream checkpoint state, field column pinning, and subdomain tracking."""

from __future__ import annotations

import json
import os
import stat
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from zendeskpipe.license import LicenseEntitlements, LicenseError, normalize_subdomain

STATE_SCHEMA_VERSION = 1


@dataclass
class SyncState:
    schema_version: int = STATE_SCHEMA_VERSION
    licensed_subdomains_by_key: dict[str, list[str]] = field(default_factory=dict)
    sources: dict[str, dict[str, Any]] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "SyncState":
        if not data or not isinstance(data, dict):
            return cls()
        raw_licensed = data.get("licensed_subdomains_by_key")
        licensed: dict[str, list[str]] = {}
        if isinstance(raw_licensed, dict):
            for fp, subs in raw_licensed.items():
                if isinstance(subs, list):
                    licensed[str(fp)] = sorted(
                        {normalize_subdomain(str(s)) for s in subs if normalize_subdomain(str(s))}
                    )
        raw_sources = data.get("sources")
        sources: dict[str, dict[str, Any]] = {}
        if isinstance(raw_sources, dict):
            for key, entry in raw_sources.items():
                if isinstance(entry, dict):
                    sources[str(key)] = entry
        return cls(
            schema_version=int(data.get("schema_version") or STATE_SCHEMA_VERSION),
            licensed_subdomains_by_key=licensed,
            sources=sources,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "licensed_subdomains_by_key": {
                k: sorted(set(v)) for k, v in sorted(self.licensed_subdomains_by_key.items())
            },
            "sources": self.sources,
        }

    def source_entry(self, source_key: str) -> dict[str, Any]:
        entry = self.sources.get(source_key)
        if not isinstance(entry, dict):
            entry = {
                "updated_at": None,
                "field_column_map": {},
                "streams": {},
            }
            self.sources[source_key] = entry
        entry.setdefault("field_column_map", {})
        entry.setdefault("streams", {})
        return entry

    def get_field_column_map(self, source_key: str) -> dict[str, str]:
        entry = self.source_entry(source_key)
        fmap = entry.get("field_column_map")
        if not isinstance(fmap, dict):
            fmap = {}
            entry["field_column_map"] = fmap
        return fmap

    def get_stream(self, source_key: str, stream_name: str) -> dict[str, Any]:
        streams = self.source_entry(source_key)["streams"]
        st = streams.get(stream_name)
        if not isinstance(st, dict):
            st = {}
            streams[stream_name] = st
        return st

    def set_cursor_stream(
        self,
        source_key: str,
        stream_name: str,
        after_cursor: str | None,
        *,
        completed: bool,
        rows_last_run: int,
    ) -> None:
        entry = self.source_entry(source_key)
        st = self.get_stream(source_key, stream_name)
        st["mode"] = "cursor"
        if after_cursor:
            st["after_cursor"] = after_cursor
        st["completed"] = completed
        st["rows_last_run"] = int(rows_last_run)
        entry["updated_at"] = datetime.now(timezone.utc).isoformat()

    def advance_watermark_stream(
        self,
        source_key: str,
        stream_name: str,
        observed_epoch: int | None,
        *,
        completed: bool,
        rows_last_run: int,
        overlap_seconds: int = 60,
    ) -> int:
        """Persist strictly monotonic watermark = max(prev, observed_epoch - overlap)."""
        entry = self.source_entry(source_key)
        st = self.get_stream(source_key, stream_name)
        prev = int(st.get("watermark_epoch") or 0)
        if observed_epoch is not None:
            candidate = max(0, int(observed_epoch) - overlap_seconds)
            new_wm = max(prev, candidate)
        else:
            new_wm = prev
        st["mode"] = "time"
        st["watermark_epoch"] = new_wm
        st["completed"] = completed
        st["rows_last_run"] = int(rows_last_run)
        entry["updated_at"] = datetime.now(timezone.utc).isoformat()
        return new_wm

    def reset_source(self, source_key: str) -> None:
        """Reset stream checkpoints for --full-refresh while keeping field_column_map pinned."""
        entry = self.source_entry(source_key)
        entry["streams"] = {}
        entry.pop("initial_start_epoch", None)
        entry.pop("initial_start_tier", None)
        entry.pop("initial_since_days", None)
        entry.pop("checkpoint_tier", None)
        entry["updated_at"] = datetime.now(timezone.utc).isoformat()


def enforce_and_record_subdomain(
    state: SyncState,
    entitlements: LicenseEntitlements,
    subdomain: str,
) -> None:
    """Enforce max_subdomains across distinct synced subdomains (sync only, never audit/doctor)."""
    norm = normalize_subdomain(subdomain)
    if not norm:
        raise LicenseError("Invalid Zendesk subdomain.")

    # Explicit subdomain allowlist on key already checked in verify_license_key().
    if entitlements.subdomains:
        if norm not in entitlements.subdomains:
            allowed = ", ".join(entitlements.subdomains)
            raise LicenseError(
                f"License key is scoped to subdomain(s) [{allowed}], not '{norm}'."
            )
        return

    fp = entitlements.license_fingerprint or f"tier:{entitlements.tier}"
    seen = list(state.licensed_subdomains_by_key.get(fp, []))
    if norm in seen:
        return
    if entitlements.max_subdomains is not None and len(seen) >= entitlements.max_subdomains:
        raise LicenseError(
            f"Tier '{entitlements.tier}' allows at most {entitlements.max_subdomains} "
            f"Zendesk subdomain(s) (already tracked: {', '.join(seen)}). "
            f"Cannot sync '{norm}' without upgrading."
        )
    seen.append(norm)
    state.licensed_subdomains_by_key[fp] = sorted(set(seen))


def atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    """Atomically write JSON with 0o644 permissions for Docker host volume readability."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".zp_state_", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(
            tmp_name,
            stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH,
        )
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
