"""Sequential bounded-memory ZendeskPipe V1.0 sync orchestrator."""

from __future__ import annotations

import math
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from zendeskpipe.destinations.base import SyncDestination
from zendeskpipe.license import LicenseEntitlements, LicenseError, normalize_subdomain
from zendeskpipe.state import SyncState, enforce_and_record_subdomain
from zendeskpipe.transform import (
    FieldCatalog,
    build_table_schema,
    parse_int,
    transform_group,
    transform_metric_set,
    transform_organization,
    transform_satisfaction_rating,
    transform_ticket,
    transform_ticket_event,
    transform_ticket_field,
    transform_ticket_metric_event,
    transform_user,
)
from zendeskpipe.zendesk_client import (
    ZendeskAPIError,
    ZendeskClient,
    ZendeskForbiddenError,
)

CHUNK_SIZE = 25_000


@dataclass
class SyncConfig:
    dest_name: str
    support_type_scope: str = "all"
    since_days: int | None = None
    full_refresh: bool = False
    exclude_comments: bool = False
    exclude_free_text: bool = False
    hash_user_pii: bool = False
    pii_salt: str = ""
    include_raw_custom_fields: bool = False
    max_custom_field_columns: int = 150
    max_runtime_minutes: float | None = None


@dataclass
class SyncResult:
    exit_code: int
    tier: str
    subdomain: str
    truncated: bool = False
    partial_runtime: bool = False
    rows_by_table: dict[str, int] = field(default_factory=dict)
    skipped_streams: dict[str, str] = field(default_factory=dict)
    contacted_hosts: list[str] = field(default_factory=list)
    effective_since_days: int | None = None


def _capped_page_limits(tier: str) -> dict[str, int]:
    """Burst-safe page caps when a ticket cap is active (Free Sandbox finishes in <30s)."""
    if tier == "free":
        return {
            "ticket_events": 10,
            "ticket_metric_events": 5,
            "satisfaction_ratings": 5,
            "users": 5,
            "organizations": 5,
        }
    if tier == "starter":
        return {
            "ticket_events": 25,
            "ticket_metric_events": 15,
            "satisfaction_ratings": 15,
            "users": 25,
            "organizations": 10,
        }
    return {
        "ticket_events": 100,
        "ticket_metric_events": 50,
        "satisfaction_ratings": 50,
        "users": 100,
        "organizations": 25,
    }


class _BudgetTracker:
    def __init__(self, max_minutes: float | None) -> None:
        if max_minutes is not None and (not math.isfinite(max_minutes) or max_minutes <= 0):
            raise ValueError("max_runtime_minutes must be a finite number > 0.")
        self._start = time.monotonic()
        self._max_seconds = (max_minutes * 60.0) if max_minutes is not None else None

    def exceeded(self) -> bool:
        if self._max_seconds is None:
            return False
        return (time.monotonic() - self._start) >= self._max_seconds


def _flush_buffer(
    dest: SyncDestination,
    table_name: str,
    buf: list[dict[str, Any]],
    schema: Any,
    counts: dict[str, int],
) -> None:
    if not buf:
        return
    dest.write_chunk(table_name, buf, schema)
    counts[table_name] = counts.get(table_name, 0) + len(buf)
    buf.clear()


def _ensure_empty_table(dest: SyncDestination, table_name: str, schema: Any) -> None:
    ensure_fn = getattr(dest, "ensure_empty_table", None)
    if callable(ensure_fn):
        ensure_fn(table_name, schema)


def _stream_has_checkpoint(st: Any) -> bool:
    if not isinstance(st, dict):
        return False
    if st.get("after_cursor") or st.get("next_link"):
        return True
    wm = st.get("watermark_epoch")
    if isinstance(wm, int) and not isinstance(wm, bool) and wm > 0:
        return True
    lb = st.get("lookback_cursor_epoch")
    if isinstance(lb, int) and not isinstance(lb, bool):
        return True
    return False


def run_sync(
    client: ZendeskClient,
    dest: SyncDestination,
    entitlements: LicenseEntitlements,
    config: SyncConfig,
) -> SyncResult:
    """Execute sequential, bounded-memory incremental Zendesk sync."""
    if config.dest_name not in entitlements.allowed_destinations:
        raise LicenseError(
            f"Destination '{config.dest_name}' is not allowed on tier '{entitlements.tier}'."
        )
    if config.hash_user_pii and not config.pii_salt.strip():
        raise ValueError(
            "--hash-user-pii requires a non-empty ZENDESKPIPE_PII_SALT environment variable."
        )
    if config.since_days is not None and config.since_days < 1:
        raise ValueError("--since-days must be >= 1.")

    effective_exclude_comments = config.exclude_comments or config.exclude_free_text
    subdomain = normalize_subdomain(client.subdomain)
    source_key = f"https://{subdomain}.zendesk.com::{config.support_type_scope}"
    synced_at = datetime.now(timezone.utc)
    now_epoch = int(synced_at.timestamp())

    if entitlements.days_until_expiry is not None and entitlements.days_until_expiry <= 7:
        print(
            f"[ZendeskPipe] WARNING: License key expires in {entitlements.days_until_expiry} day(s) "
            f"({entitlements.expires_at}). Renew at https://www.theoaklabs.com/zendeskpipe",
            file=sys.stderr,
        )

    state: SyncState = dest.load_state()
    other_keys = sorted(set(state.sources.keys()) - {source_key})
    if other_keys:
        existing_subdomains = sorted(
            {
                normalize_subdomain(sk.split("::", 1)[0])
                for sk in other_keys
                if normalize_subdomain(sk.split("::", 1)[0])
            }
        )
        other_subdomains = [sd for sd in existing_subdomains if sd != subdomain]
        if other_subdomains:
            raise ValueError(
                f"Destination already contains state for Zendesk subdomain(s) [{', '.join(other_subdomains)}]. "
                f"Use a separate --output-dir, --s3-uri, --pg-schema, --bq-dataset, or --sf-schema "
                f"for '{subdomain}' to prevent ticket_id collisions and state clobbering."
            )
        raise ValueError(
            f"Destination already contains state for '{other_keys[0]}' with a different --support-type-scope. "
            f"Use a separate destination namespace (or --full-refresh only on the matching scope) to avoid "
            f"mixing ticket sets and breaking cf_* column pinning."
        )
    enforce_and_record_subdomain(state, entitlements, subdomain)
    if config.full_refresh:
        state.reset_source(source_key)

    source_entry = state.source_entry(source_key)
    persisted_start = source_entry.get("initial_start_epoch")
    persisted_tier = source_entry.get("checkpoint_tier") or source_entry.get("initial_start_tier")
    persisted_since_days = source_entry.get("initial_since_days")
    streams_map = source_entry.get("streams") if isinstance(source_entry.get("streams"), dict) else {}
    has_active_checkpoints = any(_stream_has_checkpoint(st) for st in streams_map.values())

    if not config.full_refresh and has_active_checkpoints:
        if persisted_tier == "free" and entitlements.tier != "free":
            print(
                f"[ZendeskPipe] Upgraded from Free Sandbox to '{entitlements.tier}': "
                "resetting partial sandbox checkpoints for clean full backfill.",
                file=sys.stderr,
            )
            state.reset_source(source_key)
            source_entry = state.source_entry(source_key)
            has_active_checkpoints = False
            persisted_start = None
            persisted_tier = None
            persisted_since_days = None
        elif config.since_days is not None:
            if isinstance(persisted_since_days, int) and not isinstance(persisted_since_days, bool):
                if config.since_days != persisted_since_days:
                    direction = "widen" if config.since_days > persisted_since_days else "narrow"
                    raise ValueError(
                        f"Cannot {direction} --since-days ({persisted_since_days} -> {config.since_days}) over an existing "
                        "partial checkpoint without --full-refresh (existing stream cursors would be inconsistent). "
                        "Pass --full-refresh to restart with the new window."
                    )
            elif isinstance(persisted_start, int) and not isinstance(persisted_start, bool):
                requested_start = max(0, now_epoch - config.since_days * 86400)
                if requested_start < persisted_start or abs(requested_start - persisted_start) > 43200:
                    direction = "widen" if requested_start < persisted_start else "narrow"
                    raise ValueError(
                        f"Cannot {direction} --since-days over an existing partial checkpoint without --full-refresh "
                        "(existing stream cursors would be inconsistent). Pass --full-refresh to restart with the new window."
                    )

    has_persisted_since_int = (
        isinstance(persisted_since_days, int) and not isinstance(persisted_since_days, bool)
    )
    can_reuse_persisted = (
        not config.full_refresh
        and has_active_checkpoints
        and isinstance(persisted_start, int)
        and not isinstance(persisted_start, bool)
        and (persisted_tier != "free" or entitlements.tier == "free")
        and (
            config.since_days is None
            or (has_persisted_since_int and config.since_days == persisted_since_days)
            or (
                not has_persisted_since_int
                and abs(max(0, now_epoch - config.since_days * 86400) - persisted_start) <= 43200
            )
        )
    )
    is_free_over_paid = (
        not config.full_refresh
        and has_active_checkpoints
        and entitlements.tier == "free"
        and bool(persisted_tier)
        and persisted_tier != "free"
    )
    if can_reuse_persisted:
        effective_since_days = persisted_since_days if has_persisted_since_int else config.since_days
        default_start_epoch = int(persisted_start)
    else:
        effective_since_days = config.since_days
        if (
            entitlements.tier == "free"
            and not is_free_over_paid
            and effective_since_days is None
            and not config.full_refresh
        ):
            effective_since_days = 30
            print(
                "[ZendeskPipe] Free Sandbox default: applying --since-days 30 for fast <60s evaluation.",
                file=sys.stderr,
            )
        # Clear any stale initial_start_epoch (e.g. Free Sandbox -> Paid upgrade or explicit --since-days).
        source_entry.pop("initial_start_epoch", None)
        source_entry.pop("initial_start_tier", None)
        source_entry.pop("initial_since_days", None)
        if not has_active_checkpoints:
            source_entry.pop("checkpoint_tier", None)
        default_start_epoch = (
            max(0, now_epoch - effective_since_days * 86400)
            if effective_since_days is not None
            else 0
        )

    persist_since = (
        persisted_since_days
        if (can_reuse_persisted and has_persisted_since_int)
        else effective_since_days
    )
    effective_state_tier = persisted_tier if is_free_over_paid else entitlements.tier

    def _mark_sync_in_progress() -> None:
        if not truncated:
            source_entry["checkpoint_tier"] = effective_state_tier
            if is_free_over_paid and not can_reuse_persisted:
                return
            source_entry["initial_start_epoch"] = default_start_epoch
            source_entry["initial_start_tier"] = effective_state_tier
            if persist_since is not None:
                source_entry["initial_since_days"] = persist_since
            else:
                source_entry.pop("initial_since_days", None)

    def _finish_partial() -> SyncResult:
        if not truncated:
            _mark_sync_in_progress()
            dest.save_state(state)
        return SyncResult(
            exit_code=3,
            tier=entitlements.tier,
            subdomain=subdomain,
            truncated=truncated,
            partial_runtime=True,
            rows_by_table=counts,
            skipped_streams=skipped,
            contacted_hosts=client.contacted_hosts,
            effective_since_days=effective_since_days,
        )

    budget = _BudgetTracker(config.max_runtime_minutes)
    counts: dict[str, int] = {}
    skipped: dict[str, str] = {}
    truncated = False
    child_capped = False
    partial_runtime = False

    # 1. Catalog metadata (must run before tickets so explicit Arrow schemas avoid pa.null()).
    raw_fields = client.fetch_ticket_fields()
    pinned_map = state.get_field_column_map(source_key)
    field_catalog = FieldCatalog.build(
        raw_fields,
        pinned_map,
        max_columns=config.max_custom_field_columns,
        include_raw=config.include_raw_custom_fields,
    )
    tf_schema = build_table_schema("ticket_fields")
    tf_rows = [transform_ticket_field(f, field_catalog, synced_at=synced_at) for f in raw_fields]
    _flush_buffer(dest, "ticket_fields", tf_rows, tf_schema, counts)
    dest.flush_stream("ticket_fields")
    _ensure_empty_table(dest, "ticket_fields", tf_schema)
    dest.save_state(state)

    grp_schema = build_table_schema("groups")
    try:
        raw_groups = client.fetch_groups()
        grp_rows = [
            transform_group(g, synced_at=synced_at, exclude_free_text=config.exclude_free_text)
            for g in raw_groups
        ]
        _flush_buffer(dest, "groups", grp_rows, grp_schema, counts)
        dest.flush_stream("groups")
        _ensure_empty_table(dest, "groups", grp_schema)
    except ZendeskForbiddenError as exc:
        skipped["groups"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "groups", grp_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404:
            skipped["groups"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "groups", grp_schema)
        else:
            raise

    if budget.exceeded():
        return _finish_partial()

    # 2. Tickets + sideloaded metric_sets (cursor incremental).
    t_state = state.get_stream(source_key, "tickets")
    t_cursor = None if config.full_refresh else t_state.get("after_cursor")
    t_start = default_start_epoch if not t_cursor else 0
    t_schema = build_table_schema("tickets", field_catalog)
    m_schema = build_table_schema("ticket_metrics")
    t_buf: list[dict[str, Any]] = []
    m_buf: list[dict[str, Any]] = []
    synced_ticket_ids: set[int] = set()
    tickets_seen_count = 0
    last_t_cursor: str | None = t_cursor
    t_completed = True
    max_tickets = entitlements.max_tickets
    track_ticket_ids = max_tickets is not None

    for page in client.iter_tickets_cursor(
        start_time=t_start,
        after_cursor=t_cursor,
        support_type_scope=config.support_type_scope,
    ):
        for raw_t in page.items:
            raw_tid = parse_int(raw_t.get("id"))
            if track_ticket_ids:
                is_new_ticket = raw_tid is None or raw_tid not in synced_ticket_ids
                if is_new_ticket and len(synced_ticket_ids) >= (max_tickets or 0):
                    truncated = True
                    t_completed = False
                    print(
                        f"[ZendeskPipe] Reached '{entitlements.tier}' tier cap ({max_tickets:,} tickets). "
                        "Child streams will filter strictly to synced ticket IDs and watermarks will stay frozen.",
                        file=sys.stderr,
                    )
                    break
            row = transform_ticket(
                raw_t,
                field_catalog,
                synced_at=synced_at,
                exclude_free_text=config.exclude_free_text,
                hash_user_pii=config.hash_user_pii,
            )
            tid = row.get("ticket_id")
            if tid is not None:
                if track_ticket_ids:
                    synced_ticket_ids.add(int(tid))
                tickets_seen_count += 1
            t_buf.append(row)
            if len(t_buf) >= CHUNK_SIZE:
                _flush_buffer(dest, "tickets", t_buf, t_schema, counts)

        for raw_ms in page.metric_sets:
            ms_tid = parse_int(raw_ms.get("ticket_id"))
            if truncated and ms_tid is not None and ms_tid not in synced_ticket_ids:
                continue
            m_buf.append(transform_metric_set(raw_ms, synced_at=synced_at))
            if len(m_buf) >= CHUNK_SIZE:
                _flush_buffer(dest, "ticket_metrics", m_buf, m_schema, counts)

        if truncated:
            break
        if page.after_cursor:
            last_t_cursor = page.after_cursor
        if budget.exceeded() and not page.is_final:
            partial_runtime = True
            t_completed = False
            break

    _flush_buffer(dest, "tickets", t_buf, t_schema, counts)
    dest.flush_stream("tickets")
    _ensure_empty_table(dest, "tickets", t_schema)
    _flush_buffer(dest, "ticket_metrics", m_buf, m_schema, counts)
    dest.flush_stream("ticket_metrics")
    _ensure_empty_table(dest, "ticket_metrics", m_schema)
    if not truncated:
        state.set_cursor_stream(
            source_key,
            "tickets",
            last_t_cursor,
            completed=t_completed,
            rows_last_run=len(synced_ticket_ids) if track_ticket_ids else tickets_seen_count,
        )
        _mark_sync_in_progress()
        dest.save_state(state)

    if partial_runtime or budget.exceeded():
        return _finish_partial()

    # Apply child-stream page caps ONLY on Free Sandbox or when truncated by a ticket cap.
    # Paid Starter/Team/Scale non-truncated runs must never silently cap pages.
    page_caps = (
        _capped_page_limits(entitlements.tier)
        if (entitlements.tier == "free" or truncated)
        else {}
    )

    # 3. Users (cursor incremental, graceful 403/404 skip).
    u_state = state.get_stream(source_key, "users")
    u_cursor = None if config.full_refresh else u_state.get("after_cursor")
    u_start = default_start_epoch if not u_cursor else 0
    u_schema = build_table_schema("users")
    u_buf: list[dict[str, Any]] = []
    u_seen = 0
    last_u_cursor: str | None = u_cursor
    u_completed = True
    u_cap = page_caps.get("users")
    u_pages = 0
    try:
        for page in client.iter_users_cursor(
            start_time=u_start,
            after_cursor=u_cursor,
            max_pages=u_cap,
        ):
            u_pages += 1
            for raw_u in page.items:
                u_buf.append(
                    transform_user(
                        raw_u,
                        synced_at=synced_at,
                        hash_user_pii=config.hash_user_pii,
                        pii_salt=config.pii_salt,
                        exclude_free_text=config.exclude_free_text,
                    )
                )
                u_seen += 1
                if len(u_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "users", u_buf, u_schema, counts)
            if page.after_cursor:
                last_u_cursor = page.after_cursor
            if u_cap is not None and u_pages >= u_cap and not page.end_of_stream:
                u_completed = False
                if not truncated:
                    child_capped = True
                    print(
                        f"[ZendeskPipe] Reached Free Sandbox page cap on 'users' ({u_cap} pages). "
                        "Upgrade to a paid tier for full backfill.",
                        file=sys.stderr,
                    )
            if budget.exceeded() and not page.is_final:
                partial_runtime = True
                u_completed = False
                break
        _flush_buffer(dest, "users", u_buf, u_schema, counts)
        dest.flush_stream("users")
        _ensure_empty_table(dest, "users", u_schema)
        if not truncated:
            state.set_cursor_stream(
                source_key,
                "users",
                last_u_cursor,
                completed=u_completed,
                rows_last_run=u_seen,
            )
            _mark_sync_in_progress()
            dest.save_state(state)
    except ZendeskForbiddenError as exc:
        if u_pages > 0:
            raise
        skipped["users"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "users", u_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404 and u_pages == 0:
            skipped["users"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "users", u_schema)
        else:
            raise

    if partial_runtime or budget.exceeded():
        return _finish_partial()

    # 4. Organizations (time incremental, 10 rpm, graceful 403/404 skip).
    o_state = state.get_stream(source_key, "organizations")
    o_wm = 0 if config.full_refresh else int(o_state.get("watermark_epoch") or 0)
    o_start = o_wm if o_wm > 0 else default_start_epoch
    o_schema = build_table_schema("organizations")
    o_buf: list[dict[str, Any]] = []
    o_seen = 0
    o_high: int | None = None
    o_completed = True
    o_cap = page_caps.get("organizations")
    o_pages = 0
    try:
        for page in client.iter_organizations(
            start_time=o_start,
            max_pages=o_cap,
        ):
            o_pages += 1
            for raw_o in page.items:
                o_buf.append(
                    transform_organization(
                        raw_o,
                        synced_at=synced_at,
                        exclude_free_text=config.exclude_free_text,
                    )
                )
                o_seen += 1
                if len(o_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "organizations", o_buf, o_schema, counts)
            if page.end_time is not None:
                o_high = max(o_high or 0, page.end_time)
            if o_cap is not None and o_pages >= o_cap and not page.end_of_stream:
                o_completed = False
                if not truncated:
                    child_capped = True
                    print(
                        f"[ZendeskPipe] Reached Free Sandbox page cap on 'organizations' ({o_cap} pages). "
                        "Upgrade to a paid tier for full backfill.",
                        file=sys.stderr,
                    )
            if budget.exceeded() and not page.is_final:
                partial_runtime = True
                o_completed = False
                break
        _flush_buffer(dest, "organizations", o_buf, o_schema, counts)
        dest.flush_stream("organizations")
        _ensure_empty_table(dest, "organizations", o_schema)
        if not truncated:
            state.advance_watermark_stream(
                source_key,
                "organizations",
                o_high,
                completed=o_completed,
                rows_last_run=o_seen,
            )
            _mark_sync_in_progress()
            dest.save_state(state)
    except ZendeskForbiddenError as exc:
        if o_pages > 0:
            raise
        skipped["organizations"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "organizations", o_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404 and o_pages == 0:
            skipped["organizations"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "organizations", o_schema)
        else:
            raise

    if partial_runtime or budget.exceeded():
        return _finish_partial()

    # 5. Ticket Metric Events (raw immutable SLA ledger, 10 rpm, graceful 403/404 skip).
    # Child streams ALWAYS start from saved watermark or effective lookback (never min(created_at)).
    tme_state = state.get_stream(source_key, "ticket_metric_events")
    tme_wm = 0 if config.full_refresh else int(tme_state.get("watermark_epoch") or 0)
    tme_start = tme_wm if tme_wm > 0 else default_start_epoch
    tme_schema = build_table_schema("ticket_metric_events")
    tme_buf: list[dict[str, Any]] = []
    tme_seen = 0
    tme_high: int | None = None
    tme_completed = True
    tme_cap = page_caps.get("ticket_metric_events")
    tme_pages = 0
    try:
        for page in client.iter_ticket_metric_events(
            start_time=tme_start,
            max_pages=tme_cap,
        ):
            tme_pages += 1
            for raw_ev in page.items:
                row = transform_ticket_metric_event(raw_ev, synced_at=synced_at)
                if truncated and row.get("ticket_id") not in synced_ticket_ids:
                    continue
                tme_buf.append(row)
                tme_seen += 1
                if len(tme_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "ticket_metric_events", tme_buf, tme_schema, counts)
            if page.end_time is not None:
                tme_high = max(tme_high or 0, page.end_time)
            if tme_cap is not None and tme_pages >= tme_cap and not page.end_of_stream:
                tme_completed = False
                if not truncated:
                    child_capped = True
                    print(
                        f"[ZendeskPipe] Reached Free Sandbox page cap on 'ticket_metric_events' ({tme_cap} pages). "
                        "Upgrade to a paid tier for full backfill.",
                        file=sys.stderr,
                    )
            if budget.exceeded() and not page.is_final:
                partial_runtime = True
                tme_completed = False
                break
        _flush_buffer(dest, "ticket_metric_events", tme_buf, tme_schema, counts)
        dest.flush_stream("ticket_metric_events")
        _ensure_empty_table(dest, "ticket_metric_events", tme_schema)
        if not truncated:
            state.advance_watermark_stream(
                source_key,
                "ticket_metric_events",
                tme_high,
                completed=tme_completed,
                rows_last_run=tme_seen,
            )
            _mark_sync_in_progress()
            dest.save_state(state)
    except ZendeskForbiddenError as exc:
        if tme_pages > 0:
            raise
        skipped["ticket_metric_events"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "ticket_metric_events", tme_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404 and tme_pages == 0:
            skipped["ticket_metric_events"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "ticket_metric_events", tme_schema)
        else:
            raise

    if partial_runtime or budget.exceeded():
        return _finish_partial()

    # 6. Ticket Events -> ticket_field_history + ticket_comments (20 rpm, graceful 403/404 skip).
    te_state = state.get_stream(source_key, "ticket_events")
    te_wm = 0 if config.full_refresh else int(te_state.get("watermark_epoch") or 0)
    te_start = te_wm if te_wm > 0 else default_start_epoch
    hist_schema = build_table_schema("ticket_field_history")
    cmt_schema = build_table_schema("ticket_comments")
    hist_buf: list[dict[str, Any]] = []
    cmt_buf: list[dict[str, Any]] = []
    te_seen = 0
    te_high: int | None = None
    te_completed = True
    te_cap = page_caps.get("ticket_events")
    te_pages = 0
    try:
        for page in client.iter_ticket_events(
            start_time=te_start,
            include_comments=not effective_exclude_comments,
            support_type_scope=config.support_type_scope,
            max_pages=te_cap,
        ):
            te_pages += 1
            for raw_te in page.items:
                raw_tid = parse_int(raw_te.get("ticket_id"))
                if truncated and raw_tid is not None and raw_tid not in synced_ticket_ids:
                    continue
                h_rows, c_rows = transform_ticket_event(
                    raw_te,
                    field_catalog,
                    synced_at=synced_at,
                    include_comments=not effective_exclude_comments,
                    exclude_free_text=config.exclude_free_text,
                    hash_user_pii=config.hash_user_pii,
                )
                hist_buf.extend(h_rows)
                cmt_buf.extend(c_rows)
                te_seen += len(h_rows) + len(c_rows)
                if len(hist_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "ticket_field_history", hist_buf, hist_schema, counts)
                if len(cmt_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "ticket_comments", cmt_buf, cmt_schema, counts)
            if page.end_time is not None:
                te_high = max(te_high or 0, page.end_time)
            if te_cap is not None and te_pages >= te_cap and not page.end_of_stream:
                te_completed = False
                if not truncated:
                    child_capped = True
                    print(
                        f"[ZendeskPipe] Reached Free Sandbox page cap on 'ticket_events' ({te_cap} pages). "
                        "Upgrade to a paid tier for full backfill.",
                        file=sys.stderr,
                    )
            if budget.exceeded() and not page.is_final:
                partial_runtime = True
                te_completed = False
                break
        _flush_buffer(dest, "ticket_field_history", hist_buf, hist_schema, counts)
        dest.flush_stream("ticket_field_history")
        _ensure_empty_table(dest, "ticket_field_history", hist_schema)
        _flush_buffer(dest, "ticket_comments", cmt_buf, cmt_schema, counts)
        dest.flush_stream("ticket_comments")
        if not effective_exclude_comments:
            _ensure_empty_table(dest, "ticket_comments", cmt_schema)
        if not truncated:
            state.advance_watermark_stream(
                source_key,
                "ticket_events",
                te_high,
                completed=te_completed,
                rows_last_run=te_seen,
            )
            _mark_sync_in_progress()
            dest.save_state(state)
    except ZendeskForbiddenError as exc:
        if te_pages > 0:
            raise
        skipped["ticket_events"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "ticket_field_history", hist_schema)
        if not effective_exclude_comments:
            _ensure_empty_table(dest, "ticket_comments", cmt_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404 and te_pages == 0:
            skipped["ticket_events"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "ticket_field_history", hist_schema)
            if not effective_exclude_comments:
                _ensure_empty_table(dest, "ticket_comments", cmt_schema)
        else:
            raise

    if partial_runtime or budget.exceeded():
        return _finish_partial()

    # 7. Satisfaction Ratings (7-day lookback, sort=created_at, graceful 403/404 skip).
    sr_state = state.get_stream(source_key, "satisfaction_ratings")
    sr_wm = 0 if config.full_refresh else int(sr_state.get("watermark_epoch") or 0)
    sr_lookback_cursor = None if config.full_refresh else sr_state.get("lookback_cursor_epoch")
    sr_next_link = None if config.full_refresh else sr_state.get("next_link")
    sr_completed_prev = bool(sr_state.get("completed", True))
    sr_resume_link = (
        sr_next_link
        if (not sr_completed_prev and isinstance(sr_next_link, str) and sr_next_link)
        else None
    )
    has_sr_lb_int = isinstance(sr_lookback_cursor, int) and not isinstance(sr_lookback_cursor, bool)
    if not sr_completed_prev and (sr_resume_link or has_sr_lb_int):
        sr_start = int(sr_lookback_cursor) if has_sr_lb_int else (sr_wm if sr_wm > 0 else default_start_epoch)
        sr_apply_lookback = False
    else:
        sr_start = sr_wm if sr_wm > 0 else default_start_epoch
        sr_apply_lookback = sr_wm > 0 and sr_completed_prev
    sr_schema = build_table_schema("satisfaction_ratings")
    sr_buf: list[dict[str, Any]] = []
    sr_seen = 0
    sr_high: int | None = None
    sr_next_link_out: str | None = None
    sr_completed = True
    sr_cap = page_caps.get("satisfaction_ratings")
    sr_pages = 0
    try:
        sr_kwargs: dict[str, Any] = {
            "start_time": sr_start,
            "apply_lookback": sr_apply_lookback,
            "max_pages": sr_cap,
        }
        if sr_resume_link:
            sr_kwargs["next_link"] = sr_resume_link
        for page in client.iter_satisfaction_ratings(**sr_kwargs):
            sr_pages += 1
            for raw_sr in page.items:
                row = transform_satisfaction_rating(
                    raw_sr,
                    synced_at=synced_at,
                    exclude_free_text=config.exclude_free_text,
                )
                if truncated and row.get("ticket_id") not in synced_ticket_ids:
                    continue
                sr_buf.append(row)
                sr_seen += 1
                if len(sr_buf) >= CHUNK_SIZE:
                    _flush_buffer(dest, "satisfaction_ratings", sr_buf, sr_schema, counts)
            if page.end_time is not None:
                sr_high = max(sr_high or 0, page.end_time)
            sr_next_link_out = page.after_cursor or None
            if sr_cap is not None and sr_pages >= sr_cap and not page.end_of_stream:
                sr_completed = False
                if not truncated:
                    child_capped = True
                    print(
                        f"[ZendeskPipe] Reached Free Sandbox page cap on 'satisfaction_ratings' ({sr_cap} pages). "
                        "Upgrade to a paid tier for full backfill.",
                        file=sys.stderr,
                    )
            if budget.exceeded() and not page.is_final:
                partial_runtime = True
                sr_completed = False
                break
        _flush_buffer(dest, "satisfaction_ratings", sr_buf, sr_schema, counts)
        dest.flush_stream("satisfaction_ratings")
        _ensure_empty_table(dest, "satisfaction_ratings", sr_schema)
        if not truncated:
            state.advance_watermark_stream(
                source_key,
                "satisfaction_ratings",
                sr_high,
                completed=sr_completed,
                rows_last_run=sr_seen,
                overlap_seconds=0,
            )
            sr_entry = state.get_stream(source_key, "satisfaction_ratings")
            if sr_completed:
                sr_entry.pop("lookback_cursor_epoch", None)
                sr_entry.pop("next_link", None)
            else:
                if sr_next_link_out:
                    sr_entry["next_link"] = sr_next_link_out
                else:
                    sr_entry.pop("next_link", None)
                if sr_high is not None:
                    sr_entry["lookback_cursor_epoch"] = int(sr_high)
                else:
                    eff_sr_start = (
                        max(0, int(sr_start) - 7 * 86400)
                        if (sr_apply_lookback and sr_start > 0)
                        else max(0, int(sr_start))
                    )
                    sr_entry["lookback_cursor_epoch"] = eff_sr_start
            _mark_sync_in_progress()
            dest.save_state(state)
    except ZendeskForbiddenError as exc:
        if sr_pages > 0:
            raise
        skipped["satisfaction_ratings"] = f"HTTP 403 (plan/scope gated): {str(exc)[:120]}"
        _ensure_empty_table(dest, "satisfaction_ratings", sr_schema)
    except ZendeskAPIError as exc:
        if exc.status_code == 404 and sr_pages == 0:
            skipped["satisfaction_ratings"] = "HTTP 404 (unavailable on plan)"
            _ensure_empty_table(dest, "satisfaction_ratings", sr_schema)
        else:
            raise

    if partial_runtime:
        return _finish_partial()

    if child_capped:
        truncated = True

    # Clear initial_start_epoch only on non-truncated completion (preserving frozen partial
    # metadata and paid checkpoint_tier when a run exits 2 on ticket cap or child page cap).
    final_streams = source_entry.get("streams") if isinstance(source_entry.get("streams"), dict) else {}
    has_final_checkpoints = any(_stream_has_checkpoint(st) for st in final_streams.values())
    if not truncated:
        source_entry.pop("initial_start_epoch", None)
        source_entry.pop("initial_start_tier", None)
        source_entry.pop("initial_since_days", None)
        if has_final_checkpoints:
            source_entry["checkpoint_tier"] = effective_state_tier
        else:
            source_entry.pop("checkpoint_tier", None)
    elif not has_final_checkpoints:
        source_entry.pop("initial_start_epoch", None)
        source_entry.pop("initial_start_tier", None)
        source_entry.pop("initial_since_days", None)
        source_entry.pop("checkpoint_tier", None)

    # Persist final state (including field_column_map & licensed_subdomains).
    dest.save_state(state)
    return SyncResult(
        exit_code=3 if partial_runtime else (2 if truncated else 0),
        tier=entitlements.tier,
        subdomain=subdomain,
        truncated=truncated,
        partial_runtime=partial_runtime,
        rows_by_table=counts,
        skipped_streams=skipped,
        contacted_hosts=client.contacted_hosts,
        effective_since_days=effective_since_days,
    )
