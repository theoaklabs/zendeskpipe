"""Deterministic transforms, rename-pinned cf_* schema builder, and structural privacy flags."""

from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import pyarrow as pa

SAFE_CF_COL_RE = re.compile(r"\Acf_[a-z0-9_]{1,60}\Z")
RESERVED_EVENT_KEYS = frozenset(
    {"id", "via", "via_reference_id", "event_type", "added_tags", "removed_tags"}
)
FREE_TEXT_CUSTOM_TYPES = frozenset({"text", "textarea", "regexp", "partialcreditcard", "creditcard"})
FREE_TEXT_HISTORY_FIELDS = frozenset(
    {
        "subject",
        "raw_subject",
        "description",
        "comment",
        "satisfaction_comment",
        "satisfaction_reason",
        "recipient",
        "current_collaborators",
        "cc",
        "email_ccs",
        "followers",
    }
)
PII_HISTORY_FIELDS = frozenset(
    {"recipient", "current_collaborators", "cc", "email_ccs", "followers"}
)
STRUCTURED_HISTORY_FIELDS = frozenset(
    {
        "status",
        "priority",
        "type",
        "group_id",
        "assignee_id",
        "organization_id",
        "requester_id",
        "submitter_id",
        "brand_id",
        "ticket_form_id",
        "tags",
        "satisfaction_score",
        "satisfaction_probability",
        "satisfaction_reason_code",
        "problem_id",
        "due_at",
        "custom_status_id",
        "sharing_agreement_id",
        "schedule_id",
        "sla_policy_id",
        "has_incidents",
        "allow_channelback",
        "allow_attachments",
        "followup_ids",
        "linked_id",
        "ticket_type_id",
        "forum_topic_id",
        "external_id",
        "channel",
        "locale_id",
        "via_id",
        "is_public",
        "custom_ticket_fields",
    }
)
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
_MAX_JSON_DEPTH = 64


def _sanitize_json_value(val: Any, _depth: int = 0) -> Any:
    """Recursively strip NUL bytes, convert non-finite floats to None, normalize keys/tuples/dates."""
    if _depth > _MAX_JSON_DEPTH:
        return strip_nul(str(val))
    if isinstance(val, str):
        return val.replace("\x00", "") if "\x00" in val else val
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, float):
        return val if math.isfinite(val) else None
    if isinstance(val, dict):
        return {
            strip_nul(str(k)): _sanitize_json_value(v, _depth + 1)
            for k, v in val.items()
        }
    if isinstance(val, (list, tuple)):
        return [_sanitize_json_value(item, _depth + 1) for item in val]
    return val


def safe_json_dumps(val: Any, *, sort_keys: bool = False) -> str:
    """Serialize RFC-8259 compliant JSON (no NUL bytes, no NaN/Infinity)."""
    return json.dumps(_sanitize_json_value(val), sort_keys=sort_keys, allow_nan=False, default=str)


def strip_nul(val: Any) -> Any:
    """Remove NUL bytes from strings so PostgreSQL COPY never fails."""
    if isinstance(val, str):
        return val.replace("\x00", "") if "\x00" in val else val
    return val


def strip_nul_recursive(val: Any) -> Any:
    """Recursively remove NUL bytes from nested dicts, lists, and strings."""
    if isinstance(val, str):
        return val.replace("\x00", "") if "\x00" in val else val
    if isinstance(val, dict):
        return {strip_nul_recursive(k): strip_nul_recursive(v) for k, v in val.items()}
    if isinstance(val, list):
        return [strip_nul_recursive(item) for item in val]
    return val


def parse_timestamp(raw: Any) -> datetime | None:
    if raw is None or raw == "" or isinstance(raw, bool):
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
    if isinstance(raw, (int, float)):
        if isinstance(raw, float) and not math.isfinite(raw):
            return None
        try:
            return datetime.fromtimestamp(raw, tz=timezone.utc)
        except (ValueError, OSError, OverflowError):
            return None
    if isinstance(raw, str):
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def parse_date(raw: Any) -> date | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, str):
        try:
            return date.fromisoformat(raw[:10])
        except ValueError:
            return None
    return None


def parse_int(raw: Any) -> int | None:
    if raw is None or raw == "" or isinstance(raw, bool):
        return None
    try:
        if isinstance(raw, int):
            return raw
        if isinstance(raw, float):
            return int(raw) if raw.is_integer() else None
        s = str(raw).strip()
        return int(s) if re.fullmatch(r"-?\d+", s) else None
    except (ValueError, TypeError):
        return None


def parse_float(raw: Any) -> float | None:
    if raw is None or raw == "" or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
        return val if math.isfinite(val) else None
    except (ValueError, TypeError):
        return None


def parse_bool(raw: Any) -> bool | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    s = str(raw).strip().lower()
    if s in {"true", "1", "yes"}:
        return True
    if s in {"false", "0", "no"}:
        return False
    return None


def hash_pii_value(value: Any, salt: str) -> str | None:
    """Deterministic salted SHA-256 hex digest for structured user columns."""
    if value is None:
        return None
    text = str(value).strip().lower()
    if not text:
        return None
    return hashlib.sha256(f"{salt}:{text}".encode("utf-8")).hexdigest()


def extract_via_channel(via: Any) -> str | None:
    """Safely extract via channel whether Zendesk emits a str or dict."""
    if isinstance(via, str):
        return strip_nul(via)
    if isinstance(via, dict):
        ch = via.get("channel")
        return strip_nul(str(ch)) if ch is not None else None
    return None


def _slugify(title: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", (title or "field").lower()).strip("_")
    return slug or "field"


def make_cf_column_name(title: str, field_id: int) -> str:
    """Build deterministic Postgres-safe column name where len(col + '_raw') <= 63."""
    fid = str(field_id)
    suffix = f"_{fid}"
    max_base = 63 - 4  # reserve '_raw' for optional companion column
    max_slug = max(1, max_base - len("cf_") - len(suffix))
    slug = _slugify(title)[:max_slug].rstrip("_") or "f"
    col = f"cf_{slug}{suffix}"
    if not SAFE_CF_COL_RE.match(col):
        col = f"cf_f_{fid}"[:63].rstrip("_")
    return col


def _arrow_type_for_zd_field(field_type: str) -> pa.DataType:
    ft = (field_type or "").lower()
    if ft == "integer":
        return pa.int64()
    if ft == "decimal":
        return pa.float64()
    if ft == "checkbox":
        return pa.bool_()
    if ft == "date":
        return pa.date32()
    return pa.string()


@dataclass
class CustomFieldMeta:
    field_id: int
    title: str
    field_type: str
    column_name: str
    is_custom: bool
    is_active: bool
    position: int
    option_map: dict[str, str] = field(default_factory=dict)


@dataclass
class FieldCatalog:
    by_id: dict[int, CustomFieldMeta]
    column_specs: list[tuple[str, pa.DataType]]  # ordered (col_name, arrow_type)
    raw_column_names: list[str]
    free_text_field_ids: frozenset[str]
    raw_enabled: bool = False

    @classmethod
    def build(
        cls,
        raw_fields: list[dict[str, Any]],
        pinned_map: dict[str, str],
        *,
        max_columns: int = 150,
        include_raw: bool = False,
    ) -> "FieldCatalog":
        by_id: dict[int, CustomFieldMeta] = {}
        custom_candidates: list[CustomFieldMeta] = []

        for f in raw_fields:
            fid_raw = f.get("id")
            if fid_raw is None:
                continue
            fid = parse_int(fid_raw)
            if fid is None:
                continue
            fid_key = str(fid)
            title = strip_nul(str(f.get("title") or fid_key))
            ftype = str(f.get("type") or "text").lower()
            is_custom = bool(f.get("removable", True)) and ftype not in {
                "subject",
                "description",
                "status",
                "tickettype",
                "priority",
                "group",
                "assignee",
                "custom_status",
                "organization",
            }
            raw_pinned = pinned_map.get(fid_key)
            col_name = (
                raw_pinned
                if (isinstance(raw_pinned, str) and SAFE_CF_COL_RE.match(raw_pinned))
                else make_cf_column_name(title, fid)
            )
            pinned_map[fid_key] = col_name

            opt_map: dict[str, str] = {}
            for opt in f.get("custom_field_options") or []:
                if isinstance(opt, dict) and opt.get("value") is not None:
                    opt_map[str(opt["value"])] = strip_nul(str(opt.get("name") or opt["value"]))

            meta = CustomFieldMeta(
                field_id=fid,
                title=title,
                field_type=ftype,
                column_name=col_name,
                is_custom=is_custom,
                is_active=bool(f.get("active", True)),
                position=int(f.get("position") or 0),
                option_map=opt_map,
            )
            by_id[fid] = meta
            if is_custom:
                custom_candidates.append(meta)

        custom_candidates.sort(key=lambda m: (0 if m.is_active else 1, m.position, m.field_id))
        cap = max(0, max_columns)
        if len(custom_candidates) > cap:
            overflow = len(custom_candidates) - cap
            print(
                f"[ZendeskPipe] WARNING: {len(custom_candidates)} custom ticket fields found; "
                f"flattening top {cap} into cf_* columns. Remaining {overflow} field(s) remain in custom_fields_json.",
                file=sys.stderr,
            )
        selected = custom_candidates[:cap]

        col_specs: list[tuple[str, pa.DataType]] = []
        raw_cols: list[str] = []
        for meta in selected:
            col_specs.append((meta.column_name, _arrow_type_for_zd_field(meta.field_type)))
            if include_raw and meta.field_type in {"tagger", "multiselect"}:
                raw_col = f"{meta.column_name}_raw"
                if SAFE_CF_COL_RE.match(raw_col):
                    col_specs.append((raw_col, pa.string()))
                    raw_cols.append(raw_col)

        free_text_ids = frozenset(
            str(m.field_id) for m in by_id.values() if m.field_type in FREE_TEXT_CUSTOM_TYPES
        )
        return cls(
            by_id=by_id,
            column_specs=col_specs,
            raw_column_names=raw_cols,
            free_text_field_ids=free_text_ids,
            raw_enabled=include_raw,
        )


def _ts_type() -> pa.DataType:
    return pa.timestamp("us", tz="UTC")


BASE_TABLE_SCHEMAS: dict[str, list[tuple[str, pa.DataType]]] = {
    "tickets": [
        ("ticket_id", pa.int64()),
        ("external_id", pa.string()),
        ("subject", pa.string()),
        ("description", pa.string()),
        ("status", pa.string()),
        ("custom_status_id", pa.int64()),
        ("is_deleted", pa.bool_()),
        ("is_scrubbed", pa.bool_()),
        ("deleted_detected_at", _ts_type()),
        ("type", pa.string()),
        ("priority", pa.string()),
        ("via_channel", pa.string()),
        ("via_source_from", pa.string()),
        ("requester_id", pa.int64()),
        ("submitter_id", pa.int64()),
        ("assignee_id", pa.int64()),
        ("organization_id", pa.int64()),
        ("group_id", pa.int64()),
        ("brand_id", pa.int64()),
        ("ticket_form_id", pa.int64()),
        ("problem_id", pa.int64()),
        ("is_public", pa.bool_()),
        ("has_incidents", pa.bool_()),
        ("allow_channelback", pa.bool_()),
        ("tags_json", pa.string()),
        ("satisfaction_score", pa.string()),
        ("satisfaction_comment", pa.string()),
        ("custom_fields_json", pa.string()),
        ("due_at", _ts_type()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "ticket_metrics": [
        ("ticket_id", pa.int64()),
        ("metric_set_id", pa.int64()),
        ("group_stations", pa.int64()),
        ("assignee_stations", pa.int64()),
        ("reopens", pa.int64()),
        ("replies", pa.int64()),
        ("reply_time_calendar_minutes", pa.int64()),
        ("reply_time_business_minutes", pa.int64()),
        ("first_resolution_calendar_minutes", pa.int64()),
        ("first_resolution_business_minutes", pa.int64()),
        ("full_resolution_calendar_minutes", pa.int64()),
        ("full_resolution_business_minutes", pa.int64()),
        ("agent_wait_calendar_minutes", pa.int64()),
        ("agent_wait_business_minutes", pa.int64()),
        ("requester_wait_calendar_minutes", pa.int64()),
        ("requester_wait_business_minutes", pa.int64()),
        ("on_hold_calendar_minutes", pa.int64()),
        ("on_hold_business_minutes", pa.int64()),
        ("assignee_updated_at", _ts_type()),
        ("requester_updated_at", _ts_type()),
        ("status_updated_at", _ts_type()),
        ("initially_assigned_at", _ts_type()),
        ("assigned_at", _ts_type()),
        ("solved_at", _ts_type()),
        ("latest_comment_added_at", _ts_type()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "ticket_metric_events": [
        ("event_id", pa.int64()),
        ("ticket_id", pa.int64()),
        ("metric", pa.string()),
        ("instance_id", pa.int64()),
        ("event_type", pa.string()),
        ("event_time", _ts_type()),
        ("sla_policy_id", pa.int64()),
        ("sla_policy_title", pa.string()),
        ("sla_target_minutes", pa.int64()),
        ("sla_target_seconds", pa.int64()),
        ("sla_business_hours", pa.bool_()),
        ("status_calendar_minutes", pa.int64()),
        ("status_business_minutes", pa.int64()),
        ("deleted", pa.bool_()),
        ("synced_at", _ts_type()),
    ],
    "ticket_field_history": [
        ("event_id", pa.string()),
        ("ticket_event_id", pa.int64()),
        ("child_event_id", pa.int64()),
        ("ticket_id", pa.int64()),
        ("event_type", pa.string()),
        ("field_name", pa.string()),
        ("field_title", pa.string()),
        ("new_value", pa.string()),
        ("updater_id", pa.int64()),
        ("via_channel", pa.string()),
        ("created_at", _ts_type()),
        ("generated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "ticket_comments": [
        ("comment_id", pa.int64()),
        ("ticket_event_id", pa.int64()),
        ("ticket_id", pa.int64()),
        ("author_id", pa.int64()),
        ("is_public", pa.bool_()),
        ("body", pa.string()),
        ("plain_body", pa.string()),
        ("via_channel", pa.string()),
        ("attachment_count", pa.int64()),
        ("created_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "users": [
        ("user_id", pa.int64()),
        ("external_id", pa.string()),
        ("name", pa.string()),
        ("email", pa.string()),
        ("phone", pa.string()),
        ("name_sha256", pa.string()),
        ("email_sha256", pa.string()),
        ("phone_sha256", pa.string()),
        ("notes", pa.string()),
        ("details", pa.string()),
        ("role", pa.string()),
        ("custom_role_id", pa.int64()),
        ("organization_id", pa.int64()),
        ("default_group_id", pa.int64()),
        ("time_zone", pa.string()),
        ("locale", pa.string()),
        ("is_active", pa.bool_()),
        ("is_suspended", pa.bool_()),
        ("is_verified", pa.bool_()),
        ("tags_json", pa.string()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("last_login_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "organizations": [
        ("organization_id", pa.int64()),
        ("external_id", pa.string()),
        ("name", pa.string()),
        ("notes", pa.string()),
        ("details", pa.string()),
        ("domain_names_json", pa.string()),
        ("group_id", pa.int64()),
        ("shared_tickets", pa.bool_()),
        ("shared_comments", pa.bool_()),
        ("tags_json", pa.string()),
        ("organization_fields_json", pa.string()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "groups": [
        ("group_id", pa.int64()),
        ("name", pa.string()),
        ("description", pa.string()),
        ("is_public", pa.bool_()),
        ("is_default", pa.bool_()),
        ("is_deleted", pa.bool_()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "satisfaction_ratings": [
        ("rating_id", pa.int64()),
        ("ticket_id", pa.int64()),
        ("assignee_id", pa.int64()),
        ("group_id", pa.int64()),
        ("requester_id", pa.int64()),
        ("score", pa.string()),
        ("comment", pa.string()),
        ("reason", pa.string()),
        ("reason_id", pa.int64()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
    "ticket_fields": [
        ("field_id", pa.int64()),
        ("title", pa.string()),
        ("field_type", pa.string()),
        ("warehouse_column_name", pa.string()),
        ("is_active", pa.bool_()),
        ("is_required", pa.bool_()),
        ("is_custom", pa.bool_()),
        ("options_json", pa.string()),
        ("created_at", _ts_type()),
        ("updated_at", _ts_type()),
        ("synced_at", _ts_type()),
    ],
}

TABLE_PRIMARY_KEYS: dict[str, str] = {
    "tickets": "ticket_id",
    "ticket_metrics": "ticket_id",
    "ticket_metric_events": "event_id",
    "ticket_field_history": "event_id",
    "ticket_comments": "comment_id",
    "users": "user_id",
    "organizations": "organization_id",
    "groups": "group_id",
    "satisfaction_ratings": "rating_id",
    "ticket_fields": "field_id",
}

PARTITIONED_TABLES: frozenset[str] = frozenset(
    {"tickets", "ticket_comments", "ticket_field_history", "ticket_metric_events"}
)


def build_table_schema(table_name: str, field_catalog: FieldCatalog | None = None) -> pa.Schema:
    """Build explicit typed PyArrow Schema (never emits pa.null())."""
    fields = [pa.field(name, dtype) for name, dtype in BASE_TABLE_SCHEMAS[table_name]]
    if table_name == "tickets" and field_catalog is not None:
        existing = {f.name for f in fields}
        for col_name, dtype in field_catalog.column_specs:
            if col_name not in existing:
                fields.append(pa.field(col_name, dtype))
                existing.add(col_name)
    return pa.schema(fields)


def _coerce_cf_value(raw: Any, arrow_type: pa.DataType) -> Any:
    if raw is None:
        return None
    if pa.types.is_int64(arrow_type):
        iv = parse_int(raw)
        if iv is not None and not (INT64_MIN <= iv <= INT64_MAX):
            print(
                f"[ZendeskPipe] WARNING: integer custom field value {iv} exceeds int64 range; "
                "storing NULL in typed column (preserved in custom_fields_json).",
                file=sys.stderr,
            )
            return None
        return iv
    if pa.types.is_float64(arrow_type):
        return parse_float(raw)
    if pa.types.is_boolean(arrow_type):
        return parse_bool(raw)
    if pa.types.is_date32(arrow_type):
        return parse_date(raw)
    if isinstance(raw, (list, dict)):
        return safe_json_dumps(raw, sort_keys=True)
    return strip_nul(str(raw))


def transform_ticket(
    raw: dict[str, Any],
    field_catalog: FieldCatalog,
    *,
    synced_at: datetime,
    exclude_free_text: bool = False,
    hash_user_pii: bool = False,
) -> dict[str, Any]:
    status = strip_nul(raw.get("status"))
    subject_raw = strip_nul(raw.get("subject"))
    is_deleted = status == "deleted"
    is_scrubbed = bool(is_deleted and subject_raw == "SCRUBBED")
    via = raw.get("via") if isinstance(raw.get("via"), dict) else {}
    via_source = via.get("source") if isinstance(via.get("source"), dict) else {}
    via_from = via_source.get("from")
    if isinstance(via_from, dict):
        via_from_str = safe_json_dumps(via_from, sort_keys=True)
    else:
        via_from_str = strip_nul(str(via_from)) if via_from is not None else None

    sat = raw.get("satisfaction_rating") if isinstance(raw.get("satisfaction_rating"), dict) else {}
    tags = sorted(strip_nul(str(t)) for t in (raw.get("tags") or []))

    cf_selected_names = {name for name, _ in field_catalog.column_specs}
    cf_values: dict[str, Any] = {name: None for name, _ in field_catalog.column_specs}
    cf_types = dict(field_catalog.column_specs)
    cf_json_map: dict[str, Any] = {}

    for entry in raw.get("custom_fields") or []:
        if not isinstance(entry, dict) or entry.get("id") is None:
            continue
        fid = parse_int(entry.get("id"))
        if fid is None:
            continue
        fid_key = str(fid)
        val = entry.get("value")
        meta = field_catalog.by_id.get(fid)
        if exclude_free_text and fid_key in field_catalog.free_text_field_ids:
            continue

        if meta is None:
            if exclude_free_text:
                continue
            if val is not None:
                clean_val = strip_nul_recursive(val)
                cf_json_map[fid_key] = {"title": fid_key, "type": "unknown", "raw": clean_val, "label": clean_val}
            continue

        label: Any = val
        if meta.field_type == "tagger" and val is not None:
            label = meta.option_map.get(str(val), strip_nul(str(val)))
        elif meta.field_type == "multiselect" and isinstance(val, list):
            label = [meta.option_map.get(str(x), strip_nul(str(x))) for x in val]
        elif isinstance(val, str):
            label = strip_nul(val)

        if val is not None:
            cf_json_map[fid_key] = {
                "title": meta.title,
                "type": meta.field_type,
                "raw": strip_nul_recursive(val),
                "label": strip_nul_recursive(label),
            }

        if meta.column_name in cf_selected_names:
            target_type = cf_types[meta.column_name]
            cf_values[meta.column_name] = _coerce_cf_value(label, target_type)
        raw_col = f"{meta.column_name}_raw"
        if field_catalog.raw_enabled and raw_col in cf_selected_names:
            cf_values[raw_col] = _coerce_cf_value(val, pa.string())

    row: dict[str, Any] = {
        "ticket_id": parse_int(raw.get("id")),
        "external_id": strip_nul(raw.get("external_id")),
        "subject": None if exclude_free_text else subject_raw,
        "description": None if exclude_free_text else strip_nul(raw.get("description")),
        "status": status,
        "custom_status_id": parse_int(raw.get("custom_status_id")),
        "is_deleted": is_deleted,
        "is_scrubbed": is_scrubbed,
        "deleted_detected_at": synced_at if is_deleted else None,
        "type": strip_nul(raw.get("type")),
        "priority": strip_nul(raw.get("priority")),
        "via_channel": extract_via_channel(raw.get("via")),
        "via_source_from": None if (exclude_free_text or hash_user_pii) else via_from_str,
        "requester_id": parse_int(raw.get("requester_id")),
        "submitter_id": parse_int(raw.get("submitter_id")),
        "assignee_id": parse_int(raw.get("assignee_id")),
        "organization_id": parse_int(raw.get("organization_id")),
        "group_id": parse_int(raw.get("group_id")),
        "brand_id": parse_int(raw.get("brand_id")),
        "ticket_form_id": parse_int(raw.get("ticket_form_id")),
        "problem_id": parse_int(raw.get("problem_id")),
        "is_public": parse_bool(raw.get("is_public")),
        "has_incidents": parse_bool(raw.get("has_incidents")),
        "allow_channelback": parse_bool(raw.get("allow_channelback")),
        "tags_json": safe_json_dumps(tags),
        "satisfaction_score": strip_nul(sat.get("score")),
        "satisfaction_comment": None if exclude_free_text else strip_nul(sat.get("comment")),
        "custom_fields_json": safe_json_dumps(cf_json_map, sort_keys=True),
        "due_at": parse_timestamp(raw.get("due_at")),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }
    row.update(cf_values)
    return row


def transform_metric_set(raw: dict[str, Any], *, synced_at: datetime) -> dict[str, Any]:
    def _pair(key: str) -> tuple[int | None, int | None]:
        d = raw.get(key)
        if not isinstance(d, dict):
            return None, None
        return parse_int(d.get("calendar")), parse_int(d.get("business"))

    r_cal, r_bus = _pair("reply_time_in_minutes")
    fr_cal, fr_bus = _pair("first_resolution_time_in_minutes")
    full_cal, full_bus = _pair("full_resolution_time_in_minutes")
    aw_cal, aw_bus = _pair("agent_wait_time_in_minutes")
    rw_cal, rw_bus = _pair("requester_wait_time_in_minutes")
    oh_cal, oh_bus = _pair("on_hold_time_in_minutes")

    return {
        "ticket_id": parse_int(raw.get("ticket_id")),
        "metric_set_id": parse_int(raw.get("id")),
        "group_stations": parse_int(raw.get("group_stations")),
        "assignee_stations": parse_int(raw.get("assignee_stations")),
        "reopens": parse_int(raw.get("reopens")),
        "replies": parse_int(raw.get("replies")),
        "reply_time_calendar_minutes": r_cal,
        "reply_time_business_minutes": r_bus,
        "first_resolution_calendar_minutes": fr_cal,
        "first_resolution_business_minutes": fr_bus,
        "full_resolution_calendar_minutes": full_cal,
        "full_resolution_business_minutes": full_bus,
        "agent_wait_calendar_minutes": aw_cal,
        "agent_wait_business_minutes": aw_bus,
        "requester_wait_calendar_minutes": rw_cal,
        "requester_wait_business_minutes": rw_bus,
        "on_hold_calendar_minutes": oh_cal,
        "on_hold_business_minutes": oh_bus,
        "assignee_updated_at": parse_timestamp(raw.get("assignee_updated_at")),
        "requester_updated_at": parse_timestamp(raw.get("requester_updated_at")),
        "status_updated_at": parse_timestamp(raw.get("status_updated_at")),
        "initially_assigned_at": parse_timestamp(raw.get("initially_assigned_at")),
        "assigned_at": parse_timestamp(raw.get("assigned_at")),
        "solved_at": parse_timestamp(raw.get("solved_at")),
        "latest_comment_added_at": parse_timestamp(raw.get("latest_comment_added_at")),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }


def transform_ticket_metric_event(raw: dict[str, Any], *, synced_at: datetime) -> dict[str, Any]:
    sla_raw = raw.get("sla")
    group_sla_raw = raw.get("group_sla")
    sla = (
        sla_raw
        if (isinstance(sla_raw, dict) and bool(sla_raw))
        else (group_sla_raw if isinstance(group_sla_raw, dict) else {})
    )
    policy = sla.get("policy") if isinstance(sla.get("policy"), dict) else sla
    status_obj = raw.get("status") if isinstance(raw.get("status"), dict) else {}
    return {
        "event_id": parse_int(raw.get("id")),
        "ticket_id": parse_int(raw.get("ticket_id")),
        "metric": strip_nul(raw.get("metric")),
        "instance_id": parse_int(raw.get("instance_id")),
        "event_type": strip_nul(raw.get("type")),
        "event_time": parse_timestamp(raw.get("time")),
        "sla_policy_id": parse_int(policy.get("id")),
        "sla_policy_title": strip_nul(policy.get("title")),
        "sla_target_minutes": parse_int(sla.get("target")),
        "sla_target_seconds": parse_int(sla.get("target_in_seconds")),
        "sla_business_hours": parse_bool(sla.get("business_hours")),
        "status_calendar_minutes": parse_int(status_obj.get("calendar")),
        "status_business_minutes": parse_int(status_obj.get("business")),
        "deleted": parse_bool(raw.get("deleted")),
        "synced_at": synced_at,
    }


def transform_ticket_event(
    raw: dict[str, Any],
    field_catalog: FieldCatalog,
    *,
    synced_at: datetime,
    include_comments: bool = True,
    exclude_free_text: bool = False,
    hash_user_pii: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse dynamic-key Create/Change events & Comment events cleanly."""
    history_rows: list[dict[str, Any]] = []
    comment_rows: list[dict[str, Any]] = []

    ticket_event_id = parse_int(raw.get("id"))
    ticket_id = parse_int(raw.get("ticket_id"))
    updater_id = parse_int(raw.get("updater_id"))
    created_at = parse_timestamp(raw.get("created_at")) or parse_timestamp(raw.get("timestamp"))
    generated_at = parse_timestamp(raw.get("generated_timestamp"))

    children = raw.get("child_events") if isinstance(raw.get("child_events"), list) else []
    sorted_children = sorted(
        (c for c in children if isinstance(c, dict)),
        key=lambda c: parse_int(c.get("id")) or 0,
    )

    for child in sorted_children:
        child_id = parse_int(child.get("id"))
        etype = strip_nul(str(child.get("event_type") or child.get("type") or ""))
        via_ch = extract_via_channel(child.get("via")) or extract_via_channel(raw.get("via"))

        if etype in {"Create", "Change"}:
            def _filter_custom_field_container(container: Any) -> Any:
                if isinstance(container, dict):
                    kept: dict[Any, Any] = {}
                    for ck, cv in container.items():
                        cfid = parse_int(ck)
                        if cfid is None:
                            continue
                        if cfid in field_catalog.by_id and str(cfid) not in field_catalog.free_text_field_ids:
                            kept[ck] = cv
                    return kept
                if isinstance(container, list):
                    kept_list: list[Any] = []
                    for item in container:
                        if not isinstance(item, dict):
                            continue
                        cfid = parse_int(item.get("id"))
                        if cfid is None:
                            continue
                        if cfid in field_catalog.by_id and str(cfid) not in field_catalog.free_text_field_ids:
                            kept_list.append(item)
                    return kept_list
                return None

            def _is_allowed_structured_field(fname: str) -> bool:
                cfid = parse_int(fname)
                if cfid is not None:
                    return cfid in field_catalog.by_id and str(cfid) not in field_catalog.free_text_field_ids
                return fname in STRUCTURED_HISTORY_FIELDS

            def _touches_redacted_field(ev_child: dict[str, Any]) -> bool:
                has_sibling = False
                for ck in ev_child:
                    if ck in RESERVED_EVENT_KEYS or ck == "previous_value":
                        continue
                    if ck == "type" and "event_type" not in ev_child:
                        continue
                    has_sibling = True
                    fname = strip_nul(str(ck))
                    if exclude_free_text and (fname == "custom_ticket_fields" or not _is_allowed_structured_field(fname)):
                        return True
                    if hash_user_pii and fname in PII_HISTORY_FIELDS:
                        return True
                # Standalone previous_value with no sibling field fails closed.
                return not has_sibling

            child_touches_redacted = (exclude_free_text or hash_user_pii) and _touches_redacted_field(child)

            for key, val in child.items():
                if key in RESERVED_EVENT_KEYS:
                    continue
                if key == "type" and "event_type" not in child:
                    continue
                field_name = strip_nul(str(key))
                fid = parse_int(field_name)
                meta = field_catalog.by_id.get(fid) if fid is not None else None
                field_title = meta.title if meta is not None else field_name

                if exclude_free_text and field_name == "custom_ticket_fields":
                    filtered = _filter_custom_field_container(val)
                    new_val = (
                        safe_json_dumps(filtered, sort_keys=True)
                        if filtered is not None
                        else None
                    )
                elif (exclude_free_text or hash_user_pii) and field_name == "previous_value":
                    if isinstance(val, dict):
                        cleaned_prev: dict[str, Any] = {}
                        for pk, pv in val.items():
                            pk_s = strip_nul(str(pk))
                            if hash_user_pii and pk_s in PII_HISTORY_FIELDS:
                                continue
                            if exclude_free_text and pk_s != "custom_ticket_fields" and not _is_allowed_structured_field(pk_s):
                                continue
                            cleaned_prev[pk_s] = pv
                        if exclude_free_text and "custom_ticket_fields" in cleaned_prev:
                            filt_cf = _filter_custom_field_container(cleaned_prev["custom_ticket_fields"])
                            if filt_cf is None:
                                del cleaned_prev["custom_ticket_fields"]
                            else:
                                cleaned_prev["custom_ticket_fields"] = filt_cf
                        new_val = safe_json_dumps(cleaned_prev, sort_keys=True)
                    elif child_touches_redacted:
                        new_val = None
                    elif isinstance(val, (list, tuple)):
                        new_val = safe_json_dumps(val, sort_keys=True)
                    elif val is None:
                        new_val = None
                    else:
                        new_val = strip_nul(str(val))
                elif (exclude_free_text and not _is_allowed_structured_field(field_name)) or (
                    hash_user_pii and field_name in PII_HISTORY_FIELDS
                ):
                    new_val = None
                elif isinstance(val, (list, dict)):
                    new_val = safe_json_dumps(val, sort_keys=True)
                elif val is None:
                    new_val = None
                else:
                    new_val = strip_nul(str(val))

                history_rows.append(
                    {
                        "event_id": f"{ticket_event_id}:{child_id}:{field_name}",
                        "ticket_event_id": ticket_event_id,
                        "child_event_id": child_id,
                        "ticket_id": ticket_id,
                        "event_type": etype,
                        "field_name": field_name,
                        "field_title": field_title,
                        "new_value": new_val,
                        "updater_id": updater_id,
                        "via_channel": via_ch,
                        "created_at": created_at,
                        "generated_at": generated_at,
                        "synced_at": synced_at,
                    }
                )
        elif etype == "Comment" and include_comments and not exclude_free_text:
            attachments = child.get("attachments") if isinstance(child.get("attachments"), list) else []
            comment_rows.append(
                {
                    "comment_id": child_id,
                    "ticket_event_id": ticket_event_id,
                    "ticket_id": ticket_id,
                    "author_id": parse_int(child.get("author_id")),
                    "is_public": parse_bool(child.get("public")),
                    "body": strip_nul(child.get("body")),
                    "plain_body": strip_nul(child.get("plain_body")),
                    "via_channel": via_ch,
                    "attachment_count": len(attachments),
                    "created_at": parse_timestamp(child.get("created_at")) or created_at,
                    "synced_at": synced_at,
                }
            )

    return history_rows, comment_rows


def transform_user(
    raw: dict[str, Any],
    *,
    synced_at: datetime,
    hash_user_pii: bool = False,
    pii_salt: str = "",
    exclude_free_text: bool = False,
) -> dict[str, Any]:
    name = strip_nul(raw.get("name"))
    email = strip_nul(raw.get("email"))
    phone = strip_nul(raw.get("phone"))
    tags = sorted(strip_nul(str(t)) for t in (raw.get("tags") or []))
    return {
        "user_id": parse_int(raw.get("id")),
        "external_id": strip_nul(raw.get("external_id")),
        "name": None if hash_user_pii else name,
        "email": None if hash_user_pii else email,
        "phone": None if hash_user_pii else phone,
        "name_sha256": hash_pii_value(name, pii_salt) if hash_user_pii else None,
        "email_sha256": hash_pii_value(email, pii_salt) if hash_user_pii else None,
        "phone_sha256": hash_pii_value(phone, pii_salt) if hash_user_pii else None,
        "notes": None if exclude_free_text else strip_nul(raw.get("notes")),
        "details": None if exclude_free_text else strip_nul(raw.get("details")),
        "role": strip_nul(raw.get("role")),
        "custom_role_id": parse_int(raw.get("custom_role_id")),
        "organization_id": parse_int(raw.get("organization_id")),
        "default_group_id": parse_int(raw.get("default_group_id")),
        "time_zone": strip_nul(raw.get("time_zone")),
        "locale": strip_nul(raw.get("locale")),
        "is_active": parse_bool(raw.get("active")),
        "is_suspended": parse_bool(raw.get("suspended")),
        "is_verified": parse_bool(raw.get("verified")),
        "tags_json": safe_json_dumps(tags),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "last_login_at": parse_timestamp(raw.get("last_login_at")),
        "synced_at": synced_at,
    }


def transform_organization(
    raw: dict[str, Any],
    *,
    synced_at: datetime,
    exclude_free_text: bool = False,
) -> dict[str, Any]:
    domains = sorted(strip_nul(str(d)) for d in (raw.get("domain_names") or []))
    tags = sorted(strip_nul(str(t)) for t in (raw.get("tags") or []))
    org_fields = raw.get("organization_fields") if isinstance(raw.get("organization_fields"), dict) else {}
    return {
        "organization_id": parse_int(raw.get("id")),
        "external_id": strip_nul(raw.get("external_id")),
        "name": strip_nul(raw.get("name")),
        "notes": None if exclude_free_text else strip_nul(raw.get("notes")),
        "details": None if exclude_free_text else strip_nul(raw.get("details")),
        "domain_names_json": safe_json_dumps(domains),
        "group_id": parse_int(raw.get("group_id")),
        "shared_tickets": parse_bool(raw.get("shared_tickets")),
        "shared_comments": parse_bool(raw.get("shared_comments")),
        "tags_json": safe_json_dumps(tags),
        "organization_fields_json": "{}" if exclude_free_text else safe_json_dumps(org_fields, sort_keys=True),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }


def transform_group(
    raw: dict[str, Any],
    *,
    synced_at: datetime,
    exclude_free_text: bool = False,
) -> dict[str, Any]:
    return {
        "group_id": parse_int(raw.get("id")),
        "name": strip_nul(raw.get("name")),
        "description": None if exclude_free_text else strip_nul(raw.get("description")),
        "is_public": parse_bool(raw.get("is_public")),
        "is_default": parse_bool(raw.get("default")),
        "is_deleted": parse_bool(raw.get("deleted")),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }


def transform_satisfaction_rating(
    raw: dict[str, Any],
    *,
    synced_at: datetime,
    exclude_free_text: bool = False,
) -> dict[str, Any]:
    return {
        "rating_id": parse_int(raw.get("id")),
        "ticket_id": parse_int(raw.get("ticket_id")),
        "assignee_id": parse_int(raw.get("assignee_id")),
        "group_id": parse_int(raw.get("group_id")),
        "requester_id": parse_int(raw.get("requester_id")),
        "score": strip_nul(raw.get("score")),
        "comment": None if exclude_free_text else strip_nul(raw.get("comment")),
        "reason": None if exclude_free_text else strip_nul(raw.get("reason")),
        "reason_id": parse_int(raw.get("reason_id")),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }


def transform_ticket_field(
    raw: dict[str, Any],
    field_catalog: FieldCatalog,
    *,
    synced_at: datetime,
) -> dict[str, Any]:
    fid = parse_int(raw.get("id"))
    meta = field_catalog.by_id.get(fid) if fid is not None else None
    options = raw.get("custom_field_options") if isinstance(raw.get("custom_field_options"), list) else []
    included_cols = {name for name, _ in field_catalog.column_specs}
    return {
        "field_id": fid,
        "title": strip_nul(raw.get("title")),
        "field_type": strip_nul(raw.get("type")),
        "warehouse_column_name": (
            meta.column_name if (meta and meta.is_custom and meta.column_name in included_cols) else None
        ),
        "is_active": parse_bool(raw.get("active")),
        "is_required": parse_bool(raw.get("required")),
        "is_custom": meta.is_custom if meta else False,
        "options_json": safe_json_dumps(options, sort_keys=True),
        "created_at": parse_timestamp(raw.get("created_at")),
        "updated_at": parse_timestamp(raw.get("updated_at")),
        "synced_at": synced_at,
    }
