"""Tests for transforms, custom-field flattening, scrubbed preservation, and structural privacy."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pyarrow as pa

from zendeskpipe.destinations.base import merge_ticket_row, rows_to_typed_table
from zendeskpipe.transform import (
    FieldCatalog,
    build_table_schema,
    make_cf_column_name,
    transform_organization,
    transform_satisfaction_rating,
    transform_ticket,
    transform_ticket_event,
    transform_user,
)


RAW_FIELDS = [
    {
        "id": 101,
        "title": "Product Area",
        "type": "tagger",
        "removable": True,
        "active": True,
        "position": 1,
        "custom_field_options": [
            {"name": "Billing & Plans", "value": "billing_plans"},
            {"name": "API Sync", "value": "api_sync"},
        ],
    },
    {
        "id": 102,
        "title": "Internal Customer Note",
        "type": "textarea",
        "removable": True,
        "active": True,
        "position": 2,
    },
    {
        "id": 103,
        "title": "Seats Count",
        "type": "integer",
        "removable": True,
        "active": True,
        "position": 3,
    },
]


def test_single_cf_column_default_and_rename_pinning():
    pinned: dict[str, str] = {}
    cat1 = FieldCatalog.build(RAW_FIELDS, pinned, include_raw=False)
    col_names = [n for n, _ in cat1.column_specs]
    assert len(col_names) == 3
    assert not any(n.endswith("_raw") for n in col_names)

    # Rename field 101 title -> column name stays pinned!
    renamed = [dict(RAW_FIELDS[0], title="Renamed Area")] + RAW_FIELDS[1:]
    cat2 = FieldCatalog.build(renamed, pinned, include_raw=True)
    assert cat2.by_id[101].column_name == cat1.by_id[101].column_name
    assert f"{cat1.by_id[101].column_name}_raw" in [n for n, _ in cat2.column_specs]
    assert len(make_cf_column_name("a" * 120, 999999999999) + "_raw") <= 63


def test_ticket_transform_and_explicit_schema_no_null_types():
    now = datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)
    cat = FieldCatalog.build(RAW_FIELDS, {}, include_raw=False)
    raw = {
        "id": 42,
        "subject": "Cannot export\x00CSV",
        "description": "Help please",
        "status": "open",
        "priority": "high",
        "via": {"channel": "email", "source": {"from": {"address": "a@b.com"}}},
        "custom_fields": [
            {"id": 101, "value": "billing_plans"},
            {"id": 102, "value": "Secret text"},
            {"id": 103, "value": "25"},
        ],
        "tags": ["vip", "billing"],
        "created_at": "2026-12-18T10:00:00Z",
        "updated_at": "2026-12-18T12:00:00Z",
    }
    row = transform_ticket(raw, cat, synced_at=now)
    assert "\x00" not in row["subject"]
    assert row[cat.by_id[101].column_name] == "Billing & Plans"
    assert row[cat.by_id[103].column_name] == 25
    schema = build_table_schema("tickets", cat)
    assert not any(pa.types.is_null(f.type) for f in schema)
    tbl = rows_to_typed_table([row], schema)
    assert tbl.num_rows == 1


def test_scrubbed_ticket_preservation_idempotent_day30_and_day35():
    day1 = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    day30 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    day35 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    cat = FieldCatalog.build(RAW_FIELDS, {}, include_raw=False)
    col_area = cat.by_id[101].column_name

    orig = transform_ticket(
        {
            "id": 7,
            "subject": "Real subject",
            "status": "solved",
            "custom_fields": [{"id": 101, "value": "api_sync"}],
            "created_at": "2026-11-01T10:00:00Z",
            "updated_at": "2026-11-01T12:00:00Z",
        },
        cat,
        synced_at=day1,
    )
    scrubbed_d30 = transform_ticket(
        {
            "id": 7,
            "subject": "SCRUBBED",
            "status": "deleted",
            "custom_fields": [{"id": 101, "value": "X"}],
            "created_at": "2026-11-01T10:00:00Z",
            "updated_at": "2026-12-01T12:00:00Z",
        },
        cat,
        synced_at=day30,
    )
    merged_d30 = merge_ticket_row(orig, scrubbed_d30)
    assert merged_d30["is_deleted"] is True
    assert merged_d30["is_scrubbed"] is True
    assert merged_d30["subject"] == "Real subject"
    assert merged_d30[col_area] == "API Sync"
    assert merged_d30["deleted_detected_at"] == day30

    # Day 35 repeat sync must stay 100% idempotent (must NOT wipe preserved fields!)
    scrubbed_d35 = dict(scrubbed_d30, synced_at=day35, deleted_detected_at=day35)
    merged_d35 = merge_ticket_row(merged_d30, scrubbed_d35)
    assert merged_d35["subject"] == "Real subject"
    assert merged_d35[col_area] == "API Sync"
    assert merged_d35["deleted_detected_at"] == day30
    assert merged_d35["synced_at"] == day35


def test_dynamic_key_ticket_events_and_str_vs_dict_via():
    now = datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)
    cat = FieldCatalog.build(RAW_FIELDS, {}, include_raw=False)
    raw_event = {
        "id": 9001,
        "ticket_id": 42,
        "updater_id": 5,
        "timestamp": 1797620000,
        "generated_timestamp": 1797620005,
        "child_events": [
            {
                "id": 200,
                "event_type": "Comment",
                "author_id": 5,
                "public": True,
                "body": "Hello customer",
                "plain_body": "Hello customer",
                "via": {"channel": "email", "source": {}},
                "attachments": [{"id": 1}],
                "created_at": "2026-12-18T21:00:00Z",
            },
            {
                "id": 100,
                "event_type": "Change",
                "via": "Web service",
                "status": "open",
                "102": "Private note text",
                "tags": ["a", "b"],
                "added_tags": ["b"],
                "removed_tags": [],
            },
        ],
    }
    hist, cmts = transform_ticket_event(raw_event, cat, synced_at=now)
    assert len(cmts) == 1
    assert cmts[0]["via_channel"] == "email"
    assert cmts[0]["attachment_count"] == 1
    by_field = {r["field_name"]: r for r in hist}
    assert set(by_field.keys()) == {"status", "102", "tags"}
    assert by_field["status"]["via_channel"] == "Web service"
    assert by_field["status"]["new_value"] == "open"
    assert by_field["102"]["field_title"] == "Internal Customer Note"
    assert by_field["102"]["new_value"] == "Private note text"

    # With --exclude-free-text: comments omitted, custom textarea field 102 nulled
    hist_safe, cmts_safe = transform_ticket_event(raw_event, cat, synced_at=now, exclude_free_text=True)
    assert cmts_safe == []
    by_field_safe = {r["field_name"]: r for r in hist_safe}
    assert by_field_safe["102"]["new_value"] is None
    assert by_field_safe["status"]["new_value"] == "open"


def test_exclude_free_text_and_hash_user_pii():
    now = datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)
    cat = FieldCatalog.build(RAW_FIELDS, {}, include_raw=False)

    t = transform_ticket(
        {
            "id": 5,
            "subject": "Secret subj",
            "description": "Secret desc",
            "satisfaction_rating": {"score": "bad", "comment": "Unhappy"},
            "custom_fields": [{"id": 101, "value": "api_sync"}, {"id": 102, "value": "Sensitive note"}],
            "created_at": "2026-12-18T10:00:00Z",
        },
        cat,
        synced_at=now,
        exclude_free_text=True,
    )
    assert t["subject"] is None
    assert t["description"] is None
    assert t["satisfaction_comment"] is None
    assert t[cat.by_id[102].column_name] is None
    assert "102" not in json.loads(t["custom_fields_json"])
    assert t[cat.by_id[101].column_name] == "API Sync"

    u = transform_user(
        {"id": 1, "name": "Alice Doe", "email": "Alice@Example.com", "phone": "555-1234", "notes": "vip note", "details": "vip detail"},
        synced_at=now,
        hash_user_pii=True,
        pii_salt="my-salt",
        exclude_free_text=True,
    )
    assert u["name"] is None and u["email"] is None and u["phone"] is None
    assert u["notes"] is None and u["details"] is None
    assert len(u["email_sha256"]) == 64

    o = transform_organization({"id": 2, "name": "Acme", "notes": "n", "details": "d"}, synced_at=now, exclude_free_text=True)
    assert o["notes"] is None and o["details"] is None

    sr = transform_satisfaction_rating({"id": 3, "ticket_id": 5, "score": "good", "comment": "thanks"}, synced_at=now, exclude_free_text=True)
    assert sr["comment"] is None
