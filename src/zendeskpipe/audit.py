"""Fast (<10s) count-based MAR & Fivetran/Explore savings estimator for ZendeskPipe."""

from __future__ import annotations

import time
from typing import Any

from zendeskpipe.transform import parse_int
from zendeskpipe.zendesk_client import ZendeskAPIError, ZendeskAuthError, ZendeskClient


def estimate_fivetran_monthly_usd(monthly_mar: int) -> float:
    """Estimate paid per-connection Fivetran Standard MAR ($5/mo min; Free plan covers <=500K account-wide)."""
    if monthly_mar <= 0:
        return 0.0
    first_tier = min(monthly_mar, 5_000_000) / 1_000.0 * 0.50
    overage = max(0, monthly_mar - 5_000_000) / 1_000.0 * 0.35
    return round(max(5.0, first_tier + overage), 2)


def recommend_tier(active_tickets_30d: int) -> tuple[str, str]:
    if active_tickets_30d <= 1_000:
        return "Free Sandbox", "$0/mo (<=1,000 tickets/run)"
    if active_tickets_30d <= 50_000:
        return "Starter", "$99/mo ($950/yr annual)"
    if active_tickets_30d <= 250_000:
        return "Team", "$249/mo ($2,390/yr annual)"
    return "Scale", "$449/mo ($4,310/yr annual)"


def run_audit(
    client: ZendeskClient,
    *,
    days: int = 30,
    support_type_scope: str = "all",
) -> dict[str, Any]:
    """Run <10s audit using 4 count endpoints + max 2 sample pages of trailing 24h events."""
    if days < 1 or days > 3650:
        raise ValueError("--days must be between 1 and 3650.")
    auth_info = client.ensure_auth()
    counts = client.fetch_counts(days=days)
    warnings: list[str] = []

    ticket_fields_count: int | None
    try:
        ticket_fields = client.fetch_ticket_fields()
        ticket_fields_count = len(ticket_fields)
    except ZendeskAuthError:
        raise
    except ZendeskAPIError as exc:
        ticket_fields_count = None
        warnings.append(f"ticket_fields endpoint unavailable (HTTP {exc.status_code or 'err'})")

    raw_total_tickets = parse_int(counts.get("total_tickets"))
    raw_total_users = parse_int(counts.get("total_users"))
    raw_total_orgs = parse_int(counts.get("total_organizations"))
    raw_active_tickets = parse_int(counts.get("active_tickets_period"))

    degraded_counts = False
    for label, val in [
        ("total_tickets", raw_total_tickets),
        ("active_tickets_period", raw_active_tickets),
        ("total_users", raw_total_users),
        ("total_organizations", raw_total_orgs),
    ]:
        if val is None:
            degraded_counts = True
            warnings.append(f"count endpoint unavailable: {label}")

    total_tickets = raw_total_tickets or 0
    total_users = raw_total_users or 0
    total_orgs = raw_total_orgs or 0
    active_30d: int | None
    if raw_active_tickets is None:
        active_30d = None
    elif raw_active_tickets > 0:
        active_30d = max(1, int(round(raw_active_tickets * 30.0 / days)))
    else:
        active_30d = 0

    # Sample up to 2 pages of trailing 24h events (well within 10/20 rpm burst budgets).
    now_fn = getattr(client, "_wall_clock", time.time)
    start_24h = max(0, int(now_fn()) - 86400)
    sample_te_events = 0
    sample_child_changes = 0
    sample_comments = 0
    sample_te_tickets: set[int] = set()
    te_unavailable = False
    try:
        for page in client.iter_ticket_events(
            start_time=start_24h,
            include_comments=True,
            support_type_scope=support_type_scope,
            max_pages=2,
        ):
            for ev in page.items:
                sample_te_events += 1
                tid = parse_int(ev.get("ticket_id"))
                if tid is not None:
                    sample_te_tickets.add(tid)
                for child in ev.get("child_events") or []:
                    if not isinstance(child, dict):
                        continue
                    et = str(child.get("event_type") or child.get("type") or "")
                    if et in {"Create", "Change"}:
                        sample_child_changes += 1
                    elif et == "Comment":
                        sample_comments += 1
    except ZendeskAuthError:
        raise
    except ZendeskAPIError as exc:
        te_unavailable = True
        warnings.append(f"ticket_events sample unavailable (HTTP {exc.status_code or 'err'})")

    sample_metric_events = 0
    sample_tme_tickets: set[int] = set()
    tme_unavailable = False
    try:
        for page in client.iter_ticket_metric_events(start_time=start_24h, max_pages=2):
            for ev in page.items:
                sample_metric_events += 1
                tid = parse_int(ev.get("ticket_id")) if isinstance(ev, dict) else None
                if tid is not None:
                    sample_tme_tickets.add(tid)
    except ZendeskAuthError:
        raise
    except ZendeskAPIError as exc:
        if exc.status_code in {403, 404}:
            tme_unavailable = True
            warnings.append(f"ticket_metric_events unavailable (HTTP {exc.status_code}); SLA MAR set to 0")
        else:
            warnings.append(f"ticket_metric_events sample unavailable (HTTP {exc.status_code or 'err'})")

    # Derive realistic per-active-ticket multipliers (with independent denominators per stream).
    if sample_te_tickets:
        n_te = max(1, len(sample_te_tickets))
        changes_per_ticket = max(3.0, sample_child_changes / n_te)
        comments_per_ticket = max(1.0, sample_comments / n_te)
        estimation_basis = (
            "partial count endpoints + 24h event-rate MAR projection"
            if degraded_counts
            else "exact ticket/user/org counts + 24h event-rate MAR projection"
        )
    else:
        changes_per_ticket = 8.0
        comments_per_ticket = 3.0
        if te_unavailable:
            basis_tail = "ticket_events sample unavailable; conservative default multipliers"
        else:
            basis_tail = "conservative default event multipliers (quiet 24h)"
        estimation_basis = (
            f"partial count endpoints + {basis_tail}"
            if degraded_counts
            else f"exact ticket/user/org counts + {basis_tail}"
        )

    if tme_unavailable:
        metric_events_per_ticket = 0.0
    elif sample_tme_tickets:
        metric_events_per_ticket = max(4.0, sample_metric_events / max(1, len(sample_tme_tickets)))
    else:
        metric_events_per_ticket = 6.0

    if active_30d is None:
        est_history_mar: int | None = None
        est_comments_mar: int | None = None
        est_metric_events_mar: int | None = None
        est_monthly_mar: int | None = None
        fivetran_est: float | None = None
        rec_tier = "UNKNOWN"
        rec_price = "unavailable (active ticket count blocked)"
    else:
        est_history_mar = int(round(active_30d * changes_per_ticket))
        est_comments_mar = int(round(active_30d * comments_per_ticket))
        est_metric_events_mar = int(round(active_30d * metric_events_per_ticket))
        est_monthly_mar = (
            active_30d  # tickets
            + active_30d  # ticket_metrics
            + est_history_mar
            + est_comments_mar
            + est_metric_events_mar
            + min(total_users, active_30d * 2)
            + total_orgs
        )
        fivetran_est = estimate_fivetran_monthly_usd(est_monthly_mar)
        rec_tier, rec_price = recommend_tier(active_30d)

    if total_tickets > 50_000 or (active_30d is not None and active_30d > 50_000):
        explore_cap_status = "EXCEEDED"
    elif raw_total_tickets is None or active_30d is None:
        explore_cap_status = "UNKNOWN"
    else:
        explore_cap_status = "OK"

    return {
        "subdomain": client.subdomain,
        "period_days": days,
        "estimation_basis": estimation_basis,
        "warnings": warnings,
        "auth": {
            "mode": client.auth_mode,
            "status": "READY (OAuth client_credentials)"
            if client.auth_mode == "oauth"
            else "DEPRECATED (API tokens shut down April 30, 2027)",
            **auth_info,
        },
        "counts": {
            "total_tickets": raw_total_tickets,
            "active_tickets_period": raw_active_tickets,
            "active_tickets_30d_normalized": active_30d,
            "total_users": raw_total_users,
            "total_organizations": raw_total_orgs,
            "ticket_fields": ticket_fields_count,
        },
        "projected_monthly_mar": {
            "tickets_and_metrics": active_30d * 2 if active_30d is not None else None,
            "ticket_field_history": est_history_mar,
            "ticket_comments": est_comments_mar,
            "ticket_metric_events": est_metric_events_mar,
            "total_estimated_mar": est_monthly_mar,
        },
        "fivetran_standard_estimate_usd": fivetran_est,
        "fivetran_note": "Paid Fivetran plans bill MAR per connection (no pooling, $5/mo minimum); Fivetran Free covers <=500K total account MAR.",
        "zendesk_explore_50k_cap": explore_cap_status,
        "recommended_tier": rec_tier,
        "recommended_price": rec_price,
        "contacted_hosts": client.contacted_hosts,
    }
