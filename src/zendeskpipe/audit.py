"""Fast (<10s) count-based MAR & Fivetran/Explore savings estimator for ZendeskPipe."""

from __future__ import annotations

import time
from typing import Any

from zendeskpipe.zendesk_client import ZendeskAPIError, ZendeskClient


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
    auth_info = client.ensure_auth()
    counts = client.fetch_counts(days=days)
    ticket_fields = client.fetch_ticket_fields()

    total_tickets = int(counts.get("total_tickets") or 0)
    total_users = int(counts.get("total_users") or 0)
    total_orgs = int(counts.get("total_organizations") or 0)
    active_tickets = int(counts.get("active_tickets_period") or 0)

    # Sample up to 2 pages of trailing 24h events (well within 10/20 rpm burst budgets).
    start_24h = max(0, int(time.time()) - 86400)
    sample_te_events = 0
    sample_child_changes = 0
    sample_comments = 0
    sample_te_tickets: set[int] = set()
    try:
        for page in client.iter_ticket_events(
            start_time=start_24h,
            include_comments=True,
            support_type_scope=support_type_scope,
            max_pages=2,
        ):
            for ev in page.items:
                sample_te_events += 1
                tid = ev.get("ticket_id")
                if tid is not None:
                    sample_te_tickets.add(int(tid))
                for child in ev.get("child_events") or []:
                    if not isinstance(child, dict):
                        continue
                    et = str(child.get("event_type") or child.get("type") or "")
                    if et in {"Create", "Change"}:
                        sample_child_changes += 1
                    elif et == "Comment":
                        sample_comments += 1
    except ZendeskAPIError:
        pass

    sample_metric_events = 0
    try:
        for page in client.iter_ticket_metric_events(start_time=start_24h, max_pages=2):
            sample_metric_events += len(page.items)
    except ZendeskAPIError:
        pass

    # Derive realistic per-active-ticket multipliers (with conservative defaults when 24h sample is empty).
    if sample_te_tickets:
        n_samp = max(1, len(sample_te_tickets))
        changes_per_ticket = max(3.0, sample_child_changes / n_samp)
        comments_per_ticket = max(1.0, sample_comments / n_samp)
        metric_events_per_ticket = max(4.0, sample_metric_events / n_samp)
        estimation_basis = "exact ticket/user/org counts + 24h event-rate MAR projection"
    else:
        changes_per_ticket = 8.0
        comments_per_ticket = 3.0
        metric_events_per_ticket = 6.0
        estimation_basis = "exact ticket/user/org counts + conservative default event multipliers (quiet 24h)"

    est_history_mar = int(round(active_tickets * changes_per_ticket))
    est_comments_mar = int(round(active_tickets * comments_per_ticket))
    est_metric_events_mar = int(round(active_tickets * metric_events_per_ticket))
    est_monthly_mar = (
        active_tickets  # tickets
        + active_tickets  # ticket_metrics
        + est_history_mar
        + est_comments_mar
        + est_metric_events_mar
        + min(total_users, active_tickets * 2)
        + total_orgs
    )

    fivetran_est = estimate_fivetran_monthly_usd(est_monthly_mar)
    rec_tier, rec_price = recommend_tier(active_tickets)
    explore_cap_exceeded = total_tickets > 50_000 or active_tickets > 50_000

    return {
        "subdomain": client.subdomain,
        "period_days": days,
        "estimation_basis": estimation_basis,
        "auth": {
            "mode": client.auth_mode,
            "status": "READY (OAuth client_credentials)"
            if client.auth_mode == "oauth"
            else "DEPRECATED (API tokens shut down April 30, 2027)",
            **auth_info,
        },
        "counts": {
            "total_tickets": total_tickets,
            "active_tickets_period": active_tickets,
            "total_users": total_users,
            "total_organizations": total_orgs,
            "ticket_fields": len(ticket_fields),
        },
        "projected_monthly_mar": {
            "tickets_and_metrics": active_tickets * 2,
            "ticket_field_history": est_history_mar,
            "ticket_comments": est_comments_mar,
            "ticket_metric_events": est_metric_events_mar,
            "total_estimated_mar": est_monthly_mar,
        },
        "fivetran_standard_estimate_usd": fivetran_est,
        "fivetran_note": "Paid Fivetran plans bill MAR per connection (no pooling, $5/mo minimum); Fivetran Free covers <=500K total account MAR.",
        "zendesk_explore_50k_cap": "EXCEEDED" if explore_cap_exceeded else "OK",
        "recommended_tier": rec_tier,
        "recommended_price": rec_price,
        "contacted_hosts": client.contacted_hosts,
    }
