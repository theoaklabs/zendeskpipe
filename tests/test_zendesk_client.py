"""Tests for ZendeskClient OAuth refresh, rate limiters, quirks, and stream guards."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx
import pytest
import respx

from zendeskpipe.zendesk_client import (
    SlidingWindowLimiter,
    ZendeskAPIError,
    ZendeskAuthError,
    ZendeskClient,
    safe_start_time,
)


def test_safe_start_time_clamps_recent_epoch():
    now = 1_797_630_000
    assert safe_start_time(now - 5, now) == now - 120
    assert safe_start_time(now - 500, now) == now - 500
    assert safe_start_time(-10, now) == 0


def test_sliding_window_limiter_sleeps_when_full():
    now = [100.0]
    sleeps: list[float] = []

    def clock() -> float:
        return now[0]

    def sleep(dt: float) -> None:
        sleeps.append(dt)
        now[0] += dt

    lim = SlidingWindowLimiter(2, 60.0, clock_fn=clock, sleep_fn=sleep)
    lim.acquire()
    lim.acquire()
    lim.acquire()
    assert len(sleeps) == 1
    assert sleeps[0] >= 60.0


@respx.mock
def test_oauth_proactive_refresh_and_401_single_retry():
    calls = {"token": 0, "groups": 0}
    mono = [0.0]

    def token_handler(request: httpx.Request) -> httpx.Response:
        calls["token"] += 1
        body = json.loads(request.content.decode("utf-8"))
        assert body["grant_type"] == "client_credentials"
        assert body["scope"] == "read"
        if calls["token"] == 1:
            return httpx.Response(200, json={"access_token": "tok1", "expires_in": 100})
        return httpx.Response(200, json={"token": "tok2", "expires_in": 1800})

    def groups_handler(request: httpx.Request) -> httpx.Response:
        calls["groups"] += 1
        if calls["groups"] == 2:
            return httpx.Response(401, json={"error": "invalid_token"})
        return httpx.Response(200, json={"groups": [{"id": 1, "name": "Support"}], "meta": {"has_more": False}})

    respx.post("https://acme.zendesk.com/oauth/tokens").mock(side_effect=token_handler)
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(side_effect=groups_handler)

    with ZendeskClient(
        "https://ACME.zendesk.com/",
        client_id="cid",
        client_secret="csec",
        clock_fn=lambda: mono[0],
        sleep_fn=lambda _: None,
    ) as client:
        assert client.fetch_groups()[0]["name"] == "Support"
        assert calls["token"] == 1
        # Trigger reactive 401 retry
        assert client.fetch_groups()[0]["name"] == "Support"
        assert calls["token"] == 2
        assert client.contacted_hosts == ["acme.zendesk.com"]


def test_legacy_api_token_emits_deprecation_warning(capsys: pytest.CaptureFixture[str]):
    with ZendeskClient(
        "acme",
        auth_mode="api-token",
        email="ops@acme.com",
        api_token="secret",
    ):
        pass
    err = capsys.readouterr().err
    assert "April 30, 2027" in err
    assert "Oct 27, 2026" in err


@respx.mock
def test_same_host_guard_rewrites_api_links_and_blocks_external():
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    respx.get("https://acme.zendesk.com/api/v2/groups.json").mock(
        return_value=httpx.Response(200, json={"groups": [], "meta": {"has_more": False}})
    )
    with ZendeskClient("acme", client_id="c", client_secret="s", sleep_fn=lambda _: None) as client:
        rebuilt = client._enforce_same_host("https://evil.example.com/api/v2/groups.json?page[size]=100")
        assert rebuilt == "https://acme.zendesk.com/api/v2/groups.json?page[size]=100"
        with pytest.raises(ZendeskAPIError):
            client._enforce_same_host("https://evil.example.com/steal")


@respx.mock
def test_time_based_termination_without_end_of_stream_and_stuck_escape(
    capsys: pytest.CaptureFixture[str],
):
    wall = 1_797_630_000.0
    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )
    page1_items = [{"id": i, "ticket_id": 1, "metric": "reply_time", "instance_id": 1, "type": "measure"} for i in range(1000)]
    calls = {"n": 0}

    def tme_handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            # 1,000 items stuck at identical epoch == start_time, no end_of_stream key
            return httpx.Response(
                200,
                json={
                    "ticket_metric_events": page1_items,
                    "end_time": 1_797_620_000,
                    "next_page": "https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json?start_time=1797620000",
                    "count": 1000,
                },
            )
        # Second call MUST have bumped start_time by +1
        assert "start_time=1797620001" in str(request.url)
        return httpx.Response(
            200,
            json={
                "ticket_metric_events": [{"id": 9999, "ticket_id": 2, "metric": "reply_time", "instance_id": 1, "type": "fulfill"}],
                "end_time": int(wall) - 30,
                "next_page": "https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json?start_time=1797629970",
                "count": 1,
            },
        )

    respx.get("https://acme.zendesk.com/api/v2/incremental/ticket_metric_events.json").mock(
        side_effect=tme_handler
    )

    with ZendeskClient(
        "acme",
        client_id="c",
        client_secret="s",
        wall_clock_fn=lambda: wall,
        sleep_fn=lambda _: None,
    ) as client:
        pages = list(client.iter_ticket_metric_events(start_time=1_797_620_000))
    assert len(pages) == 2
    assert pages[1].is_final is True
    assert "identical epoch" in capsys.readouterr().err


@respx.mock
def test_satisfaction_ratings_uses_7d_lookback_and_sort_created_at():
    wall = 1_797_630_000.0
    saved_wm = int(wall) - 3 * 86400
    seen_urls: list[str] = []

    respx.post("https://acme.zendesk.com/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 1800})
    )

    def sr_handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "satisfaction_ratings": [
                    {"id": 10, "ticket_id": 1, "score": "good", "created_at": "2026-12-18T20:00:00Z"}
                ],
                "meta": {"has_more": False},
                "links": {"next": None},
            },
        )

    respx.get("https://acme.zendesk.com/api/v2/satisfaction_ratings.json").mock(
        side_effect=sr_handler
    )
    with ZendeskClient(
        "acme", client_id="c", client_secret="s", wall_clock_fn=lambda: wall, sleep_fn=lambda _: None
    ) as client:
        pages = list(client.iter_satisfaction_ratings(start_time=saved_wm))
    assert len(pages) == 1
    assert "sort=created_at" in seen_urls[0]
    assert "sort_by" not in seen_urls[0]
    expected_start = saved_wm - 7 * 86400
    assert f"start_time={expected_start}" in seen_urls[0]
