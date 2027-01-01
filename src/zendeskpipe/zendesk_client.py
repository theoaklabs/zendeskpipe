"""Zero-egress Zendesk REST & Incremental Export client with Confidential OAuth."""

from __future__ import annotations

import math
import random
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator
from urllib.parse import urlencode, urlparse

import httpx

from zendeskpipe.license import normalize_subdomain, validate_subdomain
from zendeskpipe.transform import parse_int


class ZendeskAPIError(RuntimeError):
    """Raised on unrecoverable Zendesk API failures."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class ZendeskAuthError(ZendeskAPIError):
    """Raised when OAuth or legacy API token authentication fails."""


class ZendeskForbiddenError(ZendeskAPIError):
    """Raised on HTTP 403 for plan-gated or scope-missing endpoints."""


def safe_start_time(requested_epoch: int, now_epoch: float | None = None) -> int:
    """Clamp start_time >= 120s in the past to avoid Zendesk StartTimeTooRecent HTTP 400."""
    now = int(now_epoch if now_epoch is not None else time.time())
    return min(max(0, int(requested_epoch)), max(0, now - 120))


class SlidingWindowLimiter:
    """Thread-safe proactive sliding-window rate limiter."""

    def __init__(
        self,
        max_requests: int,
        window_seconds: float = 60.0,
        *,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._clock = clock_fn
        self._sleep = sleep_fn
        self._lock = threading.Lock()
        self._timestamps: deque[float] = deque()

    def acquire(self) -> None:
        while True:
            wait = 0.0
            with self._lock:
                now = self._clock()
                cutoff = now - self.window_seconds
                while self._timestamps and self._timestamps[0] <= cutoff:
                    self._timestamps.popleft()
                if len(self._timestamps) < self.max_requests:
                    self._timestamps.append(now)
                    return
                wait = (self._timestamps[0] + self.window_seconds) - now + 0.5
            if wait > 0:
                self._sleep(wait)


@dataclass
class IncrementalPage:
    """Single page yielded by incremental or cursor stream iterators."""

    items: list[dict[str, Any]]
    metric_sets: list[dict[str, Any]] = field(default_factory=list)
    after_cursor: str | None = None
    end_time: int | None = None
    end_of_stream: bool = False
    is_final: bool = False
    rate_limit: str | None = None
    rate_remaining: str | None = None


def _parse_iso_to_epoch(raw: Any) -> int | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except ValueError:
        return None


def _parse_retry_after(header_value: str | None, attempt: int) -> float:
    if header_value:
        try:
            parsed = float(header_value.strip())
            if math.isfinite(parsed):
                return min(300.0, max(0.5, parsed))
        except ValueError:
            pass
    return min(60.0, float(2**attempt)) + random.uniform(0.0, 0.5)


class ZendeskClient:
    """Strict same-host Zendesk API client supporting Confidential OAuth client_credentials."""

    def __init__(
        self,
        subdomain: str,
        *,
        auth_mode: str = "oauth",
        client_id: str | None = None,
        client_secret: str | None = None,
        oauth_scope: str = "read",
        email: str | None = None,
        api_token: str | None = None,
        timeout: float = 45.0,
        max_retries: int = 6,
        http_client: httpx.Client | None = None,
        clock_fn: Callable[[], float] = time.monotonic,
        wall_clock_fn: Callable[[], float] = time.time,
        sleep_fn: Callable[[float], None] = time.sleep,
        warn_legacy: bool = True,
    ) -> None:
        self.subdomain = validate_subdomain(subdomain)
        self.expected_host = f"{self.subdomain}.zendesk.com"
        self.base_url = f"https://{self.expected_host}"

        self.auth_mode = auth_mode.strip().lower()
        if self.auth_mode not in {"oauth", "api-token"}:
            raise ValueError(f"Unsupported auth_mode '{auth_mode}'. Expected 'oauth' or 'api-token'.")

        self.client_id = (client_id or "").strip()
        self.client_secret = (client_secret or "").strip()
        self.oauth_scope = (oauth_scope or "read").strip()
        self.email = (email or "").strip()
        self.api_token = (api_token or "").strip()
        self.max_retries = max_retries
        self._clock = clock_fn
        self._wall_clock = wall_clock_fn
        self._sleep = sleep_fn

        if self.auth_mode == "oauth":
            if not self.client_id or not self.client_secret:
                raise ZendeskAuthError(
                    "OAuth mode requires ZENDESK_CLIENT_ID and ZENDESK_CLIENT_SECRET."
                )
        else:
            if not self.email or not self.api_token:
                raise ZendeskAuthError(
                    "Legacy api-token mode requires ZENDESK_EMAIL and ZENDESK_API_TOKEN."
                )
            if warn_legacy:
                print(
                    "[ZendeskPipe] DEPRECATION WARNING: Zendesk blocked new API token creation on "
                    "Oct 27, 2026 and permanently shuts down ALL API tokens on April 30, 2027. "
                    "Migrate to --auth-mode oauth (Confidential client_credentials) now.",
                    file=sys.stderr,
                )

        self._owns_client = http_client is None
        self._http = http_client or httpx.Client(timeout=timeout, follow_redirects=False)
        self._auth_lock = threading.Lock()
        self._access_token: str | None = None
        self._token_expires_monotonic: float = 0.0
        self._token_expires_in: int | None = None
        self._token_scope: str | None = None
        self._token_generation: int = 0

        self._hosts_lock = threading.Lock()
        self._contacted_hosts: set[str] = set()

        # Accurate Zendesk rate limiters (with headroom):
        # 20 rpm on tickets/cursor, users/cursor, ticket_events -> 18/60s
        # 10 rpm on ticket_metric_events, organizations -> 9/60s
        self.limiter_20rpm = SlidingWindowLimiter(
            18, 60.0, clock_fn=self._clock, sleep_fn=self._sleep
        )
        self.limiter_10rpm = SlidingWindowLimiter(
            9, 60.0, clock_fn=self._clock, sleep_fn=self._sleep
        )

    @property
    def contacted_hosts(self) -> list[str]:
        with self._hosts_lock:
            return sorted(self._contacted_hosts)

    @property
    def last_token_info(self) -> dict[str, Any]:
        return {
            "expires_in": self._token_expires_in,
            "scope": self._token_scope,
            "generation": self._token_generation,
        }

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    def __enter__(self) -> "ZendeskClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _record_host(self, url: str) -> None:
        host = (urlparse(url).hostname or "").lower()
        if host:
            with self._hosts_lock:
                self._contacted_hosts.add(host)

    def _enforce_same_host(self, url: str) -> str:
        """Guarantee every outbound call stays strictly on https://{subdomain}.zendesk.com."""
        if url.startswith("/") and not url.startswith("//"):
            return f"{self.base_url}{url.split('#', 1)[0]}"
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        try:
            port = parsed.port
        except ValueError:
            port = -1
        has_userinfo = "@" in parsed.netloc
        path_part = f"{parsed.path};{parsed.params}" if parsed.params else parsed.path
        if (
            parsed.scheme != "https"
            or host != self.expected_host
            or port not in (None, 443)
            or has_userinfo
        ):
            # Rewrite API-supplied pagination links safely onto our configured base URL.
            if parsed.path.startswith("/api/v2/"):
                rebuilt = f"{self.base_url}{path_part}"
                if parsed.query:
                    rebuilt = f"{rebuilt}?{parsed.query}"
                return rebuilt
            raise ZendeskAPIError(
                f"Blocked outbound request to unexpected host '{host}' "
                f"(expected '{self.expected_host}')."
            )
        if port == 443 or parsed.fragment:
            rebuilt = f"{self.base_url}{path_part}"
            if parsed.query:
                rebuilt = f"{rebuilt}?{parsed.query}"
            return rebuilt
        return url

    def _fetch_oauth_token_locked(self) -> str:
        token_url = f"{self.base_url}/oauth/tokens"
        self._record_host(token_url)
        resp: httpx.Response | None = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._http.post(
                    token_url,
                    headers={"Accept": "application/json", "Content-Type": "application/json"},
                    json={
                        "grant_type": "client_credentials",
                        "client_id": self.client_id,
                        "client_secret": self.client_secret,
                        "scope": self.oauth_scope,
                    },
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= self.max_retries:
                    raise ZendeskAuthError(
                        f"OAuth token transport error on {token_url}: {exc}"
                    ) from exc
                self._sleep(_parse_retry_after(None, attempt))
                continue

            if resp.status_code in {429} or resp.status_code >= 500:
                if attempt >= self.max_retries:
                    raise ZendeskAuthError(
                        f"OAuth token request failed (HTTP {resp.status_code}): {resp.text[:300]}",
                        status_code=resp.status_code,
                    )
                self._sleep(_parse_retry_after(resp.headers.get("Retry-After"), attempt))
                continue
            break

        assert resp is not None
        if resp.status_code != 200:
            raise ZendeskAuthError(
                f"OAuth token request failed (HTTP {resp.status_code}): {resp.text[:300]}",
                status_code=resp.status_code,
            )
        try:
            payload = resp.json() if resp.content else {}
        except ValueError as exc:
            raise ZendeskAuthError(
                "OAuth token response was not valid JSON.",
                status_code=200,
            ) from exc
        if not isinstance(payload, dict):
            raise ZendeskAuthError(
                "OAuth token response must be a JSON object.",
                status_code=200,
            )
        token = payload.get("access_token") or payload.get("token")
        if not token or not isinstance(token, str):
            raise ZendeskAuthError(
                "OAuth token response did not include access_token or token."
            )

        expires_in_raw = payload.get("expires_in")
        expires_at_raw = payload.get("expires_at")
        expires_in = 3600
        if (
            not isinstance(expires_in_raw, bool)
            and isinstance(expires_in_raw, (int, float))
            and math.isfinite(expires_in_raw)
            and expires_in_raw > 0
        ):
            expires_in = int(expires_in_raw)
        elif isinstance(expires_at_raw, str):
            exp_epoch = _parse_iso_to_epoch(expires_at_raw)
            if exp_epoch is not None:
                expires_in = max(60, exp_epoch - int(self._wall_clock()))

        refresh_margin = min(120.0, max(10.0, expires_in * 0.15))
        self._access_token = token
        self._token_expires_in = expires_in
        self._token_scope = str(payload.get("scope") or self.oauth_scope)
        self._token_expires_monotonic = self._clock() + max(1.0, expires_in - refresh_margin)
        self._token_generation += 1
        return token

    def _get_oauth_token(self, *, force_refresh: bool = False, seen_generation: int | None = None) -> str:
        with self._auth_lock:
            now = self._clock()
            if force_refresh and seen_generation is not None and self._token_generation > seen_generation:
                return self._access_token or ""
            if (
                force_refresh
                or not self._access_token
                or now >= self._token_expires_monotonic
            ):
                return self._fetch_oauth_token_locked()
            return self._access_token

    def ensure_auth(self) -> dict[str, Any]:
        """Validate auth eagerly (used by doctor and audit)."""
        if self.auth_mode == "oauth":
            self._get_oauth_token(force_refresh=True)
            return {"mode": "oauth", **self.last_token_info}
        return {"mode": "api-token", "deprecation": "API tokens shut down April 30, 2027"}

    def _request_json(
        self,
        url: str,
        *,
        limiter: SlidingWindowLimiter | None = None,
    ) -> tuple[dict[str, Any], httpx.Headers]:
        safe_url = self._enforce_same_host(url)
        auth_retried = False
        attempt = 0
        while attempt <= self.max_retries:
            if limiter is not None:
                limiter.acquire()

            headers = {"Accept": "application/json"}
            auth: tuple[str, str] | None = None
            token_gen = 0
            if self.auth_mode == "oauth":
                token = self._get_oauth_token()
                token_gen = self._token_generation
                headers["Authorization"] = f"Bearer {token}"
            else:
                auth = (f"{self.email}/token", self.api_token)

            self._record_host(safe_url)
            try:
                resp = self._http.get(safe_url, headers=headers, auth=auth)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= self.max_retries:
                    raise ZendeskAPIError(f"Zendesk transport error on {safe_url}: {exc}") from exc
                self._sleep(_parse_retry_after(None, attempt))
                attempt += 1
                continue

            if resp.status_code == 200:
                rem_raw = resp.headers.get("X-Rate-Limit-Remaining")
                if rem_raw is not None:
                    try:
                        rem = int(rem_raw)
                        if rem < 5:
                            self._sleep(5.0)
                        elif rem < 20:
                            self._sleep(2.0)
                    except ValueError:
                        pass
                try:
                    payload = resp.json() if resp.content else {}
                except ValueError as exc:
                    if attempt >= self.max_retries:
                        raise ZendeskAPIError(
                            f"Zendesk returned invalid JSON on {safe_url}: {exc}",
                            status_code=200,
                        ) from exc
                    self._sleep(_parse_retry_after(None, attempt))
                    attempt += 1
                    continue
                if not isinstance(payload, dict):
                    raise ZendeskAPIError(
                        f"Zendesk returned non-object JSON on {safe_url}",
                        status_code=200,
                    )
                return payload, resp.headers

            if resp.status_code == 401:
                if self.auth_mode == "oauth" and not auth_retried:
                    auth_retried = True
                    self._get_oauth_token(force_refresh=True, seen_generation=token_gen)
                    # Do not consume a retry attempt for a single OAuth token refresh.
                    continue
                raise ZendeskAuthError(
                    f"Zendesk authentication failed (HTTP 401) on {safe_url}: {resp.text[:300]}",
                    status_code=401,
                )

            if resp.status_code == 403:
                raise ZendeskForbiddenError(
                    f"Zendesk access denied (HTTP 403) on {safe_url}: {resp.text[:300]}",
                    status_code=403,
                )

            if resp.status_code == 429:
                if attempt >= self.max_retries:
                    raise ZendeskAPIError(
                        f"Zendesk rate limit exhausted (HTTP 429) on {safe_url}",
                        status_code=429,
                    )
                self._sleep(_parse_retry_after(resp.headers.get("Retry-After"), attempt))
                attempt += 1
                continue

            if resp.status_code >= 500:
                if attempt >= self.max_retries:
                    raise ZendeskAPIError(
                        f"Zendesk server error (HTTP {resp.status_code}) on {safe_url}: {resp.text[:300]}",
                        status_code=resp.status_code,
                    )
                self._sleep(_parse_retry_after(resp.headers.get("Retry-After"), attempt))
                attempt += 1
                continue

            raise ZendeskAPIError(
                f"Zendesk API error (HTTP {resp.status_code}) on {safe_url}: {resp.text[:300]}",
                status_code=resp.status_code,
            )

        raise ZendeskAPIError(f"Exhausted retries requesting {safe_url}")

    # ------------------------------------------------------------------
    # Catalog & count endpoints
    # ------------------------------------------------------------------

    def _iter_cursor_list(self, initial_url: str, list_key: str) -> list[dict[str, Any]]:
        url: str | None = self._enforce_same_host(initial_url)
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        while url and url not in seen:
            seen.add(url)
            data, _ = self._request_json(url)
            items = data.get(list_key)
            if isinstance(items, list):
                out.extend(items)
            meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
            links = data.get("links") if isinstance(data.get("links"), dict) else {}
            if not meta.get("has_more"):
                break
            next_link = links.get("next")
            url = self._enforce_same_host(next_link) if (isinstance(next_link, str) and next_link) else None
        return out

    def fetch_ticket_fields(self) -> list[dict[str, Any]]:
        return self._iter_cursor_list(
            f"{self.base_url}/api/v2/ticket_fields.json?page[size]=100",
            "ticket_fields",
        )

    def fetch_groups(self) -> list[dict[str, Any]]:
        return self._iter_cursor_list(
            f"{self.base_url}/api/v2/groups.json?page[size]=100",
            "groups",
        )

    def fetch_sla_policies(self) -> list[dict[str, Any]]:
        data, _ = self._request_json(f"{self.base_url}/api/v2/slas/policies.json")
        policies = data.get("sla_policies")
        return policies if isinstance(policies, list) else []

    def fetch_counts(self, *, days: int = 30) -> dict[str, int | None]:
        """Fast 4-call count snapshot for <10s audit."""
        if days < 1 or days > 3650:
            raise ValueError("--days must be between 1 and 3650.")
        since_date = (
            datetime.fromtimestamp(self._wall_clock(), tz=timezone.utc) - timedelta(days=days)
        ).strftime("%Y-%m-%d")
        out: dict[str, int | None] = {}

        def _read_count(path: str) -> int | None:
            try:
                data, _ = self._request_json(f"{self.base_url}{path}")
            except ZendeskAuthError:
                raise
            except ZendeskAPIError:
                return None
            raw = data.get("count")
            if isinstance(raw, dict):
                return parse_int(raw.get("value"))
            return parse_int(raw)

        out["total_tickets"] = _read_count("/api/v2/tickets/count.json")
        out["total_users"] = _read_count("/api/v2/users/count.json")
        out["total_organizations"] = _read_count("/api/v2/organizations/count.json")
        q = urlencode({"query": f"type:ticket updated>{since_date}"})
        out["active_tickets_period"] = _read_count(f"/api/v2/search/count.json?{q}")
        return out

    # ------------------------------------------------------------------
    # Incremental & filtered stream iterators
    # ------------------------------------------------------------------

    def iter_tickets_cursor(
        self,
        *,
        start_time: int = 0,
        after_cursor: str | None = None,
        support_type_scope: str = "all",
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        if after_cursor:
            params = {
                "cursor": after_cursor,
                "exclude_deleted": "false",
                "support_type_scope": support_type_scope,
                "include": "metric_sets",
            }
        else:
            params = {
                "start_time": str(safe_start_time(start_time, self._wall_clock())),
                "exclude_deleted": "false",
                "support_type_scope": support_type_scope,
                "include": "metric_sets",
            }
        url: str | None = f"{self.base_url}/api/v2/incremental/tickets/cursor.json?{urlencode(params)}"
        pages = 0
        seen_cursors: set[str] = {after_cursor} if after_cursor else set()
        while url:
            pages += 1
            data, headers = self._request_json(url, limiter=self.limiter_20rpm)
            items = data.get("tickets") if isinstance(data.get("tickets"), list) else []
            metric_sets = data.get("metric_sets") if isinstance(data.get("metric_sets"), list) else []
            raw_cursor = data.get("after_cursor")
            next_cursor = (
                str(raw_cursor)
                if (isinstance(raw_cursor, (str, int)) and not isinstance(raw_cursor, bool) and str(raw_cursor))
                else None
            )
            eos = bool(data.get("end_of_stream"))
            hit_cap = max_pages is not None and pages >= max_pages
            is_final = eos or not next_cursor or next_cursor in seen_cursors or hit_cap
            yield IncrementalPage(
                items=items,
                metric_sets=metric_sets,
                after_cursor=next_cursor,
                end_of_stream=eos,
                is_final=is_final,
                rate_limit=headers.get("X-Rate-Limit"),
                rate_remaining=headers.get("X-Rate-Limit-Remaining"),
            )
            if is_final:
                break
            seen_cursors.add(str(next_cursor))
            after_url = data.get("after_url")
            if isinstance(after_url, str) and after_url:
                url = after_url
            else:
                next_params = {
                    "cursor": str(next_cursor),
                    "exclude_deleted": "false",
                    "support_type_scope": support_type_scope,
                    "include": "metric_sets",
                }
                url = f"{self.base_url}/api/v2/incremental/tickets/cursor.json?{urlencode(next_params)}"

    def iter_users_cursor(
        self,
        *,
        start_time: int = 0,
        after_cursor: str | None = None,
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        if after_cursor:
            params = {"cursor": after_cursor}
        else:
            params = {"start_time": str(safe_start_time(start_time, self._wall_clock()))}
        url: str | None = f"{self.base_url}/api/v2/incremental/users/cursor.json?{urlencode(params)}"
        pages = 0
        seen_cursors: set[str] = {after_cursor} if after_cursor else set()
        while url:
            pages += 1
            data, headers = self._request_json(url, limiter=self.limiter_20rpm)
            items = data.get("users") if isinstance(data.get("users"), list) else []
            raw_cursor = data.get("after_cursor")
            next_cursor = (
                str(raw_cursor)
                if (isinstance(raw_cursor, (str, int)) and not isinstance(raw_cursor, bool) and str(raw_cursor))
                else None
            )
            eos = bool(data.get("end_of_stream"))
            hit_cap = max_pages is not None and pages >= max_pages
            is_final = eos or not next_cursor or next_cursor in seen_cursors or hit_cap
            yield IncrementalPage(
                items=items,
                after_cursor=next_cursor,
                end_of_stream=eos,
                is_final=is_final,
                rate_limit=headers.get("X-Rate-Limit"),
                rate_remaining=headers.get("X-Rate-Limit-Remaining"),
            )
            if is_final:
                break
            seen_cursors.add(str(next_cursor))
            after_url = data.get("after_url")
            if isinstance(after_url, str) and after_url:
                url = after_url
            else:
                url = f"{self.base_url}/api/v2/incremental/users/cursor.json?{urlencode({'cursor': str(next_cursor)})}"

    def _iter_time_incremental(
        self,
        endpoint_path: str,
        list_key: str,
        *,
        start_time: int,
        extra_params: dict[str, str] | None = None,
        limiter: SlidingWindowLimiter,
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        cur_start = safe_start_time(start_time, self._wall_clock())
        params = {"start_time": str(cur_start), **(extra_params or {})}
        url: str | None = f"{self.base_url}{endpoint_path}?{urlencode(params)}"
        seen_urls: set[str] = set()
        pages = 0

        while url:
            pages += 1
            seen_urls.add(url)
            data, headers = self._request_json(url, limiter=limiter)
            page_cutoff = int(self._wall_clock()) - 60
            items = data.get(list_key) if isinstance(data.get(list_key), list) else []
            count = len(items)
            raw_end_time = data.get("end_time")
            end_time: int | None
            if isinstance(raw_end_time, bool) or raw_end_time is None:
                end_time = None
            else:
                end_time = parse_int(raw_end_time)
                if end_time is None and isinstance(raw_end_time, str):
                    end_time = _parse_iso_to_epoch(raw_end_time)
            eos = data.get("end_of_stream") is True
            next_page = data.get("next_page")
            hit_cap = max_pages is not None and pages >= max_pages
            next_page_str = (
                self._enforce_same_host(next_page)
                if (not eos and not hit_cap and isinstance(next_page, str) and next_page)
                else None
            )

            stop = False
            next_url: str | None = None
            if eos or not next_page_str or end_time is None or hit_cap:
                stop = True
            elif end_time >= page_cutoff:
                # Never follow next_page with start_time within 60s of now (causes StartTimeTooRecent).
                stop = True
            elif count == 0 and (end_time <= cur_start or next_page_str in seen_urls):
                stop = True
            elif end_time <= cur_start and count < 1000:
                stop = True
            elif (end_time <= cur_start and count >= 1000) or next_page_str in seen_urls:
                # Escape stuck/backwards timestamp (>1,000 events in one Unix second)
                print(
                    f"[ZendeskPipe] WARNING: >1,000 events at/before epoch {cur_start} (end_time={end_time}) on "
                    f"{endpoint_path}; advancing start_time to {max(cur_start, end_time) + 1}.",
                    file=sys.stderr,
                )
                bumped = max(cur_start, end_time) + 1
                if bumped >= page_cutoff:
                    stop = True
                else:
                    cur_start = bumped
                    next_params = {"start_time": str(cur_start), **(extra_params or {})}
                    next_url = f"{self.base_url}{endpoint_path}?{urlencode(next_params)}"
            else:
                cur_start = end_time
                next_url = next_page_str

            yield IncrementalPage(
                items=items,
                end_time=end_time,
                end_of_stream=eos,
                is_final=stop,
                rate_limit=headers.get("X-Rate-Limit"),
                rate_remaining=headers.get("X-Rate-Limit-Remaining"),
            )
            if stop or not next_url:
                break
            url = next_url

    def iter_organizations(
        self,
        *,
        start_time: int = 0,
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        yield from self._iter_time_incremental(
            "/api/v2/incremental/organizations.json",
            "organizations",
            start_time=start_time,
            limiter=self.limiter_10rpm,
            max_pages=max_pages,
        )

    def iter_ticket_metric_events(
        self,
        *,
        start_time: int = 0,
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        yield from self._iter_time_incremental(
            "/api/v2/incremental/ticket_metric_events.json",
            "ticket_metric_events",
            start_time=start_time,
            limiter=self.limiter_10rpm,
            max_pages=max_pages,
        )

    def iter_ticket_events(
        self,
        *,
        start_time: int = 0,
        include_comments: bool = True,
        support_type_scope: str = "all",
        max_pages: int | None = None,
    ) -> Iterator[IncrementalPage]:
        extra = {"support_type_scope": support_type_scope}
        if include_comments:
            extra["include"] = "comment_events"
        yield from self._iter_time_incremental(
            "/api/v2/incremental/ticket_events.json",
            "ticket_events",
            start_time=start_time,
            extra_params=extra,
            limiter=self.limiter_20rpm,
            max_pages=max_pages,
        )

    def iter_satisfaction_ratings(
        self,
        *,
        start_time: int = 0,
        lookback_seconds: int = 7 * 86400,
        apply_lookback: bool = True,
        max_pages: int | None = None,
        next_link: str | None = None,
    ) -> Iterator[IncrementalPage]:
        # start_time filters created_at only; apply 7-day lookback after completed runs
        # to catch late offered->good edits without livelocking incomplete/budget-stopped runs.
        if isinstance(next_link, str) and next_link:
            url: str | None = self._enforce_same_host(next_link)
        else:
            if start_time > 0 and apply_lookback:
                effective_start = max(0, int(start_time) - lookback_seconds)
            else:
                effective_start = max(0, int(start_time))
            params = {
                "start_time": str(safe_start_time(effective_start, self._wall_clock())),
                "page[size]": "100",
                "sort": "created_at",
            }
            url = f"{self.base_url}/api/v2/satisfaction_ratings.json?{urlencode(params)}"
        pages = 0
        seen: set[str] = set()
        while url and url not in seen:
            pages += 1
            seen.add(url)
            data, headers = self._request_json(url)
            items = (
                data.get("satisfaction_ratings")
                if isinstance(data.get("satisfaction_ratings"), list)
                else []
            )
            meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
            links = data.get("links") if isinstance(data.get("links"), dict) else {}
            has_more = bool(meta.get("has_more"))
            raw_next_val = links.get("next")
            raw_next = raw_next_val if (has_more and isinstance(raw_next_val, str) and raw_next_val) else None
            next_page_link = self._enforce_same_host(raw_next) if raw_next else None
            hit_cap = max_pages is not None and pages >= max_pages
            is_final = (not has_more) or (not next_page_link) or (next_page_link in seen) or hit_cap
            resume_after = next_page_link if (has_more and next_page_link and next_page_link not in seen) else None
            max_created: int | None = None
            for r in items:
                ep = _parse_iso_to_epoch(r.get("created_at"))
                if ep is not None and (max_created is None or ep > max_created):
                    max_created = ep
            yield IncrementalPage(
                items=items,
                after_cursor=resume_after,
                end_time=max_created,
                end_of_stream=not has_more,
                is_final=is_final,
                rate_limit=headers.get("X-Rate-Limit"),
                rate_remaining=headers.get("X-Rate-Limit-Remaining"),
            )
            if is_final:
                break
            url = next_page_link

    def probe_endpoints(self, *, support_type_scope: str = "all") -> list[dict[str, Any]]:
        """Probe OAuth-protected endpoints individually for `zendeskpipe doctor`."""
        ts = safe_start_time(0, self._wall_clock())
        probes = [
            (
                "tickets_cursor",
                f"/api/v2/incremental/tickets/cursor.json?start_time={ts}&exclude_deleted=false&support_type_scope={support_type_scope}&include=metric_sets",
                False,
            ),
            ("ticket_metric_events", f"/api/v2/incremental/ticket_metric_events.json?start_time={ts}", True),
            ("ticket_events", f"/api/v2/incremental/ticket_events.json?start_time={ts}&include=comment_events&support_type_scope={support_type_scope}", False),
            ("users_cursor", f"/api/v2/incremental/users/cursor.json?start_time={ts}", False),
            ("organizations", f"/api/v2/incremental/organizations.json?start_time={ts}", False),
            ("groups", "/api/v2/groups.json?page[size]=100", False),
            ("ticket_fields", "/api/v2/ticket_fields.json?page[size]=100", False),
            ("sla_policies", "/api/v2/slas/policies.json", True),
            ("satisfaction_ratings", "/api/v2/satisfaction_ratings.json?page[size]=100&sort=created_at", True),
        ]
        results: list[dict[str, Any]] = []
        for name, path, optional_plan in probes:
            try:
                _, headers = self._request_json(f"{self.base_url}{path}")
                results.append(
                    {
                        "endpoint": name,
                        "status": "OK",
                        "rate_limit": headers.get("X-Rate-Limit"),
                        "rate_remaining": headers.get("X-Rate-Limit-Remaining"),
                    }
                )
            except ZendeskForbiddenError as exc:
                results.append(
                    {
                        "endpoint": name,
                        "status": "SKIPPED_403_PLAN" if optional_plan else "ERROR",
                        "http_status": 403,
                        "detail": str(exc),
                    }
                )
            except ZendeskAPIError as exc:
                status_label = "SKIPPED_404_PLAN" if optional_plan and exc.status_code == 404 else "ERROR"
                results.append(
                    {
                        "endpoint": name,
                        "status": status_label,
                        "http_status": exc.status_code,
                        "detail": str(exc),
                    }
                )
        return results
