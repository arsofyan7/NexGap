import logging
import random
import time
from threading import Lock
from typing import Any

import httpx

from src.config import settings

logger = logging.getLogger(__name__)

# Minimum seconds between consecutive requests per source (proactive IP protection)
DEFAULT_MIN_INTERVALS: dict[str, float] = {
    "reddit": 6.5,           # Unauthenticated Reddit .json (~10 req/min)
    "github": 6.5,           # Unauthenticated Search API (10 req/min); lowered if token set
    "tavily": 1.2,           # Free tier 100 req/min (1,000 credits/month)
    "arxiv": 3.2,            # Official arXiv guideline: >= 3s between requests
    "semantic_scholar": 3.0, # Strict free-tier burst limit
    "threads": 2.0,
    "youtube": 1.5,
    "stackoverflow": 1.5,
    "hn": 1.0,
    "producthunt": 1.0,
    "devto": 1.0,
    "openalex": 1.0,
    "crossref": 1.0,
    "lpse_id": 1.5,
    "sam_gov": 1.5,
    "eu_ted": 1.5,
    "ekatalog": 1.5,
}


class SourceRateLimiter:
    """Thread-safe per-platform pacing + reactive Retry-After / X-RateLimit-Reset cooldown."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._last_request: dict[str, float] = {}
        self._cooldown_until: dict[str, float] = {}

    def _get_interval(self, source: str) -> float:
        if source == "github" and settings.github_token:
            return 2.2  # Authenticated Search API allows 30 req/min
        return DEFAULT_MIN_INTERVALS.get(source, 1.0)

    def is_cooling_down(self, source: str) -> bool:
        with self._lock:
            return time.monotonic() < self._cooldown_until.get(source, 0.0)

    def wait_slot(self, source: str) -> None:
        interval = self._get_interval(source)
        sleep_for = 0.0
        with self._lock:
            now = time.monotonic()
            cd_until = self._cooldown_until.get(source, 0.0)
            if now < cd_until:
                raise RateLimitCooldownError(f"{source} is on cooldown for {cd_until - now:.1f}s")
            last = self._last_request.get(source, 0.0)
            elapsed = now - last
            if elapsed < interval:
                sleep_for = (interval - elapsed) + random.uniform(0.05, 0.35)
            self._last_request[source] = now + sleep_for

        if sleep_for > 0:
            time.sleep(sleep_for)

    def record_response(self, source: str, resp: httpx.Response) -> None:
        now = time.monotonic()
        if resp.status_code in (429, 403):
            retry_after = _parse_retry_after(resp)
            cooldown = max(retry_after, 60.0)
            with self._lock:
                self._cooldown_until[source] = now + cooldown
            logger.warning("[RateLimiter] %s returned %s; cooling down %.0fs", source, resp.status_code, cooldown)
            return

        remaining = resp.headers.get("X-RateLimit-Remaining")
        if remaining is not None and remaining.isdigit() and int(remaining) == 0:
            reset_ts = resp.headers.get("X-RateLimit-Reset")
            wait_sec = 60.0
            if reset_ts and reset_ts.isdigit():
                wait_sec = max(5.0, min(float(int(reset_ts) - int(time.time()) + 2), 300.0))
            with self._lock:
                self._cooldown_until[source] = now + wait_sec
            logger.info("[RateLimiter] %s X-RateLimit-Remaining=0; pausing %.0fs", source, wait_sec)


class RateLimitCooldownError(RuntimeError):
    """Raised when a source is currently in cooldown."""


def _parse_retry_after(resp: httpx.Response) -> float:
    raw = resp.headers.get("Retry-After")
    if raw and raw.strip().isdigit():
        return min(float(int(raw.strip())), 600.0)
    return 60.0


rate_limiter = SourceRateLimiter()


def polite_get(client: httpx.Client, source: str, url: str, **kwargs: Any) -> httpx.Response:
    rate_limiter.wait_slot(source)
    resp = client.get(url, **kwargs)
    rate_limiter.record_response(source, resp)
    return resp


def polite_post(client: httpx.Client, source: str, url: str, **kwargs: Any) -> httpx.Response:
    rate_limiter.wait_slot(source)
    resp = client.post(url, **kwargs)
    rate_limiter.record_response(source, resp)
    return resp
