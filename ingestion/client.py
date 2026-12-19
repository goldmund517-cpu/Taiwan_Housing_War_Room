"""Controlled HTTP Client with Rate Limiting, Jitter & Exponential Backoff (ingestion/client.py).

Non-Negotiable Constraints Enforced:
1. Single-host rate limit: <= 30 requests / minute sliding window.
2. Mandatory random delay (Jitter): 1.5 ~ 3.5 seconds before each network call.
3. Exponential Backoff: On HTTP 429 / 503 (or transient transport errors), retry with delays
   of [2, 4, 8, 16, 32] seconds.
4. Circuit-Breaker Cooldown: After 3 consecutive failures, enforce a 60-second cooldown.
5. Memory Guard Streaming: Supports paginated ($top=500&$skip=...) generator streaming
   without loading huge multi-hundred-MB payloads into RAM at once.
"""

from __future__ import annotations

import collections
import json
import logging
import random
import time
from typing import Any, Callable, Deque, Dict, Generator, Iterable, List, Optional

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None

logger = logging.getLogger("housing_pipeline.client")


class RateLimitExceededError(RuntimeError):
    """Raised when an endpoint continues to fail after all exponential backoff retries."""


class ControlledHttpClient:
    """Rate-limited, anti-banning HTTP client with jitter, exponential backoff, and cooldown."""

    MAX_REQUESTS_PER_MINUTE: int = 30
    JITTER_MIN_SECONDS: float = 1.5
    JITTER_MAX_SECONDS: float = 3.5
    BACKOFF_SCHEDULE_SECONDS: Tuple[int, ...] = (2, 4, 8, 16, 32)
    CONSECUTIVE_FAILURE_THRESHOLD: int = 3
    COOLDOWN_SECONDS: float = 60.0
    DEFAULT_PAGE_SIZE: int = 500

    def __init__(
        self,
        max_requests_per_minute: int = 30,
        jitter_range: tuple[float, float] = (1.5, 3.5),
        backoff_schedule: tuple[float, ...] = (2.0, 4.0, 8.0, 16.0, 32.0),
        cooldown_seconds: float = 60.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        timeout_seconds: float = 15.0,
    ) -> None:
        self.max_requests_per_minute = max_requests_per_minute
        self.jitter_min, self.jitter_max = jitter_range
        self.backoff_schedule = backoff_schedule
        self.cooldown_seconds = cooldown_seconds
        self._sleep = sleep_fn
        self.timeout_seconds = timeout_seconds

        self._request_timestamps: Deque[float] = collections.deque()
        self.consecutive_failures: int = 0
        self.total_requests: int = 0
        self.total_retries: int = 0
        self.cooldown_triggers: int = 0

        self._client: Optional["httpx.Client"] = (
            httpx.Client(
                timeout=httpx.Timeout(timeout_seconds),
                headers={
                    "User-Agent": (
                        "MOI-OpenData-Research-Client/1.0 "
                        "(Local-First-Zero-Cost-Analytics; +https://data.gov.tw)"
                    ),
                    "Accept": "application/json, text/csv;q=0.9, */*;q=0.8",
                },
                follow_redirects=True,
            )
            if httpx is not None
            else None
        )

    def _enforce_rate_limit_and_jitter(self) -> float:
        """Enforce <= 30 requests/min sliding window and 1.5~3.5s random jitter."""
        now = time.monotonic()
        # Evict timestamps older than 60 seconds
        while self._request_timestamps and (now - self._request_timestamps[0]) >= 60.0:
            self._request_timestamps.popleft()

        if len(self._request_timestamps) >= self.max_requests_per_minute:
            oldest = self._request_timestamps.popleft()
            wait_for_window = max(0.0, 60.0 - (now - oldest) + 0.05)
            if wait_for_window > 0:
                logger.debug(
                    "[RateLimiter] Reached %d req/min cap; sleeping %.2fs",
                    self.max_requests_per_minute,
                    wait_for_window,
                )
                self._sleep(wait_for_window)

        jitter = random.uniform(self.jitter_min, self.jitter_max)
        self._sleep(jitter)
        self._request_timestamps.append(time.monotonic())
        return jitter

    def _record_failure_and_check_cooldown(self, reason: str) -> None:
        """Increment consecutive failure counter; trigger 60s cooldown on every 3rd failure."""
        self.consecutive_failures += 1
        logger.warning(
            "[HttpClient] Request failure #%d (%s)",
            self.consecutive_failures,
            reason,
        )
        if (
            self.consecutive_failures > 0
            and self.consecutive_failures % self.CONSECUTIVE_FAILURE_THRESHOLD == 0
        ):
            self.cooldown_triggers += 1
            logger.warning(
                "[HttpClient] %d consecutive failures reached! Entering mandatory %.1fs cooldown.",
                self.consecutive_failures,
                self.cooldown_seconds,
            )
            self._sleep(self.cooldown_seconds)

    def fetch_page(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        custom_requester: Optional[Callable[[str, Dict[str, Any]], Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Fetch a single bounded page ($top=500&$skip=...) with exponential backoff on 429/503."""
        query_params = dict(params or {})

        for attempt, backoff_sec in enumerate(self.backoff_schedule, start=1):
            self._enforce_rate_limit_and_jitter()
            self.total_requests += 1

            try:
                if custom_requester is not None:
                    response = custom_requester(url, query_params)
                    status_code = getattr(response, "status_code", 200)
                    if status_code in (429, 503):
                        self.total_retries += 1
                        self._record_failure_and_check_cooldown(f"HTTP {status_code}")
                        logger.info(
                            "[Backoff] Attempt %d/%d on HTTP %d: waiting %.1fs",
                            attempt,
                            len(self.backoff_schedule),
                            status_code,
                            backoff_sec,
                        )
                        self._sleep(backoff_sec)
                        continue
                    self.consecutive_failures = 0
                    return response.json() if hasattr(response, "json") else list(response)

                if self._client is None:
                    raise RuntimeError("httpx client not initialized")

                # Use streaming response reading to guard memory
                with self._client.stream("GET", url, params=query_params) as resp:
                    if resp.status_code in (429, 503):
                        self.total_retries += 1
                        self._record_failure_and_check_cooldown(f"HTTP {resp.status_code}")
                        logger.info(
                            "[Backoff] Attempt %d/%d on HTTP %d: waiting %.1fs",
                            attempt,
                            len(self.backoff_schedule),
                            resp.status_code,
                            backoff_sec,
                        )
                        self._sleep(backoff_sec)
                        continue

                    resp.raise_for_status()
                    chunks: List[bytes] = []
                    total_bytes = 0
                    for chunk in resp.iter_bytes(chunk_size=65536):
                        total_bytes += len(chunk)
                        if total_bytes > 25 * 1024 * 1024:  # 25MB safety bound per single page
                            raise MemoryError("Single page payload exceeded 25 MB safety bound")
                        chunks.append(chunk)

                    raw_bytes = b"".join(chunks)
                    chunks.clear()
                    payload = json.loads(raw_bytes.decode("utf-8-sig", errors="replace"))
                    self.consecutive_failures = 0
                    return self._extract_records(payload)

            except Exception as exc:
                self.total_retries += 1
                self._record_failure_and_check_cooldown(str(exc))
                if attempt < len(self.backoff_schedule):
                    logger.info(
                        "[Backoff] Exception on attempt %d/%d (%s): waiting %.1fs",
                        attempt,
                        len(self.backoff_schedule),
                        exc,
                        backoff_sec,
                    )
                    self._sleep(backoff_sec)
                else:
                    raise RateLimitExceededError(
                        f"Exhausted exponential backoff retries ({self.backoff_schedule}) for {url}: {exc}"
                    ) from exc

        raise RateLimitExceededError(
            f"Exhausted all {len(self.backoff_schedule)} backoff retries for {url}"
        )

    @staticmethod
    def _extract_records(payload: Any) -> List[Dict[str, Any]]:
        """Normalize OAS / data.gov.tw / MOI JSON response structures into a list of dicts."""
        if isinstance(payload, list):
            return [r for r in payload if isinstance(r, dict)]
        if isinstance(payload, dict):
            # MOI OAS API often nests under result.records or responseData or data
            if "result" in payload and isinstance(payload["result"], dict):
                recs = payload["result"].get("records")
                if isinstance(recs, list):
                    return recs
            for key in ("records", "responseData", "data", "items", "row"):
                if key in payload and isinstance(payload[key], list):
                    return payload[key]
        return []

    def stream_paginated(
        self,
        url: str,
        base_params: Optional[Dict[str, Any]] = None,
        page_size: int = 500,
        start_offset: int = 0,
        max_pages: int = 100,
        custom_requester: Optional[Callable[[str, Dict[str, Any]], Any]] = None,
    ) -> Generator[Tuple[int, List[Dict[str, Any]]], None, None]:
        """Generator yielding (next_offset, batch_records) using OData $top=500&$skip=... pagination."""
        offset = start_offset
        for _ in range(max_pages):
            params = dict(base_params or {})
            params["$top"] = page_size
            params["$skip"] = offset

            batch = self.fetch_page(url, params=params, custom_requester=custom_requester)
            if not batch:
                break

            next_offset = offset + len(batch)
            yield next_offset, batch

            if len(batch) < page_size:
                break
            offset = next_offset

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
