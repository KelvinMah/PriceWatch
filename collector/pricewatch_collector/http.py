"""Small HTTP client (stdlib only) with retries, exponential backoff and per-host rate limiting."""
from __future__ import annotations

import json
import logging
import random
import threading
import time
import urllib.error
import urllib.request

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HttpError(Exception):
    def __init__(self, url: str, status: int | None, message: str):
        super().__init__(f"{url}: {status} {message}")
        self.url = url
        self.status = status


class RateLimiter:
    """Token-bucket limiter, thread safe. Keeps us polite towards retailer sites."""

    def __init__(self, rate_per_sec: float, burst: int = 5):
        self.rate = rate_per_sec
        self.capacity = burst
        self.tokens = float(burst)
        self.updated = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self):
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                self.updated = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                wait = (1 - self.tokens) / self.rate
            time.sleep(wait)


class HttpClient:
    def __init__(self, rate_per_sec: float = 20.0, max_retries: int = 4, timeout: float = 15.0,
                 backoff_base: float = 0.5, user_agent: str = "PriceWatchBot/1.0 (+https://github.com/pricewatch)",
                 sleep=time.sleep):
        self.limiter = RateLimiter(rate_per_sec)
        self.max_retries = max_retries
        self.timeout = timeout
        self.backoff_base = backoff_base
        self.user_agent = user_agent
        self._sleep = sleep

    def _open(self, url: str) -> bytes:
        req = urllib.request.Request(url, headers={"User-Agent": self.user_agent, "Accept": "*/*"})
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.read()

    def get(self, url: str) -> bytes:
        attempt = 0
        while True:
            self.limiter.acquire()
            try:
                return self._open(url)
            except urllib.error.HTTPError as e:
                if e.code not in RETRYABLE_STATUS or attempt >= self.max_retries:
                    raise HttpError(url, e.code, e.reason) from e
                err = f"HTTP {e.code}"
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if attempt >= self.max_retries:
                    raise HttpError(url, None, str(e)) from e
                err = str(e)
            delay = self.backoff_base * (2 ** attempt) * (0.5 + random.random())  # jittered exponential
            attempt += 1
            log.debug("retry %d for %s in %.2fs (%s)", attempt, url, delay, err)
            self._sleep(delay)

    def get_json(self, url: str):
        return json.loads(self.get(url))

    def get_text(self, url: str) -> str:
        return self.get(url).decode("utf-8", errors="replace")
