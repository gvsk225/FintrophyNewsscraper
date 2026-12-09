"""
src/findata/sources/nse/session.py
==================================
HTTP Session Manager for NSE (National Stock Exchange) Scraping.

Handles:
  1. Akamai Bot Protection & Cookie Bootstrapping:
     Visits configured warmup URLs on landing pages to acquire valid session cookies
     (`nsit`, `ak_bmsc`).
  2. Rate Limiting via TokenBucket:
     Paces requests smoothly according to centralized configuration (default 2 req/s).
  3. Automatic Session Invalidation & Re-bootstrapping:
     Detects 401/403 or blocked HTML responses, invalidates stale cookies, and
     re-bootstraps automatically without crashing downstream workflows.
"""

import threading
import time
import httpx

from findata.config.settings import get_config
from findata.core.errors import RetryableError
from findata.http.ratelimit import TokenBucket
from findata.observability.logging import get_logger
from findata.sources.nse.endpoints import BASE_URL, WARMUP_URLS

log = get_logger("findata.nse")


class NseSession:
    """
    Manages stateful cookie sessions and request pacing for NSE API endpoints.
    """
    def __init__(
        self,
        cookie_ttl_s: int | None = None,
        rate_per_s: float | None = None,
        timeout_s: float | None = None,
    ):
        cfg = get_config()
        http_cfg = cfg.http

        self.BASE = cfg.nse.base_url or BASE_URL
        self._ttl = cookie_ttl_s if cookie_ttl_s is not None else http_cfg.cookie_ttl_s
        rate = rate_per_s if rate_per_s is not None else http_cfg.rate_limit_per_s
        timeout = timeout_s if timeout_s is not None else http_cfg.timeout_s

        self._headers = {
            "User-Agent": http_cfg.user_agent,
            "Accept": "application/json,text/html;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }
        self._client = httpx.Client(headers=self._headers, timeout=timeout, follow_redirects=True)
        self._lock = threading.Lock()
        self._created = 0.0
        self._bucket = TokenBucket(rate)
        self._warmup_urls = WARMUP_URLS

    def _bootstrap(self) -> None:
        """
        Warms up the session by hitting configured NSE landing pages to collect cookies.
        This resolves 401/403 blocks because NSE requires valid `nsit`/`ak_bmsc` cookies.
        """
        bootstrapped = False
        for url in self._warmup_urls:
            try:
                r = self._client.get(url, headers={"Referer": self.BASE})
                if r.status_code == 200 or len(self._client.cookies) > 0:
                    bootstrapped = True
                    break
            except Exception as e:
                log.warning("nse.session.warmup_failed", url=url, error=str(e))

        self._created = time.monotonic()
        log.info("nse.session.bootstrapped", cookies=len(self._client.cookies), success=bootstrapped)

    def _ensure(self) -> None:
        """Ensures cookies are fresh based on configured TTL."""
        with self._lock:
            if time.monotonic() - self._created > self._ttl:
                self._bootstrap()

    def get_json(self, path: str, referer: str = "/", **params) -> dict:
        """
        Generic GET that automatically handles 401/403 blocks by invalidating 
        the session and retrying with fresh cookies.
        """
        for refreshed in (False, True):
            self._ensure()
            self._bucket.acquire()  # Applies rate limit cleanly (configured pacing)
            target_url = f"{self.BASE}{path}" if path.startswith("/") else f"{self.BASE}/{path}"
            r = self._client.get(
                target_url,
                params=params,
                headers={"Referer": f"{self.BASE}{referer}"},
            )
            
            ok_json = r.headers.get("content-type", "").startswith("application/json")
            
            if r.status_code == 200 and ok_json:
                return r.json()
            
            # If we get a 401/403 or HTML instead of JSON (which NSE returns when blocked)
            if r.status_code in (401, 403) or not ok_json:
                if not refreshed:
                    log.warning("nse.session.blocked", status_code=r.status_code, path=path, msg="Re-bootstrapping")
                    with self._lock:
                        self._created = 0.0  # Force re-bootstrap on next iteration
                    continue
                else:
                    log.error("nse.session.hard_blocked", status_code=r.status_code, path=path)

            if r.status_code >= 500 or r.status_code in (401, 403, 429):
                raise RetryableError(f"NSE {r.status_code} {path}")
            
            r.raise_for_status()
            raise RetryableError(f"NSE non-JSON after refresh {path}")

    def close(self) -> None:
        """Closes the underlying HTTP client."""
        self._client.close()
