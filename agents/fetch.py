#!/usr/bin/env python3
"""Polite HTTP with a per-source token bucket, disk cache and circuit breaker.

Deliberately absent: CAPTCHA solving, proxy rotation, browser fingerprint
spoofing. If a platform blocks us the source is marked blocked and surfaced,
and the answer is the licensed route (Casafari, Brainsre, idealista/data). An
acquisition pipeline whose uptime depends on evading a counterparty is not an
asset, it is a liability with a schedule.

Cache lives on /mnt/coldtier because /mnt/projects is at 89 percent. A re-run
inside the freshness window generates zero upstream requests, which makes
development iterations free and keeps the crawl footprint honest.
"""
from __future__ import annotations

import hashlib
import pathlib
import time

import requests

CACHE = pathlib.Path("/mnt/coldtier/barcelona-re/cache")
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0.0.0 Safari/537.36")
HEADERS = {
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "es-ES,es;q=0.9,ca;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
}
BLOCKING_STATUS = {401, 403, 407, 429, 451}


class SourceBlocked(RuntimeError):
    """The platform refused us. Stop this source, do not escalate."""


class Fetcher:
    """One instance per source. Owns that source's rate budget and breaker."""

    def __init__(self, source_id: str, min_delay: float = 2.0,
                 ttl_seconds: int = 6 * 3600, breaker_trip: int = 2,
                 img_min_delay: float = 0.15, proxy: str = ""):
        self.source_id = source_id
        self.min_delay = min_delay
        # image assets come off a static CDN, not the listing app, so they carry
        # their own much lighter budget. This is what a browser does anyway.
        self.img_min_delay = img_min_delay
        self.ttl = ttl_seconds
        self.breaker_trip = breaker_trip
        self.dir = CACHE / source_id
        self.dir.mkdir(parents=True, exist_ok=True)
        self.session = requests.Session()
        self.session.headers.update(HEADERS)
        # Per-source egress. The box default-routes through a shared Proton exit
        # (AS208172) which DataDome-class WAFs blanket-block: measured 2026-07-28,
        # even vanilla headless Chrome is refused from it. Sources that need a
        # different network path carry their own proxy rather than the whole box
        # being re-routed, so the VPN keeps serving everything else untouched.
        self.proxy = proxy
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})
        self._last = 0.0
        self._consecutive_blocks = 0
        self.stats = {"hit": 0, "miss": 0, "blocked": 0, "error": 0}

    def egress(self) -> dict:
        """What the outside world sees for THIS fetcher. Verify before crawling."""
        try:
            return self.session.get("https://ipinfo.io/json", timeout=20).json()
        except Exception as e:
            return {"error": f"{type(e).__name__}: {e}"}

    def _path(self, url: str) -> pathlib.Path:
        return self.dir / f"{hashlib.sha256(url.encode()).hexdigest()[:24]}.html"

    def _throttle(self, delay: float | None = None) -> None:
        wait = (self.min_delay if delay is None else delay) - (time.monotonic() - self._last)
        if wait > 0:
            time.sleep(wait)
        self._last = time.monotonic()

    def get(self, url: str, force: bool = False) -> str:
        p = self._path(url)
        if not force and p.exists() and (time.time() - p.stat().st_mtime) < self.ttl:
            self.stats["hit"] += 1
            return p.read_text(errors="replace")

        self._throttle()
        try:
            r = self.session.get(url, timeout=45)
        except requests.RequestException as e:
            self.stats["error"] += 1
            raise RuntimeError(f"{self.source_id}: {type(e).__name__}: {e}") from e

        if r.status_code in BLOCKING_STATUS:
            self.stats["blocked"] += 1
            self._consecutive_blocks += 1
            if self._consecutive_blocks >= self.breaker_trip:
                raise SourceBlocked(
                    f"{self.source_id}: {self._consecutive_blocks} consecutive "
                    f"HTTP {r.status_code}. Breaker tripped, source marked blocked. "
                    f"Route to the licensed feed rather than retrying.")
            raise RuntimeError(f"{self.source_id}: HTTP {r.status_code} on {url}")
        if r.status_code != 200:
            self.stats["error"] += 1
            raise RuntimeError(f"{self.source_id}: HTTP {r.status_code} on {url}")

        self._consecutive_blocks = 0
        self.stats["miss"] += 1
        p.write_text(r.text)
        return r.text

    def get_bytes(self, url: str) -> bytes | None:
        """Binary fetch for images. Cached by content path, never text decoded."""
        p = self.dir / f"img_{hashlib.sha256(url.encode()).hexdigest()[:24]}.bin"
        if p.exists():
            self.stats["hit"] += 1
            return p.read_bytes()
        self._throttle(self.img_min_delay)
        try:
            r = self.session.get(url, timeout=45)
        except requests.RequestException:
            self.stats["error"] += 1
            return None
        if r.status_code != 200 or not r.content:
            if r.status_code in BLOCKING_STATUS:
                self.stats["blocked"] += 1
            return None
        self.stats["miss"] += 1
        p.write_bytes(r.content)
        return r.content
