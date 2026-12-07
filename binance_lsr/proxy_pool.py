"""Outbound proxies, each its own egress IP with its own request budget.

Binance limits the /futures/data endpoints per IP over a 5-minute window. Every metered
request takes a slot from one proxy's sliding window; a proxy that was rate limited or keeps
failing is benched for a while and the others carry on.
"""

from __future__ import annotations

import logging
import threading
import time
import urllib.request
from collections import deque
from typing import Callable, Optional

logger = logging.getLogger(__name__)

DIRECT = "direct"
WINDOW_SECONDS = 300.0
MAX_BACKOFF_SECONDS = 300.0


class Stopped(Exception):
    """The pool was closed while a caller was waiting for a slot."""


def parse_proxies(raw: str) -> tuple[str, ...]:
    urls = []
    for part in raw.split(","):
        url = part.strip()
        if not url:
            continue
        if url.lower() == DIRECT:
            url = DIRECT
        elif not url.startswith(("http://", "https://")):
            raise ValueError(f"代理地址只支持 http:// 或 https://（或 direct）: {url!r}")
        if url not in urls:
            urls.append(url)
    return tuple(urls) or (DIRECT,)


def _opener(url: str):
    if url == DIRECT:
        return urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return urllib.request.build_opener(urllib.request.ProxyHandler({"http": url, "https": url}))


class Proxy:
    def __init__(self, url: str):
        self.url = url
        self.opener = _opener(url)
        self.window: deque[float] = deque()
        self.bench_until = 0.0
        self.failures = 0
        self.requests = 0
        self.errors = 0
        self.limited = 0

    def __repr__(self) -> str:
        return f"Proxy({self.url})"


class ProxyPool:
    def __init__(self, urls, per_window: int, clock: Callable[[], float] = time.monotonic):
        if per_window <= 0:
            raise ValueError("REQUESTS_PER_5M 必须为正")
        self.proxies = [Proxy(url) for url in urls]
        if not self.proxies:
            raise ValueError("代理池为空")
        self.per_window = per_window
        self._clock = clock
        self._cond = threading.Condition()
        self._closed = False
        self._rr = 0

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def capacity_per_window(self) -> int:
        return self.per_window * len(self.proxies)

    # ---- slot accounting (call with the lock held) --------------------------

    def _trim(self, proxy: Proxy, now: float) -> None:
        while proxy.window and proxy.window[0] <= now - WINDOW_SECONDS:
            proxy.window.popleft()

    def _pick_metered(self, now: float) -> Optional[Proxy]:
        best = None
        for proxy in self.proxies:
            if proxy.bench_until > now:
                continue
            self._trim(proxy, now)
            if len(proxy.window) >= self.per_window:
                continue
            if best is None or len(proxy.window) < len(best.window):
                best = proxy
        return best

    def _next_ready(self, now: float) -> float:
        """Seconds until some proxy could take a metered request."""
        waits = []
        for proxy in self.proxies:
            ready = max(proxy.bench_until, now)
            self._trim(proxy, now)
            if len(proxy.window) >= self.per_window:
                ready = max(ready, proxy.window[len(proxy.window) - self.per_window] + WINDOW_SECONDS)
            waits.append(ready - now)
        return max(0.0, min(waits))

    # ---- public -------------------------------------------------------------

    def acquire(self) -> Proxy:
        """A proxy with a free slot in its 5-minute window; blocks until one has."""
        with self._cond:
            while True:
                if self._closed:
                    raise Stopped()
                now = self._clock()
                proxy = self._pick_metered(now)
                if proxy is not None:
                    proxy.window.append(now)
                    proxy.requests += 1
                    return proxy
                self._cond.wait(timeout=min(5.0, self._next_ready(now) + 0.01))

    def unmetered(self) -> Proxy:
        """Any proxy not benched, round robin (exchangeInfo, archive downloads)."""
        with self._cond:
            while True:
                if self._closed:
                    raise Stopped()
                now = self._clock()
                n = len(self.proxies)
                for i in range(n):
                    proxy = self.proxies[(self._rr + i) % n]
                    if proxy.bench_until <= now:
                        self._rr = (self._rr + i + 1) % n
                        return proxy
                wait = min(p.bench_until for p in self.proxies) - now
                self._cond.wait(timeout=min(5.0, max(0.01, wait)))

    def ok(self, proxy: Proxy) -> None:
        with self._cond:
            proxy.failures = 0

    def rate_limited(self, proxy: Proxy, retry_after: float, banned: bool) -> None:
        with self._cond:
            proxy.limited += 1
            proxy.bench_until = max(proxy.bench_until, self._clock() + retry_after)
            # Whatever Binance counted, treat this window as full.
            while len(proxy.window) < self.per_window:
                proxy.window.append(self._clock())
            self._cond.notify_all()
        log = logger.error if banned else logger.warning
        log("代理 %s 被币安%s，停用 %.0f 秒", proxy.url, "封禁 (418)" if banned else "限流 (429)", retry_after)

    def failed(self, proxy: Proxy, reason: str) -> None:
        with self._cond:
            proxy.errors += 1
            proxy.failures += 1
            backoff = min(MAX_BACKOFF_SECONDS, 2.0 ** min(proxy.failures, 9))
            if proxy.failures >= 3:
                proxy.bench_until = max(proxy.bench_until, self._clock() + backoff)
            self._cond.notify_all()
        if proxy.failures >= 3:
            logger.warning("代理 %s 连续失败 %s 次，停用 %.0f 秒: %s", proxy.url, proxy.failures, backoff, reason)

    def stats(self) -> str:
        with self._cond:
            now = self._clock()
            parts = []
            for proxy in self.proxies:
                self._trim(proxy, now)
                state = f"停用 {proxy.bench_until - now:.0f}s" if proxy.bench_until > now else "可用"
                parts.append(f"{proxy.url}[{state} 窗口 {len(proxy.window)}/{self.per_window} "
                             f"请求 {proxy.requests} 错误 {proxy.errors} 限流 {proxy.limited}]")
            return " ".join(parts)
