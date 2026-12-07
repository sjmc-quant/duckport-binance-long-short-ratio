"""Binance REST (long/short ratios, exchangeInfo) and data.binance.vision downloads over the proxy pool."""

from __future__ import annotations

import json
import logging
import math
import time
import urllib.error
import urllib.parse
from typing import Optional

from binance_lsr.metrics import Metric
from binance_lsr.proxy_pool import ProxyPool

logger = logging.getLogger(__name__)

FAPI = "https://fapi.binance.com"
PAGE_LIMIT = 500
SLOT_MS = 300_000
# REST serves only the last 30 days; stay a little inside that.
REST_HISTORY_MS = 30 * 86_400_000 - 2 * SLOT_MS


class BinanceError(Exception):
    pass


class SymbolGone(BinanceError):
    """Binance does not know the symbol (any more)."""


def to_float(value) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


class BinanceApi:
    def __init__(self, pool: ProxyPool, tries: int = 6, timeout: float = 20.0):
        self.pool = pool
        self.tries = tries
        self.timeout = timeout
        self.now_ms = lambda: int(time.time() * 1000)

    def _open(self, url: str, metered: bool) -> Optional[bytes]:
        """Body of `url`, or None on 404. Retries on other proxies."""
        last = ""
        for _ in range(self.tries):
            proxy = self.pool.acquire() if metered else self.pool.unmetered()
            try:
                with proxy.opener.open(url, timeout=self.timeout) as response:
                    body = response.read()
                self.pool.ok(proxy)
                return body
            except urllib.error.HTTPError as exc:
                if exc.code in (418, 429):
                    retry = exc.headers.get("Retry-After") if exc.headers else None
                    default = 600.0 if exc.code == 418 else 60.0
                    self.pool.rate_limited(proxy, to_float(retry) or default, exc.code == 418)
                    last = f"HTTP {exc.code}"
                    continue
                if exc.code == 404:
                    self.pool.ok(proxy)
                    return None
                body = exc.read().decode("utf-8", "replace")[:300]
                if 400 <= exc.code < 500:
                    self.pool.ok(proxy)
                    try:
                        code = json.loads(body).get("code")
                    except (ValueError, AttributeError):
                        code = None
                    if code == -1121:
                        raise SymbolGone(body) from None
                    raise BinanceError(f"HTTP {exc.code} {body}") from None
                self.pool.failed(proxy, f"HTTP {exc.code}")
                last = f"HTTP {exc.code} {body}"
            except (OSError, ValueError) as exc:  # URLError, timeouts, resets
                self.pool.failed(proxy, repr(exc))
                last = repr(exc)
        raise BinanceError(f"{url} 重试 {self.tries} 次仍失败: {last}")

    def get_json(self, path: str, params: dict, metered: bool):
        url = f"{FAPI}{path}?{urllib.parse.urlencode(params)}"
        body = self._open(url, metered)
        if body is None:
            raise BinanceError(f"{path} 404")
        try:
            return json.loads(body)
        except ValueError as exc:
            raise BinanceError(f"{path} 返回的不是 JSON: {body[:200]!r}") from exc

    def download(self, url: str) -> Optional[bytes]:
        return self._open(url, metered=False)

    def exchange_info(self) -> dict:
        return self.get_json("/fapi/v1/exchangeInfo", {}, metered=False)

    def ratio_page(self, metric: Metric, symbol: str, start_ms: int, end_ms: int) -> list[tuple[int, Optional[float]]]:
        rows = self.get_json(f"/futures/data/{metric.endpoint}", {
            "symbol": symbol, "period": "5m", "limit": PAGE_LIMIT,
            "startTime": start_ms, "endTime": end_ms,
        }, metered=True)
        if not isinstance(rows, list):
            raise BinanceError(f"{metric.endpoint} {symbol}: {str(rows)[:200]}")
        return [(int(row["timestamp"]), to_float(row.get("longShortRatio"))) for row in rows]

    def ratio_range(self, metric: Metric, symbol: str, start_ms: int, end_ms: int) -> dict[int, Optional[float]]:
        """Every point in [start_ms, end_ms], paging forward. A start older than REST keeps
        (30 days, checked now rather than when the work was planned) is moved up to it."""
        earliest = self.now_ms() - REST_HISTORY_MS
        start_ms = max(start_ms, earliest - earliest % SLOT_MS + SLOT_MS)
        out: dict[int, Optional[float]] = {}
        while start_ms <= end_ms:
            page = self.ratio_page(metric, symbol, start_ms, end_ms)
            for ts, value in page:
                if start_ms <= ts <= end_ms:
                    out[ts] = value
            if len(page) < PAGE_LIMIT:
                break
            last = max(ts for ts, _ in page)
            if last < start_ms:
                break
            start_ms = last + 1
        return out
