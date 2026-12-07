"""The live loop: walk every selected symbol, fetch what is new for each chosen metric, write."""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Callable, Optional

from binance_lsr.api import REST_HISTORY_MS, BinanceApi, BinanceError, SymbolGone
from binance_lsr.duckport_client import DuckportClient
from binance_lsr.metrics import Metric
from binance_lsr.proxy_pool import Stopped
from binance_lsr.rows import SLOT_MS, Row, assemble, ceil_slot, floor_slot, from_ms, to_ms, utcnow
from binance_lsr.symbols import PerpInfo, SymbolFilter, unmatched_tokens, usdt_perps

logger = logging.getLogger(__name__)

# A 5-minute point shows up 1-3 minutes after its label; start a cycle this far into a slot.
CYCLE_OFFSET_MS = 240_000
# A row missing one of the chosen metrics is held back this long, then written with NULL.
HOLD_MS = 3_600_000
# Symbols whose data stopped longer ago than this do not hold the watermark back.
STALE_MS = 2 * 3_600_000
WRITE_EVERY_ROWS = 50_000


class Collector:
    def __init__(self, client: DuckportClient, api: BinanceApi, metrics: tuple[Metric, ...],
                 symbol_filter: SymbolFilter, workers: int,
                 now_ms: Callable[[], int] = lambda: to_ms(utcnow())):
        self.client = client
        self.api = api
        self.metrics = metrics
        self.filter = symbol_filter
        self.workers = workers
        self.now_ms = now_ms
        self.cursors: dict[str, int] = {}
        self.symbols: dict[str, PerpInfo] = {}
        self._stop = threading.Event()
        self._warned_tokens = False

    def request_stop(self) -> None:
        self._stop.set()
        self.api.pool.close()

    def load_cursors(self) -> None:
        since = from_ms(floor_slot(self.now_ms() - REST_HISTORY_MS))
        latest = self.client.latest_per_symbol(since)
        self.cursors = {symbol: to_ms(last) + SLOT_MS for symbol, last in latest.items()}
        logger.info("从表里读到 %s 个合约最近 30 天的进度", len(self.cursors))

    def refresh_symbols(self) -> dict[str, PerpInfo]:
        try:
            perps = usdt_perps(self.api.exchange_info())
        except BinanceError as exc:
            logger.warning("exchangeInfo 拉取失败，沿用上一轮的合约列表（%s 个）: %s", len(self.symbols), exc)
            return self.symbols
        if not perps:
            logger.warning("exchangeInfo 里没有在交易的 USDT 永续，沿用上一轮的合约列表")
            return self.symbols
        if not self._warned_tokens:
            missing = unmatched_tokens(self.filter, perps.values())
            if missing:
                logger.warning("SYMBOL_TYPES 中这些项没有命中任何在交易的合约: %s", ", ".join(missing))
            self._warned_tokens = True
        self.symbols = {s: info for s, info in perps.items() if self.filter.matches(info)}
        return self.symbols

    def _collect(self, symbol: str, cursor: int, now: int) -> tuple[list[Row], int]:
        points = {m.name: self.api.ratio_range(m, symbol, cursor, now) for m in self.metrics}
        return assemble(symbol, self.metrics, points, cursor, now, HOLD_MS)

    def cycle(self) -> Optional[datetime]:
        """One pass over every selected symbol. Returns the watermark it wrote, if any."""
        started = time.monotonic()
        symbols = self.refresh_symbols()
        if not symbols:
            logger.error("没有要采集的合约（SYMBOL_TYPES=%s）", self.filter.describe())
            return None
        now = self.now_ms()
        floor = ceil_slot(now - REST_HISTORY_MS)
        buffer: list[Row] = []
        done: set[str] = set()
        failed = 0
        written = 0
        with ThreadPoolExecutor(self.workers, thread_name_prefix="lsr") as pool:
            futures = {
                pool.submit(self._collect, symbol, max(self.cursors.get(symbol, floor), floor), now): symbol
                for symbol in sorted(symbols)
            }
            for future in as_completed(futures):
                symbol = futures[future]
                try:
                    rows, cursor = future.result()
                except Stopped:
                    continue
                except SymbolGone:
                    logger.info("%s 已不在币安，本轮跳过", symbol)
                    continue
                except BinanceError as exc:
                    failed += 1
                    logger.warning("%s 本轮失败: %s", symbol, exc)
                    continue
                self.cursors[symbol] = cursor
                done.add(symbol)
                buffer.extend(rows)
                if len(buffer) >= WRITE_EVERY_ROWS and not self._stop.is_set():
                    written += self.client.write_rows(buffer)
                    buffer = []
        if self._stop.is_set():
            return None

        fresh = [self.cursors[s] - SLOT_MS for s in done if self.cursors[s] - SLOT_MS >= now - STALE_MS]
        duck_time = from_ms(min(fresh)) if fresh else None
        written += self.client.write_rows(buffer, duck_time=duck_time)
        stale = len(done) - len(fresh)
        logger.info(
            "本轮完成 %.0fs：合约 %s，成功 %s，失败 %s，超过 2 小时无新数据 %s，写入 %s 行，水位 %s；%s",
            time.monotonic() - started, len(symbols), len(done), failed, stale, written, duck_time,
            self.api.pool.stats(),
        )
        return duck_time

    def run(self) -> None:
        self.load_cursors()
        while not self._stop.is_set():
            began = self.now_ms()
            try:
                self.cycle()
            except Stopped:
                return
            except Exception:
                logger.exception("本轮异常，稍后重试")
                if self._stop.wait(30):
                    return
                continue
            nxt = floor_slot(began) + SLOT_MS + CYCLE_OFFSET_MS
            if began % SLOT_MS < CYCLE_OFFSET_MS:
                nxt -= SLOT_MS
            if self._stop.wait(max(0.0, (nxt - self.now_ms()) / 1000)):
                return
