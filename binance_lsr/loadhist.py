#!/usr/bin/env python3
"""Load history into data.usdt_perp_long_short_ratio_5m.

1. data.binance.vision daily `metrics` files from START_DATE (or, per symbol, from the day of
   its latest row) to yesterday, one day at a time across all symbols.
2. REST for holes inside the last 30 days (the archive misses a few points per day).
3. Move the watermark.

Only rows missing entirely are inserted; existing rows are never changed. Run through
`duckport loadhist <instance>`, which stops the live instance first.

    loadhist             load
    loadhist --dry-run   plan only, write nothing
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta

os.environ["TZ"] = "UTC"
time.tzset()

from binance_lsr import archive  # noqa: E402
from binance_lsr.api import PAGE_LIMIT, REST_HISTORY_MS, BinanceApi, BinanceError, SymbolGone  # noqa: E402
from binance_lsr.collector import STALE_MS  # noqa: E402
from binance_lsr.config import (  # noqa: E402
    DUCKPORT_ADDR,
    DUCKPORT_SCHEMA,
    METRICS,
    PROXIES,
    REQUESTS_PER_5M,
    START_DATE,
    SYMBOL_FILTER,
    setup_logging,
)
from binance_lsr.duckport_client import DuckportClient  # noqa: E402
from binance_lsr.proxy_pool import ProxyPool  # noqa: E402
from binance_lsr.rows import SLOT_MS, assemble, ceil_slot, from_ms, to_ms, utcnow  # noqa: E402
from binance_lsr.symbols import unknown_info, usdt_perps  # noqa: E402

logger = logging.getLogger(__name__)
DOWNLOAD_WORKERS = 32


def archive_plan(api, symbols, latest, start: date, end: date) -> dict[str, list[str]]:
    """day -> symbols that have a file that day and need it."""
    def days_of(symbol):
        first = start
        if symbol in latest:
            first = max(first, latest[symbol].date())
        lo, hi = first.isoformat(), end.isoformat()
        return symbol, [d for d in archive.list_days(api, symbol) if lo <= d <= hi]

    by_day: dict[str, list[str]] = {}
    with ThreadPoolExecutor(16) as ex:
        for symbol, days in ex.map(days_of, symbols):
            for day in days:
                by_day.setdefault(day, []).append(symbol)
    return dict(sorted(by_day.items()))


def load_archive(api, client, metrics, by_day) -> int:
    total = 0
    started = time.monotonic()

    def get(item):
        symbol, day = item
        raw = api.download(archive.file_url(symbol, day))
        return [] if raw is None else archive.parse_zip(raw, symbol, metrics)

    with ThreadPoolExecutor(DOWNLOAD_WORKERS) as ex:
        for n, (day, symbols) in enumerate(by_day.items(), 1):
            rows = [row for part in ex.map(get, [(s, day) for s in symbols]) for row in part]
            client.write_rows(rows)
            total += len(rows)
            if n % 20 == 0 or n == len(by_day):
                logger.info("归档 %s/%s 天，到 %s，本天 %s 个合约 %s 行，累计 %s 行，%.0fs",
                            n, len(by_day), day, len(symbols), len(rows), total, time.monotonic() - started)
    return total


def gap_windows(gaps, max_slots: int = PAGE_LIMIT):
    """Group holes per symbol into fetch windows of at most `max_slots` slots.
    Returns [(symbol, start_ms, end_ms, [(gap_start_ms, gap_end_ms), ...])]."""
    per_symbol: dict[str, list[tuple[int, int]]] = {}
    for symbol, first, last in gaps:
        a, b = to_ms(first), to_ms(last)
        while a <= b:  # split long holes
            piece_end = min(b, a + (max_slots - 1) * SLOT_MS)
            per_symbol.setdefault(symbol, []).append((a, piece_end))
            a = piece_end + SLOT_MS
    out = []
    for symbol, pieces in per_symbol.items():
        pieces.sort()
        cur: list[tuple[int, int]] = []
        for a, b in pieces:
            if cur and (b - cur[0][0]) // SLOT_MS + 1 > max_slots:
                out.append((symbol, cur[0][0], cur[-1][1], cur))
                cur = []
            cur.append((a, b))
        if cur:
            out.append((symbol, cur[0][0], cur[-1][1], cur))
    return out


def fill_gaps(api, client, metrics, windows, workers: int) -> int:
    def fetch(window):
        symbol, a, b, holes = window
        points = {m.name: api.ratio_range(m, symbol, a, b) for m in metrics}
        rows, _, _ = assemble(symbol, metrics, points, a, b, hold_ms=0)
        return [r for r in rows if any(x <= to_ms(r[0]) <= y for x, y in holes)]

    total, buffer, failed = 0, [], 0
    started = time.monotonic()
    with ThreadPoolExecutor(workers) as ex:
        futures = [ex.submit(fetch, w) for w in windows]
        for n, future in enumerate(futures, 1):
            try:
                buffer.extend(future.result())
            except SymbolGone:
                pass
            except BinanceError as exc:
                failed += 1
                logger.warning("补洞失败 %s: %s", windows[n - 1][0], exc)
            if len(buffer) >= 50_000:
                total += client.write_rows(buffer)
                buffer = []
            if n % 500 == 0:
                logger.info("补洞 %s/%s 个窗口，%.0fs，%s", n, len(windows), time.monotonic() - started,
                            api.pool.stats())
    total += client.write_rows(buffer)
    if failed:
        logger.warning("%s 个窗口补洞失败，重跑 loadhist 可再补", failed)
    return total


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Load long/short ratio history")
    parser.add_argument("--dry-run", action="store_true", help="plan only, write nothing")
    args = parser.parse_args(argv)
    setup_logging()

    pool = ProxyPool(PROXIES, REQUESTS_PER_5M)
    api = BinanceApi(pool)
    client = DuckportClient(addr=DUCKPORT_ADDR, schema=DUCKPORT_SCHEMA)
    try:
        client.ping()
    except Exception as exc:
        logger.error("Cannot reach duckport-rs at %s: %s", DUCKPORT_ADDR, exc)
        sys.exit(1)
    if not args.dry_run:
        client.init_schema()

    info = api.exchange_info()
    known = usdt_perps(info, trading_only=False)
    trading = {s for s, i in usdt_perps(info).items() if SYMBOL_FILTER.matches(i)}
    listed = [s for s in archive.list_symbols(api) if s.endswith("USDT") and "_" not in s]
    chosen = sorted(s for s in listed if SYMBOL_FILTER.matches(known.get(s) or unknown_info(s)))
    logger.info("指标 %s；合约过滤 %s：归档里 %s 个 USDT 永续，选中 %s 个；正在交易且选中 %s 个",
                ",".join(m.name for m in METRICS), SYMBOL_FILTER.describe(), len(listed), len(chosen), len(trading))

    latest = client.latest_per_symbol()
    end = date.today() - timedelta(days=1)
    by_day = archive_plan(api, chosen, latest, START_DATE, end)
    files = sum(len(v) for v in by_day.values())
    logger.info("归档计划：%s 天，%s 个文件（%s → %s）", len(by_day), files,
                next(iter(by_day), "-"), next(reversed(by_day), "-") if by_day else "-")
    if not args.dry_run and by_day:
        load_archive(api, client, METRICS, by_day)

    now = to_ms(utcnow())
    lo = max(ceil_slot(now - REST_HISTORY_MS), to_ms(datetime.combine(START_DATE, datetime.min.time())))
    wanted = set(chosen) | trading
    gaps = [g for g in client.gaps_since(from_ms(lo)) if g[0] in wanted]
    windows = gap_windows(gaps)
    slots = sum((to_ms(b) - to_ms(a)) // SLOT_MS + 1 for _, a, b in gaps)
    logger.info("最近 30 天的缺口：%s 处，%s 个时间点，%s 个请求窗口，约 %s 次请求（限额 %s 次/5 分钟）",
                len(gaps), slots, len(windows), len(windows) * len(METRICS), pool.capacity_per_window())
    if args.dry_run:
        logger.info("--dry-run：不写入")
        return
    if windows:
        filled = fill_gaps(api, client, METRICS, windows, workers=min(32, 4 * len(PROXIES)))
        logger.info("补洞写入 %s 行", filled)

    recent = client.latest_per_symbol(from_ms(lo))
    fresh = [to_ms(t) for s, t in recent.items() if s in trading and to_ms(t) >= now - STALE_MS]
    first = client.query(f"SELECT min(open_time) AS first FROM {client.target}")
    start_time = first[0]["first"] if first else None
    if fresh:
        client.write_rows([], duck_time=from_ms(min(fresh)), start_time=start_time)
        logger.info("水位推进到 %s", from_ms(min(fresh)))
    else:
        logger.info("最近 2 小时没有数据，水位不动；实例启动后会从各合约最新一行接着采")
    pool.close()
    client.close()


if __name__ == "__main__":
    main()
