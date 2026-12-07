"""Turn per-metric points into table rows."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from binance_lsr.metrics import ALL_METRICS, Metric

SLOT_MS = 300_000

Row = tuple  # (open_time, symbol, top_account, global_account, top_position)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def to_ms(dt: datetime) -> int:
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def from_ms(ms: int) -> datetime:
    return datetime(1970, 1, 1) + timedelta(milliseconds=ms)


def floor_slot(ms: int) -> int:
    return ms - ms % SLOT_MS


def ceil_slot(ms: int) -> int:
    return floor_slot(ms + SLOT_MS - 1)


def make_row(ts_ms: int, symbol: str, values: dict[str, Optional[float]]) -> Row:
    return (from_ms(ts_ms), symbol) + tuple(values.get(m.name) for m in ALL_METRICS)


def assemble(symbol: str, metrics: tuple[Metric, ...], points: dict[str, dict[int, Optional[float]]],
             cursor_ms: int, now_ms: int, hold_ms: int) -> tuple[list[Row], int, bool]:
    """Rows from `cursor_ms` on, the next cursor, and whether a row is still waiting.

    A row is written once every selected metric has its point; a row still missing one after
    `hold_ms` is written with NULL there. The table dedups on (open_time, symbol), so a row
    written short of a value can never get it later. The cursor is the first slot not written.
    """
    by_ts: dict[int, dict[str, Optional[float]]] = {}
    for name, series in points.items():
        for ts, value in series.items():
            ts = floor_slot(ts)
            if ts >= cursor_ms:
                by_ts.setdefault(ts, {}).setdefault(name, value)
    rows: list[Row] = []
    first_waiting = None
    for ts in sorted(by_ts):
        values = by_ts[ts]
        complete = all(m.name in values for m in metrics)
        if complete or ts <= now_ms - hold_ms:
            rows.append(make_row(ts, symbol, values))
        elif first_waiting is None:
            first_waiting = ts
    if first_waiting is not None:
        return rows, first_waiting, True
    if rows:
        return rows, to_ms(rows[-1][0]) + SLOT_MS, False
    return rows, cursor_ms, False
