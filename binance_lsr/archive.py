"""data.binance.vision daily `metrics` files (futures/um), one zip per symbol and day."""

from __future__ import annotations

import csv
import io
import re
import urllib.parse
import zipfile
from datetime import datetime

from binance_lsr.api import BinanceApi, BinanceError, to_float
from binance_lsr.metrics import Metric
from binance_lsr.rows import Row, floor_slot, make_row, to_ms

LIST_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
PREFIX = "data/futures/um/daily/metrics/"
FILE_URL = "https://data.binance.vision/" + PREFIX + "{s}/{s}-metrics-{d}.zip"
_DAY = re.compile(r"-metrics-(\d{4}-\d\d-\d\d)\.zip$")


def _list(api: BinanceApi, prefix: str, marker: str) -> str:
    url = f"{LIST_URL}?delimiter=/&prefix={urllib.parse.quote(prefix)}"
    if marker:
        url += f"&marker={urllib.parse.quote(marker)}"
    body = api.download(url)
    if body is None:
        raise BinanceError(f"列表 404: {url}")
    return body.decode("utf-8")


def list_symbols(api: BinanceApi) -> list[str]:
    found, marker = [], ""
    while True:
        text = _list(api, PREFIX, marker)
        found += re.findall(r"<Prefix>" + re.escape(PREFIX) + r"([^/<]+)/</Prefix>", text)
        if "<IsTruncated>true</IsTruncated>" not in text:
            return sorted(set(found))
        match = re.search(r"<NextMarker>([^<]+)</NextMarker>", text)
        if not match:
            raise BinanceError("vision 列表被截断但没有 NextMarker")
        marker = match.group(1)


def list_days(api: BinanceApi, symbol: str) -> list[str]:
    days, marker = set(), ""
    while True:
        text = _list(api, f"{PREFIX}{symbol}/", marker)
        keys = re.findall(r"<Key>([^<]+)</Key>", text)
        days.update(m.group(1) for m in (_DAY.search(k) for k in keys) if m)
        if "<IsTruncated>true</IsTruncated>" not in text or not keys:
            return sorted(days)
        marker = keys[-1]


def file_url(symbol: str, day: str) -> str:
    q = urllib.parse.quote(symbol)
    return FILE_URL.format(s=q, d=day)


def _ts(value: str) -> int:
    value = value.strip()
    if value.isdigit():
        return int(value)
    return to_ms(datetime.strptime(value[:19], "%Y-%m-%d %H:%M:%S"))


def parse_zip(raw: bytes, symbol: str, metrics: tuple[Metric, ...]) -> list[Row]:
    """Rows of one daily file: time floored to 5 minutes, first row per slot kept, unchosen
    metrics NULL, rows with none of the chosen metrics dropped."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        with archive.open(archive.namelist()[0]) as handle:
            lines = list(csv.reader(io.TextIOWrapper(handle, "utf-8")))
    if not lines:
        return []
    header = lines[0]
    if header and header[0] == "create_time":
        body = lines[1:]
    else:  # very old files have no header
        header = ["create_time", "symbol", "sum_open_interest", "sum_open_interest_value",
                  "count_toptrader_long_short_ratio", "sum_toptrader_long_short_ratio",
                  "count_long_short_ratio", "sum_taker_long_short_vol_ratio"]
        body = lines
    it = header.index("create_time")
    cols = {m.name: header.index(m.archive_column) for m in metrics if m.archive_column in header}
    seen: set[int] = set()
    rows = []
    for line in body:
        if len(line) <= it or not line[it]:
            continue
        ts = floor_slot(_ts(line[it]))
        if ts in seen:
            continue
        seen.add(ts)
        values = {name: to_float(line[i]) if i < len(line) else None for name, i in cols.items()}
        if all(v is None for v in values.values()):
            continue
        rows.append(make_row(ts, symbol, values))
    return rows
