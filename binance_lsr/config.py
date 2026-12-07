"""Environment-driven configuration for binance-long-short-ratio."""

from __future__ import annotations

import logging
import os
from datetime import date

from dotenv import load_dotenv

_env_file = os.getenv("INGESTOR_ENV_FILE", "config.env")
load_dotenv(_env_file, override=False)
load_dotenv("/opt/duckport/server.env", override=False)

from binance_lsr.metrics import parse_metrics  # noqa: E402
from binance_lsr.proxy_pool import parse_proxies  # noqa: E402
from binance_lsr.symbols import parse_symbol_types  # noqa: E402


def _derive_duckport_addr() -> str:
    raw = os.getenv("DUCKPORT_LISTEN_ADDR", "0.0.0.0:50051")
    host, _, port = raw.rpartition(":")
    host = "localhost" if host in ("0.0.0.0", "", "*") else host
    return f"{host}:{port}"


def _positive_int(name: str, default: str, upper: int | None = None) -> int:
    value = int(os.getenv(name, "") or default)
    if value <= 0 or (upper is not None and value > upper):
        raise ValueError(f"{name} 必须在 1..{upper or '∞'} 之间")
    return value


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


DUCKPORT_ADDR = _derive_duckport_addr()
DUCKPORT_SCHEMA = "data"
TABLE_NAME = "usdt_perp_long_short_ratio_5m"

METRICS = parse_metrics(os.getenv("METRICS", ""))
SYMBOL_FILTER = parse_symbol_types(os.getenv("SYMBOL_TYPES", ""))
PROXIES = parse_proxies(os.getenv("PROXY_URLS", "") or os.getenv("PROXY_URL", ""))
REQUESTS_PER_5M = _positive_int("REQUESTS_PER_5M", "800", 1000)
START_DATE = date.fromisoformat(os.getenv("START_DATE", "") or "2021-01-01")
WATERMARK_MAX_LAG_SECONDS = _positive_int("WATERMARK_MAX_LAG_SECONDS", "2400")
