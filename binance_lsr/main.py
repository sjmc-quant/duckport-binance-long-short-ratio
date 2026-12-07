#!/usr/bin/env python3
import logging
import os
import signal
import sys
import threading
import time

os.environ["TZ"] = "UTC"
time.tzset()

from binance_lsr.api import BinanceApi  # noqa: E402
from binance_lsr.collector import Collector  # noqa: E402
from binance_lsr.config import (  # noqa: E402
    DUCKPORT_ADDR,
    DUCKPORT_SCHEMA,
    METRICS,
    PROXIES,
    REQUESTS_PER_5M,
    SYMBOL_FILTER,
    setup_logging,
)
from binance_lsr.duckport_client import DuckportClient  # noqa: E402
from binance_lsr.proxy_pool import ProxyPool  # noqa: E402


def main() -> None:
    setup_logging()
    logger = logging.getLogger(__name__)
    pool = ProxyPool(PROXIES, REQUESTS_PER_5M)
    logger.info(
        "binance-long-short-ratio starting metrics=%s symbols=%s proxies=%s budget=%s/5m per proxy",
        ",".join(m.name for m in METRICS), SYMBOL_FILTER.describe(), ",".join(PROXIES), REQUESTS_PER_5M,
    )

    client = DuckportClient(addr=DUCKPORT_ADDR, schema=DUCKPORT_SCHEMA)
    collector = Collector(client, BinanceApi(pool), METRICS, SYMBOL_FILTER,
                          workers=min(32, 4 * len(PROXIES)))

    def signal_handler(signum, frame):
        logger.info("Received exit signal, shutting down...")
        collector.request_stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        info = client.ping()
    except Exception as exc:
        logger.error("Cannot reach duckport-rs at %s: %s", DUCKPORT_ADDR, exc)
        client.close()
        sys.exit(1)
    logger.info("duckport-rs server: %s", info)
    client.init_schema()

    crashed = []

    def run():
        try:
            collector.run()
        except Exception:
            logger.exception("采集线程退出")
            crashed.append(True)

    thread = threading.Thread(target=run, name="collector", daemon=True)
    thread.start()
    while thread.is_alive():
        thread.join(timeout=1)
    client.close()
    if crashed:
        sys.exit(1)  # systemd restarts the instance


if __name__ == "__main__":
    main()
