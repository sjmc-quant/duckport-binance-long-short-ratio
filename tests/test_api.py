import io
import json
import urllib.error

import pytest

from binance_lsr.api import BinanceApi, BinanceError, SymbolGone
from binance_lsr.metrics import BY_NAME
from binance_lsr.proxy_pool import ProxyPool


class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Opener:
    def __init__(self, script):
        self.script = list(script)
        self.urls = []

    def open(self, url, timeout=None):
        self.urls.append(url)
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return Resp(json.dumps(item).encode())


def http_error(code, body=b"", headers=None):
    return urllib.error.HTTPError("u", code, "x", headers or {}, io.BytesIO(body))


def make(scripts, per=100):
    pool = ProxyPool([f"http://p{i}:1" for i in range(len(scripts))], per)
    for proxy, script in zip(pool.proxies, scripts):
        proxy.opener = Opener(script)
    return pool, BinanceApi(pool, tries=4)


def test_429_moves_to_other_proxy_and_benches():
    page = [{"timestamp": 300_000, "longShortRatio": "1.5"}]
    pool, api = make([[http_error(429, headers={"Retry-After": "30"})], [page]])
    pool.proxies[1].window.append(pool._clock())  # make p0 the first pick
    got = api.ratio_page(BY_NAME["top_account"], "BTCUSDT", 0, 600_000)
    assert got == [(300_000, 1.5)]
    assert pool.proxies[0].bench_until > pool._clock() + 25
    assert "topLongShortAccountRatio" in pool.proxies[1].opener.urls[0]


def test_invalid_symbol_and_bad_request_not_retried():
    _, api = make([[http_error(400, b'{"code":-1121,"msg":"Invalid symbol."}')]])
    with pytest.raises(SymbolGone):
        api.ratio_page(BY_NAME["top_account"], "NOPEUSDT", 0, 1)
    _, api = make([[http_error(400, b'{"code":-1130,"msg":"bad startTime"}')]])
    with pytest.raises(BinanceError):
        api.ratio_page(BY_NAME["top_account"], "BTCUSDT", 0, 1)


def test_network_errors_retry_then_fail():
    _, api = make([[OSError("reset"), OSError("reset"), [], OSError("x")]])
    assert api.ratio_page(BY_NAME["top_account"], "BTCUSDT", 0, 1) == []
    _, api = make([[OSError("reset")] * 4])
    with pytest.raises(BinanceError):
        api.ratio_page(BY_NAME["top_account"], "BTCUSDT", 0, 1)


def test_ratio_range_pages_forward():
    first = [{"timestamp": i * 300_000, "longShortRatio": "1"} for i in range(500)]
    second = [{"timestamp": 500 * 300_000, "longShortRatio": "2"}]
    pool, api = make([[first, second]])
    api.now_ms = lambda: 600 * 300_000
    got = api.ratio_range(BY_NAME["top_position"], "BTCUSDT", 0, 600 * 300_000)
    assert len(got) == 501 and got[500 * 300_000] == 2.0
    assert f"startTime={499 * 300_000 + 1}" in pool.proxies[0].opener.urls[1]


def test_ratio_range_moves_start_inside_rest_history():
    pool, api = make([[[]]])
    api.now_ms = lambda: 40 * 86_400_000
    api.ratio_range(BY_NAME["top_position"], "BTCUSDT", 0, 40 * 86_400_000)
    url = pool.proxies[0].opener.urls[0]
    start = int(url.split("startTime=")[1].split("&")[0])
    assert 10 * 86_400_000 < start <= 10 * 86_400_000 + 2 * 300_000 + 300_000
