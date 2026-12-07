"""A scripted Binance: per (endpoint, symbol) a dict of timestamp -> value."""

from binance_lsr.api import PAGE_LIMIT, BinanceApi, SymbolGone
from binance_lsr.proxy_pool import ProxyPool


class FakeApi(BinanceApi):
    def __init__(self, series=None, perps=None):
        super().__init__(ProxyPool(["direct"], 1000))
        self.series = series or {}
        self.perps = perps or []
        self.calls = []
        self.gone = set()

    def exchange_info(self):
        return {"symbols": [
            {"symbol": s, "quoteAsset": "USDT", "contractType": ct, "status": st,
             "underlyingType": ut, "underlyingSubType": sub}
            for s, ct, st, ut, sub in self.perps
        ]}

    def ratio_page(self, metric, symbol, start_ms, end_ms):
        self.calls.append((metric.endpoint, symbol, start_ms, end_ms))
        if symbol in self.gone:
            raise SymbolGone(symbol)
        data = self.series.get((metric.endpoint, symbol), {})
        pts = sorted((t, v) for t, v in data.items() if start_ms <= t <= end_ms)
        return pts[:PAGE_LIMIT]


def perp(symbol, kind="crypto", underlying="COIN", sub=(), status="TRADING"):
    ct = "PERPETUAL" if kind == "crypto" else "TRADIFI_PERPETUAL"
    return (symbol, ct, status, underlying, list(sub))
