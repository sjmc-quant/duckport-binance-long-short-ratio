import pytest

from binance_lsr.metrics import ALL_METRICS, parse_metrics
from binance_lsr.proxy_pool import DIRECT, parse_proxies
from binance_lsr.symbols import PerpInfo, parse_symbol_types, unknown_info, unmatched_tokens, usdt_perps


def test_metrics_default_all_and_table_order():
    assert parse_metrics("") == ALL_METRICS
    chosen = parse_metrics("top_position, global_account_long_short_ratio")
    assert [m.name for m in chosen] == ["global_account", "top_position"]
    with pytest.raises(ValueError):
        parse_metrics("taker")


BTC = PerpInfo("BTCUSDT", "PERPETUAL", "COIN", ("Crypto", "Layer-1"))
PEPE = PerpInfo("1000PEPEUSDT", "PERPETUAL", "COIN", ("Crypto", "Meme"))
TSLA = PerpInfo("TSLAUSDT", "TRADIFI_PERPETUAL", "EQUITY", ("TradFi",))
GOLD = PerpInfo("XAUUSDT", "TRADIFI_PERPETUAL", "COMMODITY", ("TradFi",))


def pick(raw):
    f = parse_symbol_types(raw)
    return {i.symbol for i in (BTC, PEPE, TSLA, GOLD) if f.matches(i)}


def test_symbol_filter():
    assert pick("") == {"BTCUSDT", "1000PEPEUSDT", "TSLAUSDT", "XAUUSDT"}
    assert pick("crypto") == {"BTCUSDT", "1000PEPEUSDT"}
    assert pick("TRADIFI") == {"TSLAUSDT", "XAUUSDT"}
    assert pick("equity") == {"TSLAUSDT"}
    assert pick("crypto,-meme") == {"BTCUSDT"}
    assert pick("-tradifi") == {"BTCUSDT", "1000PEPEUSDT"}
    assert pick("commodity, btcusdt") == {"XAUUSDT", "BTCUSDT"}
    assert pick("!XAUUSDT, tradifi") == {"TSLAUSDT"}
    with pytest.raises(ValueError):
        parse_symbol_types("crypto;tradifi")


def test_unknown_symbol_is_crypto_coin():
    f = parse_symbol_types("crypto")
    assert f.matches(unknown_info("LUNAUSDT"))
    assert not parse_symbol_types("tradifi").matches(unknown_info("LUNAUSDT"))


def test_usdt_perps_and_unmatched():
    info = {"symbols": [
        {"symbol": "BTCUSDT", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING",
         "underlyingType": "COIN", "underlyingSubType": ["Layer-1"]},
        {"symbol": "BTCUSDC", "quoteAsset": "USDC", "contractType": "PERPETUAL", "status": "TRADING"},
        {"symbol": "BTCUSDT_261225", "quoteAsset": "USDT", "contractType": "CURRENT_QUARTER", "status": "TRADING"},
        {"symbol": "OLDUSDT", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "SETTLING",
         "underlyingType": "COIN"},
    ]}
    assert set(usdt_perps(info)) == {"BTCUSDT"}
    assert set(usdt_perps(info, trading_only=False)) == {"BTCUSDT", "OLDUSDT"}
    assert unmatched_tokens(parse_symbol_types("layer-1,memes,-tradfi"), usdt_perps(info).values()) == ["memes", "tradfi"]


def test_proxies():
    assert parse_proxies("") == (DIRECT,)
    assert parse_proxies("http://a:1, DIRECT ,http://a:1") == ("http://a:1", DIRECT)
    with pytest.raises(ValueError):
        parse_proxies("socks5://a:1")
