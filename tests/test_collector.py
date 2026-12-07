from datetime import datetime

from binance_lsr.collector import HOLD_MS, Collector
from binance_lsr.metrics import ALL_METRICS, parse_metrics
from binance_lsr.rows import SLOT_MS, to_ms
from binance_lsr.symbols import parse_symbol_types
from fakes import FakeApi, perp

NOW = to_ms(datetime(2026, 12, 7, 9, 34))
T = [to_ms(datetime(2026, 12, 7, 9, 0)) + i * SLOT_MS for i in range(7)]  # 09:00 .. 09:30


def series(api, symbol, values, metrics=ALL_METRICS):
    for m in metrics:
        api.series[(m.endpoint, symbol)] = dict(values)


def make(db, api, metrics=ALL_METRICS, types="", now=NOW):
    c = Collector(db, api, metrics, parse_symbol_types(types), workers=4, now_ms=lambda: now)
    c.load_cursors()
    return c


def test_cycle_writes_filtered_symbols_and_watermark(db):
    api = FakeApi(perps=[perp("BTCUSDT"), perp("TSLAUSDT", "tradifi", "EQUITY"), perp("PEPEUSDT", sub=["Meme"])])
    for s in ("BTCUSDT", "TSLAUSDT", "PEPEUSDT"):
        series(api, s, [(t, 1.0) for t in T])
    c = make(db, api, types="crypto,-meme")
    assert c.cycle() == datetime(2026, 12, 7, 9, 30)
    assert {row[1] for row in db.rows()} == {"BTCUSDT"}
    assert len(db.rows()) == 7
    assert db.watermark()[1] == datetime(2026, 12, 7, 9, 30)
    assert {call[1] for call in api.calls} == {"BTCUSDT"}


def test_cursor_resumes_from_table_and_only_new_points_requested(db):
    db.write_rows([(datetime(2026, 12, 7, 9, 20), "BTCUSDT", 1.0, 1.0, 1.0)])
    api = FakeApi(perps=[perp("BTCUSDT")])
    series(api, "BTCUSDT", [(t, 2.0) for t in T])
    c = make(db, api)
    c.cycle()
    assert {call[2] for call in api.calls} == {T[5]}
    assert [row[0].minute for row in db.rows()] == [20, 25, 30]


def test_selected_metrics_only_requests_those_endpoints(db):
    api = FakeApi(perps=[perp("BTCUSDT")])
    metrics = parse_metrics("top_position")
    series(api, "BTCUSDT", [(t, 3.0) for t in T], metrics)
    c = make(db, api, metrics=metrics)
    c.cycle()
    assert {call[0] for call in api.calls} == {"topLongShortPositionRatio"}
    assert db.rows()[0][2:] == (None, None, 3.0)


def test_missing_metric_holds_row_and_watermark(db):
    api = FakeApi(perps=[perp("BTCUSDT"), perp("ETHUSDT")])
    series(api, "BTCUSDT", [(t, 1.0) for t in T])
    series(api, "ETHUSDT", [(t, 1.0) for t in T])
    del api.series[("topLongShortPositionRatio", "ETHUSDT")][T[6]]
    c = make(db, api)
    assert c.cycle() == datetime(2026, 12, 7, 9, 25)  # ETH 09:30 still waiting
    assert sum(1 for row in db.rows() if row[1] == "ETHUSDT") == 6
    c.now_ms = lambda: T[6] + HOLD_MS
    c.cycle()
    eth = [row for row in db.rows() if row[1] == "ETHUSDT"]
    assert eth[-1] == (datetime(2026, 12, 7, 9, 30), "ETHUSDT", 1.0, 1.0, None)


def test_thin_new_and_gone_symbols_do_not_block(db):
    api = FakeApi(perps=[perp("BTCUSDT"), perp("NEWUSDT"), perp("GONEUSDT"), perp("THINUSDT")])
    series(api, "BTCUSDT", [(t, 1.0) for t in T])
    series(api, "THINUSDT", [(T[0], 1.0), (T[3], 1.0)])  # skips points, last one 09:15
    api.gone.add("GONEUSDT")
    c = make(db, api)
    assert c.cycle() == datetime(2026, 12, 7, 9, 30)  # newest published slot at 09:34


def test_first_cycle_starts_30_days_back_at_most(db):
    api = FakeApi(perps=[perp("BTCUSDT")])
    c = make(db, api)
    c.cycle()
    start = min(call[2] for call in api.calls)
    assert NOW - start < 30 * 86_400_000
