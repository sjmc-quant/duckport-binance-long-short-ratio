from datetime import date, datetime

from binance_lsr import archive, loadhist
from binance_lsr.metrics import ALL_METRICS
from binance_lsr.rows import SLOT_MS, to_ms
from fakes import FakeApi


def test_gap_windows_split_and_merge():
    d = lambda h, m: datetime(2026, 12, 1, h, m)
    gaps = [("A", d(0, 0), d(0, 10)), ("A", d(1, 0), d(1, 0)), ("B", d(0, 0), d(0, 0))]
    w = loadhist.gap_windows(gaps, max_slots=20)
    assert [(s, a, b, len(h)) for s, a, b, h in w] == [
        ("A", to_ms(d(0, 0)), to_ms(d(1, 0)), 2), ("B", to_ms(d(0, 0)), to_ms(d(0, 0)), 1)]
    long = loadhist.gap_windows([("A", d(0, 0), d(3, 0))], max_slots=10)
    assert len(long) == 4 and all((b - a) // SLOT_MS + 1 <= 10 for _, a, b, _ in long)


def test_archive_plan_resumes_per_symbol(monkeypatch):
    days = {"BTCUSDT": ["2021-01-01", "2021-01-02", "2021-01-03"], "ETHUSDT": ["2021-12-01"]}
    monkeypatch.setattr(archive, "list_days", lambda api, s: days[s])
    plan = loadhist.archive_plan(None, ["BTCUSDT", "ETHUSDT"], {"BTCUSDT": datetime(2021, 1, 2, 23, 55)},
                                 date(2021, 1, 1), date(2021, 12, 31))
    assert plan == {"2021-01-02": ["BTCUSDT"], "2021-01-03": ["BTCUSDT"], "2021-12-01": ["ETHUSDT"]}


def test_fill_gaps_inserts_only_missing_slots(db):
    t = [datetime(2026, 12, 1, 0, 5 * i) for i in range(4)]
    db.write_rows([(t[0], "A", 1.0, 1.0, 1.0), (t[3], "A", 1.0, 1.0, 1.0)])
    api = FakeApi()
    for m in ALL_METRICS:
        api.series[(m.endpoint, "A")] = {to_ms(x): 2.0 for x in t}
    windows = loadhist.gap_windows(db.gaps_since(t[0]))
    assert loadhist.fill_gaps(api, db, ALL_METRICS, windows, workers=2) == 2
    assert [row[2] for row in db.rows()] == [1.0, 2.0, 2.0, 1.0]
