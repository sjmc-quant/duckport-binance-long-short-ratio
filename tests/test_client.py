from datetime import datetime

from binance_lsr import duckport_client


def r(minute, symbol="BTCUSDT", v=1.0, day=7):
    return (datetime(2026, 12, day, 9, minute), symbol, v, v, v)


def test_table_has_no_key_and_write_dedups(db):
    assert db.query("SELECT count(*) n FROM duckdb_constraints() WHERE table_name = "
                    "'usdt_perp_long_short_ratio_5m' AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')")[0]["n"] == 0
    db.write_rows([r(5), r(0), r(0, v=9.0)])
    db.write_rows([r(0, v=7.0), r(10)])
    assert db.rows() == [r(0), r(5), r(10)]


def test_chunks_and_watermark(db, monkeypatch):
    monkeypatch.setattr(duckport_client, "CHUNK_ROWS", 2)
    db.write_rows([r(m) for m in (0, 5, 10, 15, 20)], duck_time=datetime(2026, 12, 7, 9, 20),
                  start_time=datetime(2021, 1, 1))
    assert len(db.rows()) == 5
    db.write_rows([], duck_time=datetime(2026, 12, 7, 9, 0), start_time=datetime(2022, 1, 1))
    assert db.watermark() == (datetime(2021, 1, 1), datetime(2026, 12, 7, 9, 20))


def test_latest_and_gaps(db):
    db.write_rows([r(0), r(5), r(20), r(25), r(15, "ETHUSDT"), r(20, "ETHUSDT"), r(0, "OLDUSDT", day=1)])
    assert db.latest_per_symbol(datetime(2026, 12, 7)) == {
        "BTCUSDT": datetime(2026, 12, 7, 9, 25), "ETHUSDT": datetime(2026, 12, 7, 9, 20)}
    gaps = db.gaps_since(datetime(2026, 12, 7, 9, 0))
    assert gaps == [
        ("BTCUSDT", datetime(2026, 12, 7, 9, 10), datetime(2026, 12, 7, 9, 15)),
        ("ETHUSDT", datetime(2026, 12, 7, 9, 0), datetime(2026, 12, 7, 9, 10)),
    ]
