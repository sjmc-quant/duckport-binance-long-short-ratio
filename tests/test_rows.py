from datetime import datetime

from binance_lsr.metrics import ALL_METRICS, parse_metrics
from binance_lsr.rows import SLOT_MS, assemble, to_ms

T0 = to_ms(datetime(2026, 12, 7, 9, 0))
HOUR = 3_600_000


def pts(*items):
    return dict(items)


def test_complete_rows_written_and_cursor_moves():
    points = {"top_account": pts((T0, 1.0), (T0 + SLOT_MS, 1.1)),
              "global_account": pts((T0, 2.0), (T0 + SLOT_MS, 2.1)),
              "top_position": pts((T0, 3.0), (T0 + SLOT_MS, 3.1))}
    rows, cursor, waiting = assemble("BTCUSDT", ALL_METRICS, points, T0, T0 + 10 * SLOT_MS, HOUR)
    assert rows == [(datetime(2026, 12, 7, 9, 0), "BTCUSDT", 1.0, 2.0, 3.0),
                    (datetime(2026, 12, 7, 9, 5), "BTCUSDT", 1.1, 2.1, 3.1)]
    assert cursor == T0 + 2 * SLOT_MS and not waiting


def test_incomplete_row_waits_then_goes_with_null():
    points = {"top_account": pts((T0, 1.0), (T0 + SLOT_MS, 1.1)),
              "global_account": pts((T0, 2.0), (T0 + SLOT_MS, 2.1)),
              "top_position": pts((T0 + SLOT_MS, 3.1))}
    rows, cursor, waiting = assemble("X", ALL_METRICS, points, T0, T0 + 4 * SLOT_MS, HOUR)
    assert [r[0].minute for r in rows] == [5]
    assert cursor == T0 and waiting  # come back for 09:00
    rows, cursor, waiting = assemble("X", ALL_METRICS, points, T0, T0 + HOUR + SLOT_MS, HOUR)
    assert rows[0] == (datetime(2026, 12, 7, 9, 0), "X", 1.0, 2.0, None)
    assert cursor == T0 + 2 * SLOT_MS


def test_unselected_metrics_are_null_and_not_waited_for():
    metrics = parse_metrics("top_position")
    rows, cursor, waiting = assemble("X", metrics, {"top_position": pts((T0, 3.0))}, T0, T0 + SLOT_MS, HOUR)
    assert rows == [(datetime(2026, 12, 7, 9, 0), "X", None, None, 3.0)]
    assert cursor == T0 + SLOT_MS


def test_nothing_new_keeps_cursor_and_old_points_ignored():
    rows, cursor, waiting = assemble("X", ALL_METRICS, {"top_account": pts((T0 - SLOT_MS, 1.0))}, T0, T0 + HOUR * 2, HOUR)
    assert rows == [] and cursor == T0
