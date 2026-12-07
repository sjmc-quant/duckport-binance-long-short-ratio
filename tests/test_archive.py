import io
import zipfile
from datetime import datetime

from binance_lsr.archive import parse_zip
from binance_lsr.metrics import ALL_METRICS, parse_metrics

HEADER = ("create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,"
          "sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n")


def zipped(text):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.csv", text)
    return buf.getvalue()


def test_parse_maps_columns_floors_and_dedups():
    raw = zipped(HEADER
                 + "2022-03-01 00:00:00,BTCUSDT,1,2,1.5,2.5,3.5,0.9\n"
                 + "2022-03-01 00:00:01,BTCUSDT,1,2,9,9,9,9\n"      # same slot: first kept
                 + "2022-03-01 00:06:12,BTCUSDT,1,2,\"\",\"\",1.06,\"\"\n"
                 + "2022-03-01 00:10:00,BTCUSDT,1,2,\"\",\"\",\"\",0.5\n")  # nothing we want
    rows = parse_zip(raw, "BTCUSDT", ALL_METRICS)
    assert rows == [
        (datetime(2022, 3, 1, 0, 0), "BTCUSDT", 1.5, 3.5, 2.5),
        (datetime(2022, 3, 1, 0, 5), "BTCUSDT", None, 1.06, None),
    ]


def test_parse_selected_metrics_only_and_ms_timestamps_without_header():
    ms = int(datetime(2021, 1, 1, 0, 5).timestamp() * 1000) - 0  # local tz free: TZ=UTC in tests
    raw = zipped(f"{ms},BTCUSDT,1,2,1.5,2.5,3.5,0.9\n")
    rows = parse_zip(raw, "BTCUSDT", parse_metrics("global_account"))
    assert len(rows) == 1 and rows[0][2:] == (None, 3.5, None)
