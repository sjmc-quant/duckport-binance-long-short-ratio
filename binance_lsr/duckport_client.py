"""Arrow Flight client for data.usdt_perp_long_short_ratio_5m."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from importlib import metadata
from typing import Optional

import pyarrow as pa
import pyarrow.flight as flight

from binance_lsr.config import TABLE_NAME, WATERMARK_MAX_LAG_SECONDS
from binance_lsr.metrics import VALUE_COLUMNS
from binance_lsr.rows import Row

logger = logging.getLogger(__name__)

_ZERO_ROW_MESSAGE = "never sent a data message"

COLUMN_TYPES = {"open_time": "TIMESTAMP", "symbol": "VARCHAR"} | {c: "DOUBLE" for c in VALUE_COLUMNS}
COLUMNS = tuple(COLUMN_TYPES)
COL_DEFS = ", ".join(
    f"{name} {kind}{' NOT NULL' if name in ('open_time', 'symbol') else ''}" for name, kind in COLUMN_TYPES.items()
)
ARROW_SCHEMA = pa.schema(
    [("open_time", pa.timestamp("us")), ("symbol", pa.string())] + [(c, pa.float64()) for c in VALUE_COLUMNS]
)
DEDUP_KEY = ("open_time", "symbol")
STAGING = f"_staging_{TABLE_NAME}"
CHUNK_ROWS = 200_000
_TS = "%Y-%m-%d %H:%M:%S"


def rows_to_arrow(rows: list[Row]) -> pa.Table:
    return pa.table([pa.array([row[i] for row in rows], type=ARROW_SCHEMA.field(i).type)
                     for i in range(len(COLUMNS))], schema=ARROW_SCHEMA)


def insert_sql(target: str, staging: str, lo: datetime, hi: datetime) -> str:
    """Insert staged rows whose (open_time, symbol) is not in the table yet."""
    key = ", ".join(DEDUP_KEY)
    on = " AND ".join(f"s.{col} = t.{col}" for col in DEDUP_KEY)
    return (
        f"INSERT INTO {target} "
        f"SELECT s.* FROM (SELECT DISTINCT ON ({key}) * FROM {staging} ORDER BY {key}) s "
        f"ANTI JOIN (SELECT {key} FROM {target} "
        f"WHERE open_time BETWEEN TIMESTAMP '{lo.strftime(_TS)}' AND TIMESTAMP '{hi.strftime(_TS)}') t "
        f"ON {on} ORDER BY s.open_time, s.symbol"
    )


class DuckportClient:
    WRITER = "binance-long-short-ratio"
    _KEEPALIVE_OPTIONS = [
        ("grpc.keepalive_time_ms", 30_000),
        ("grpc.keepalive_timeout_ms", 10_000),
        ("grpc.keepalive_permit_without_calls", 1),
        ("grpc.http2.max_pings_without_data", 0),
    ]

    def __init__(self, addr: str = "localhost:50051", schema: str = "data"):
        self.location = addr if addr.startswith("grpc") else f"grpc://{addr}"
        self.schema = schema
        self.target = f"{schema}.{TABLE_NAME}"
        self.ingestor = os.getenv("INGESTOR_NAME") or os.getenv("INGESTOR_EXEC") or self.WRITER
        self.max_lag_seconds = WATERMARK_MAX_LAG_SECONDS
        self.client = self._connect()
        logger.info("DuckportClient connected: %s, schema=%s", self.location, schema)

    @staticmethod
    def _sql_str(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    def _connect(self):
        return flight.FlightClient(self.location, generic_options=self._KEEPALIVE_OPTIONS)

    def _reconnect(self) -> None:
        self.close()
        self.client = self._connect()
        logger.warning("DuckportClient reconnected: %s", self.location)

    def close(self) -> None:
        try:
            self.client.close()
        except Exception:
            pass

    def _action(self, name: str, payload: dict) -> dict:
        action = flight.Action(name, json.dumps(payload).encode("utf-8"))
        try:
            results = list(self.client.do_action(action))
        except flight.FlightUnavailableError:
            self._reconnect()
            results = list(self.client.do_action(action))
        return json.loads(results[0].body.to_pybytes())

    def ping(self) -> dict:
        return self._action("duckport.ping", {})

    def execute(self, sql: str) -> dict:
        return self._action("duckport.execute", {"sql": sql})

    def execute_transaction(self, statements: list[str]) -> dict:
        return self._action("duckport.execute_transaction", {"statements": statements})

    def append(self, schema: str, table: str, data: pa.Table) -> dict:
        descriptor = flight.FlightDescriptor.for_path("duckport.append", schema, table)
        try:
            writer, reader = self.client.do_put(descriptor, data.schema)
        except flight.FlightUnavailableError:
            self._reconnect()
            writer, reader = self.client.do_put(descriptor, data.schema)
        writer.write_table(data)
        writer.done_writing()
        buf = reader.read()
        writer.close()
        return json.loads(bytes(buf))

    def query(self, sql: str) -> list[dict]:
        ticket = flight.Ticket(json.dumps({"type": "duckport.query", "sql": sql}).encode("utf-8"))
        try:
            try:
                reader = self.client.do_get(ticket)
            except flight.FlightUnavailableError:
                self._reconnect()
                reader = self.client.do_get(ticket)
            return reader.read_all().to_pylist()
        except flight.FlightInternalError as exc:
            if _ZERO_ROW_MESSAGE in str(exc):
                return []
            raise

    # ---- schema -------------------------------------------------------------

    def init_schema(self) -> None:
        s = self.schema
        self.execute_transaction(
            [
                f"CREATE TABLE IF NOT EXISTS {self.target} ({COL_DEFS})",
                f"CREATE TABLE IF NOT EXISTS {STAGING} ({COL_DEFS})",
                f"INSERT OR REPLACE INTO {s}.config_dict (key, value) "
                f"VALUES ('write_mode:{TABLE_NAME}', 'anti_join')",
                f"INSERT INTO {s}.watermark "
                f"(table_name, ingestor, max_lag_seconds, time_column, start_time, duck_time, updated_at) "
                f"VALUES ('{TABLE_NAME}', {self._sql_str(self.ingestor)}, {self.max_lag_seconds}, "
                f"'open_time', NULL, NULL, CURRENT_TIMESTAMP) "
                f"ON CONFLICT (table_name) DO UPDATE SET "
                f"ingestor = excluded.ingestor, max_lag_seconds = excluded.max_lag_seconds, "
                f"time_column = excluded.time_column",
            ]
        )
        logger.info("Schema '%s' initialised for %s", s, TABLE_NAME)
        try:
            self.execute_transaction([self._spec_sql()])
        except Exception as exc:
            logger.info("table spec not registered (duckport-server < 1.2.0?): %s",
                        str(exc).splitlines()[0][:200])

    def _spec_sql(self) -> str:
        try:
            version = metadata.version("binance-long-short-ratio")
        except metadata.PackageNotFoundError:
            version = ""

        def doc(value: object) -> str:
            return self._sql_str(json.dumps(value, ensure_ascii=True, sort_keys=True))

        def strings(values) -> str:
            return "[" + ", ".join(self._sql_str(item) for item in values) + "]::VARCHAR[]"

        checks = {"symbol": {"max_len": 40}}
        return (
            f"INSERT OR REPLACE INTO {self.schema}.table_specs (table_name, writer, writer_version, kind, "
            f"time_column, period_seconds, dedup_key, write_mode, columns, column_defaults, string_checks, "
            f"legacy_columns, updated_at) VALUES ('{TABLE_NAME}', {self._sql_str(self.ingestor)}, "
            f"{self._sql_str(version)}, 'append', 'open_time', 300, {strings(DEDUP_KEY)}, 'anti_join', "
            f"{doc(COLUMN_TYPES)}, {doc({})}, {doc(checks)}, {strings([])}, CURRENT_TIMESTAMP)"
        )

    # ---- reads --------------------------------------------------------------

    def latest_per_symbol(self, since: Optional[datetime] = None) -> dict[str, datetime]:
        where = f"WHERE open_time >= TIMESTAMP '{since.strftime(_TS)}' " if since else ""
        rows = self.query(f"SELECT symbol, max(open_time) AS last FROM {self.target} {where}GROUP BY symbol")
        return {row["symbol"]: row["last"] for row in rows}

    def gaps_since(self, lo: datetime) -> list[tuple[str, datetime, datetime]]:
        """(symbol, first missing slot, last missing slot) for holes at or after `lo`, before each
        symbol's latest row. A symbol whose first row comes after `lo` has a hole from `lo`."""
        lo_s = lo.strftime(_TS)
        rows = self.query(
            f"SELECT symbol, prev, open_time AS next FROM ("
            f"SELECT symbol, open_time, lag(open_time) OVER (PARTITION BY symbol ORDER BY open_time) AS prev "
            f"FROM {self.target} WHERE open_time >= TIMESTAMP '{lo_s}') "
            f"WHERE (prev IS NULL AND open_time > TIMESTAMP '{lo_s}') "
            f"OR open_time - prev > INTERVAL 5 MINUTE ORDER BY symbol, open_time"
        )
        slot = timedelta(minutes=5)
        return [
            (row["symbol"], lo if row["prev"] is None else row["prev"] + slot, row["next"] - slot)
            for row in rows
        ]

    # ---- writes -------------------------------------------------------------

    def _watermark_sql(self, duck_time: datetime, start_time: Optional[datetime]) -> str:
        # duck_time only moves forward; start_time only moves back.
        start = f"TIMESTAMP '{start_time.strftime(_TS)}'" if start_time else "NULL"
        return (
            f"INSERT INTO {self.schema}.watermark "
            f"(table_name, ingestor, max_lag_seconds, time_column, start_time, duck_time, updated_at) "
            f"VALUES ('{TABLE_NAME}', {self._sql_str(self.ingestor)}, {self.max_lag_seconds}, "
            f"'open_time', {start}, TIMESTAMP '{duck_time.strftime(_TS)}', CURRENT_TIMESTAMP) "
            f"ON CONFLICT (table_name) DO UPDATE SET "
            f"ingestor = excluded.ingestor, max_lag_seconds = excluded.max_lag_seconds, "
            f"start_time = coalesce(least(watermark.start_time, excluded.start_time), "
            f"watermark.start_time, excluded.start_time), "
            f"duck_time = greatest(coalesce(watermark.duck_time, excluded.duck_time), excluded.duck_time), "
            f"updated_at = excluded.updated_at"
        )

    def write_rows(self, rows: list[Row], duck_time: Optional[datetime] = None,
                   start_time: Optional[datetime] = None) -> int:
        """Merge rows (any order) in 200k-row chunks sorted by time; the watermark goes with the
        last chunk. Returns the number of staged rows."""
        rows = sorted(rows, key=lambda row: (row[0], row[1]))
        chunks = [rows[i:i + CHUNK_ROWS] for i in range(0, len(rows), CHUNK_ROWS)] or [[]]
        for n, chunk in enumerate(chunks):
            statements = []
            if chunk:
                self.execute(f"TRUNCATE {STAGING}")
                self.append("main", STAGING, rows_to_arrow(chunk))
                statements.append(insert_sql(self.target, STAGING, chunk[0][0], chunk[-1][0]))
            if n == len(chunks) - 1 and duck_time is not None:
                statements.append(self._watermark_sql(duck_time, start_time))
            if chunk:
                statements.append(f"TRUNCATE {STAGING}")
            if statements:
                self.execute_transaction(statements)
        return len(rows)
