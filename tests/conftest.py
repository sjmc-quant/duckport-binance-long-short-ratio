"""An in-process DuckDB standing in for duckport-server, so the real SQL runs in tests."""

import os

os.environ.setdefault("INGESTOR_ENV_FILE", "/nonexistent/config.env")

import duckdb
import pytest

from binance_lsr.duckport_client import DuckportClient


class LocalDuckport(DuckportClient):
    def __init__(self):
        self.schema = "data"
        self.target = "data.usdt_perp_long_short_ratio_5m"
        self.ingestor = "test"
        self.max_lag_seconds = 2400
        self.con = duckdb.connect(":memory:")
        self.con.execute("CREATE SCHEMA data")
        self.con.execute("CREATE TABLE data.config_dict (key VARCHAR PRIMARY KEY, value VARCHAR)")
        self.con.execute(
            "CREATE TABLE data.watermark (table_name VARCHAR PRIMARY KEY, ingestor VARCHAR, "
            "max_lag_seconds INTEGER, time_column VARCHAR NOT NULL, start_time TIMESTAMP, "
            "duck_time TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
        )
        self.writes = 0

    def close(self):
        self.con.close()

    def ping(self):
        return {"ok": True}

    def execute(self, sql):
        self.con.execute(sql)
        return {}

    def execute_transaction(self, statements):
        self.con.execute("BEGIN")
        try:
            for statement in statements:
                self.con.execute(statement)
        except Exception:
            self.con.execute("ROLLBACK")
            raise
        self.con.execute("COMMIT")
        self.writes += 1
        return {}

    def append(self, schema, table, data):
        self.con.register("_incoming", data)
        self.con.execute(f"INSERT INTO {schema}.{table} SELECT * FROM _incoming")
        self.con.unregister("_incoming")
        return {}

    def query(self, sql):
        return self.con.execute(sql).to_arrow_table().to_pylist()

    # test helpers
    def rows(self):
        return [tuple(r.values()) for r in self.query(f"SELECT * FROM {self.target} ORDER BY open_time, symbol")]

    def watermark(self):
        rows = self.query("SELECT start_time, duck_time FROM data.watermark "
                          "WHERE table_name = 'usdt_perp_long_short_ratio_5m'")
        return (rows[0]["start_time"], rows[0]["duck_time"]) if rows else None


@pytest.fixture
def db():
    client = LocalDuckport()
    client.init_schema()
    yield client
    client.close()
