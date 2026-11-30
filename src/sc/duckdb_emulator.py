"""Run the Snowflake warehouse SQL (snowflake/dwh/*.sql) in DuckDB, against the Spark batch output.

Purpose: verify the warehouse *logic* (MERGE upserts, idempotency, validation queries, views) without a Snowflake
account.  The SQL is transpiled from the Snowflake dialect with sqlglot.  NOT a substitute for Snowflake itself:
PUT/COPY, constraint semantics (informational in Snowflake) and Snowflake-specific functions are not exercised.
"""
from __future__ import annotations

import glob
import os
import re
from typing import Dict, List, Optional

import duckdb
import sqlglot
from sqlglot import exp

from src.sc import dwh_model as M
from src.sc import snowflake_loader as L

DB, WH = "SC_EMU", "SC_WH"


def to_duckdb(sql: str) -> str:
    """Snowflake -> DuckDB: drop the database qualifier, informational FK constraints and the COMMENT clause."""
    sql = re.sub(r",\s*CONSTRAINT FK_\w+ FOREIGN KEY \([^)]*\) REFERENCES [^\s(]+\([^)]*\)", "", sql)
    sql = re.sub(r"\s*COMMENT = '[^']*'", "", sql)
    tree = sqlglot.parse_one(sql, read="snowflake")
    for t in tree.find_all(exp.Table):
        t.set("catalog", None)
    return tree.sql(dialect="duckdb")


class DuckWarehouse:
    def __init__(self, path: str = ":memory:", sql_dir: str = L.SQL_DIR):
        self.con, self.sql_dir = duckdb.connect(path), sql_dir
        self.con.execute("CREATE SCHEMA IF NOT EXISTS STAGING; CREATE SCHEMA IF NOT EXISTS DWH")
        for fn in ("01_ddl_staging.sql", "02_ddl_dwh.sql"):
            for _, sql in self._stmts(fn):
                self.con.execute(to_duckdb(sql))

    def _stmts(self, fn):
        return L.load_sql(fn, DB, WH, self.sql_dir)

    execute = property(lambda self: self.con.execute)

    def stage(self, export_dir: str, batch_id: str) -> Dict[str, int]:
        rows = {}
        for t in M.LOAD_ORDER:
            self.con.execute(f"DELETE FROM STAGING.STG_{t}")
            g = os.path.join(export_dir, batch_id, t, "*.parquet")
            self.con.execute(f"INSERT INTO STAGING.STG_{t} SELECT * FROM read_parquet('{g}')")
            rows[t] = self.con.execute(f"SELECT COUNT(*) FROM STAGING.STG_{t}").fetchone()[0]
        return rows

    def merge(self) -> None:
        for _, sql in self._stmts("03_merge.sql"):
            self.con.execute(to_duckdb(sql))

    def violations(self) -> Dict[str, int]:
        return {n: self.con.execute(to_duckdb(sql)).fetchone()[0] for n, sql in self._stmts("04_validation.sql")}

    def create_views(self) -> None:
        for _, sql in self._stmts("05_views.sql"):
            self.con.execute(to_duckdb(sql))

    def count(self, table: str) -> int:
        return self.con.execute(f"SELECT COUNT(*) FROM DWH.{table}").fetchone()[0]
