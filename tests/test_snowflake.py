"""Snowflake layer tests (no Snowflake account available in CI):

* the committed SQL is in sync with the model registry and parses with sqlglot's *Snowflake* dialect;
* the MERGE / validation / view logic is EXECUTED in DuckDB (SQL transpiled from Snowflake) against the real Spark
  output - this verifies the warehouse logic (idempotency, change detection, FK/PK checks) but not Snowflake-specific
  behaviour (PUT/COPY, constraints are informational in Snowflake);
* the loader's control flow (order of steps, transaction, abort-before-watermark) runs against a fake connection.
"""
import glob
import json
import os
import re
import subprocess
import sys

import duckdb
import pandas as pd
import pytest
import sqlglot
from sqlglot import exp

from src.sc import dwh_model as M
from src.sc import snowflake_loader as L
from tests.test_dwh_batch import FULL, INCR, dwh, expected_items, manifest, table  # noqa: F401

DB, WH = "SC_TEST", "SC_WH"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = ["00_setup.sql", "01_ddl_staging.sql", "02_ddl_dwh.sql", "03_merge.sql", "04_validation.sql", "05_views.sql"]


def test_committed_sql_is_up_to_date():
    r = subprocess.run([sys.executable, "scripts/gen_snowflake_sql.py", "--check"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


@pytest.mark.parametrize("fn", FILES)
def test_every_statement_parses_as_snowflake(fn):
    stmts = L.load_sql(fn, DB, WH)
    assert stmts
    for name, sql in stmts:
        sqlglot.parse_one(sql, read="snowflake", error_level=sqlglot.ErrorLevel.RAISE)


def test_ddl_declares_every_pk_and_fk_of_the_model():
    ddl = open(os.path.join(ROOT, "snowflake/dwh/02_ddl_dwh.sql")).read()
    for t in M.TABLES.values():
        assert f"CONSTRAINT PK_{t.name} PRIMARY KEY ({', '.join(t.pk)})" in ddl
        for col, parent, pcol in t.fks:
            assert f"CONSTRAINT FK_{t.name}_{col} FOREIGN KEY ({col}) REFERENCES ${{DB}}.DWH.{parent}({pcol})" in ddl


# ------------------------------------------------------------------------------ execute the logic in DuckDB
from src.sc.duckdb_emulator import DuckWarehouse, to_duckdb as duck  # noqa: E402


@pytest.fixture()
def wh(dwh):  # noqa: F811
    """DuckDB-backed warehouse running the real snowflake/dwh/*.sql (see src/sc/duckdb_emulator.py)."""
    w = DuckWarehouse()
    stage_ = w.stage
    w.stage = lambda batch, tamper=None: (stage_(dwh["export"], batch), tamper(w.con) if tamper else None)[0]  # type: ignore
    return w


def count(con, t):
    return con.count(t)


def test_full_load_then_validation_is_clean(wh, dwh):  # noqa: F811
    wh.stage(FULL); wh.merge()
    for t in M.LOAD_ORDER:
        assert count(wh, t) == manifest(dwh, FULL)["rows"][t], t
    v = wh.violations()
    assert len(v) > 30 and all(x == 0 for x in v.values()), {k: x for k, x in v.items() if x}


def test_merge_is_idempotent_and_incremental_batch_changes_nothing_twice(wh, dwh):  # noqa: F811
    wh.stage(FULL); wh.merge()
    before = {t: count(wh, t) for t in M.LOAD_ORDER}
    wh.stage(FULL); wh.merge()                                   # same batch again
    wh.stage(INCR); wh.merge()                                   # overlapping incremental slice
    assert {t: count(wh, t) for t in M.LOAD_ORDER} == before     # no duplicates created
    for t in M.LOAD_ORDER:                                       # and nothing was rewritten (hash unchanged)
        if "ROW_HASH" in M.TABLES[t].col_names:
            assert wh.execute(f"SELECT COUNT(*) FROM DWH.{t} WHERE UPDATED_AT IS NOT NULL").fetchone()[0] == 0, t
    assert all(x == 0 for x in wh.violations().values())


def test_changed_rows_are_updated_and_new_rows_inserted(wh, dwh):  # noqa: F811
    wh.stage(FULL); wh.merge()
    n = count(wh, "FACT_SHIPMENTS")
    picked = []

    def tamper(con):   # an order whose value changed upstream (new ROW_HASH) + a brand-new order
        key = con.execute("SELECT SHIPMENT_KEY FROM STAGING.STG_FACT_SHIPMENTS ORDER BY SHIPMENT_KEY LIMIT 1").fetchone()[0]
        picked.append(key)
        con.execute(f"UPDATE STAGING.STG_FACT_SHIPMENTS SET ROW_HASH = 'changed', ORDER_TOTAL = 999.99 WHERE SHIPMENT_KEY = {key}")
        con.execute("INSERT INTO STAGING.STG_FACT_SHIPMENTS SELECT * REPLACE (-42 AS SHIPMENT_KEY, 'new_order' AS ORDER_ID) "
                    "FROM STAGING.STG_FACT_SHIPMENTS LIMIT 1")

    wh.stage(INCR, tamper)
    wh.merge()
    key = picked[0]
    assert count(wh, "FACT_SHIPMENTS") == n + 1
    total, touched = wh.execute(f"SELECT ORDER_TOTAL, UPDATED_AT IS NOT NULL FROM DWH.FACT_SHIPMENTS WHERE SHIPMENT_KEY = {key}").fetchone()
    assert float(total) == pytest.approx(999.99) and touched
    assert wh.execute("SELECT COUNT(*) FROM DWH.FACT_SHIPMENTS WHERE UPDATED_AT IS NOT NULL").fetchone()[0] == 1   # only that row
    assert wh.execute("SELECT COUNT(*) FROM DWH.FACT_SHIPMENTS WHERE ORDER_ID = 'new_order'").fetchone()[0] == 1
    assert wh.execute("SELECT COUNT(*) FROM DWH.FACT_ORDER_ITEMS WHERE UPDATED_AT IS NOT NULL").fetchone()[0] == 0  # untouched tables stay untouched


def test_validation_sql_detects_broken_warehouse(wh, dwh):  # noqa: F811
    wh.stage(FULL); wh.merge()
    wh.execute("UPDATE DWH.FACT_ORDER_ITEMS SET PRODUCT_KEY = 424242 WHERE ORDER_ITEM_ID = 1")
    wh.execute("DELETE FROM DWH.FACT_PAYMENTS WHERE PAYMENT_SEQUENTIAL = 1")
    bad = {k for k, x in wh.violations().items() if x}
    assert "FK FACT_ORDER_ITEMS.PRODUCT_KEY -> DIM_PRODUCT" in bad
    assert "staging == warehouse FACT_PAYMENTS" in bad


def test_views_and_kpis_match_independent_calculation(wh, dwh):  # noqa: F811
    wh.stage(FULL); wh.merge()
    for _, sql in L.load_sql("05_views.sql", DB, WH):
        wh.execute(duck(sql))
    assert wh.execute("SELECT COUNT(*) FROM DWH.VW_SALES").fetchone()[0] == count(wh, "FACT_ORDER_ITEMS")     # joins lose no rows
    assert wh.execute("SELECT COUNT(*) FROM DWH.VW_DELIVERY_PERFORMANCE").fetchone()[0] == count(wh, "FACT_SHIPMENTS")
    revenue = float(wh.execute("SELECT SUM(PRICE) FROM DWH.VW_SALES").fetchone()[0])
    assert revenue == pytest.approx(expected_items(dwh).price.sum(), abs=0.01)
    top = wh.execute("SELECT CATEGORY, SUM(PRICE) r FROM DWH.VW_SALES GROUP BY 1 ORDER BY r DESC LIMIT 1").fetchone()
    assert top[0] and top[1] > 0
    late = wh.execute("SELECT SUM(IS_LATE)*1.0/NULLIF(SUM(IS_DELIVERED),0) FROM DWH.VW_DELIVERY_PERFORMANCE").fetchone()[0]
    assert 0 < float(late) < 0.5


# ------------------------------------------------------------------------------ loader control flow
class FakeCursor:
    def __init__(self, conn): self.conn = conn; self.rows = []
    def execute(self, sql, params=None):
        self.conn.log.append(sql)
        self.rows = [(0,)]
        m = re.search(r"SELECT COUNT\(\*\) FROM \S+\.STAGING\.STG_(\w+)$", sql.strip())
        if m:
            self.rows = [(self.conn.rows.get(m.group(1), 0),)]
        if self.conn.fail_on and self.conn.fail_on in sql:
            if self.conn.fail_mode == "raise":
                raise RuntimeError("boom")
            self.rows = [(7,)]
    def fetchall(self): return self.rows
    def close(self): pass


class FakeConn:
    def __init__(self, rows, fail_on=None, fail_mode="raise"):
        self.log, self.rows, self.fail_on, self.fail_mode = [], rows, fail_on, fail_mode
    def cursor(self): return FakeCursor(self)
    def close(self): pass


@pytest.fixture()
def export(tmp_path):
    """A minimal export dir: manifest + one dummy parquet per table."""
    m = {"batch_id": "b9", "mode": "full", "max_purchase_ts": "2018-08-01 10:00:00", "rows": {t: 3 for t in M.LOAD_ORDER}}
    for t in M.LOAD_ORDER:
        d = tmp_path / "b9" / t; d.mkdir(parents=True)
        pd.DataFrame({"x": [1, 2, 3]}).to_parquet(d / "part-0.parquet")
    (tmp_path / "b9" / "manifest.json").write_text(json.dumps(m))
    (tmp_path / "latest.json").write_text(json.dumps({"batch_id": "b9"}))
    return str(tmp_path), m


def kinds(log):
    out = []
    for s in log:
        u = s.strip().upper()
        out.append(next((k for k in ("PUT", "COPY INTO", "BEGIN", "COMMIT", "ROLLBACK", "MERGE INTO", "TRUNCATE") if u.startswith(k)), u.split()[0]))
    return out


def test_loader_happy_path_order_and_transaction(export, tmp_path):
    d, m = export
    conn = FakeConn({t: 3 for t in M.LOAD_ORDER})
    state = str(tmp_path / "state.json")
    res = L.SnowflakeLoader(conn, DB, WH, state_file=state).run(m, d)
    k = kinds(conn.log)
    assert res["staged_rows"] == {t: 3 for t in M.LOAD_ORDER}
    assert k.index("BEGIN") < k.index("COMMIT") and k.count("PUT") == k.count("COPY INTO") == len(M.LOAD_ORDER)
    merges_in_tx = k[k.index("BEGIN"):k.index("COMMIT")].count("MERGE INTO")
    assert merges_in_tx == len(M.LOAD_ORDER)
    assert conn.log[-1].strip().startswith("MERGE INTO") and "ETL_WATERMARK" in conn.log[-1]       # watermark is the LAST step
    assert json.load(open(state))["last_purchase_ts"] == "2018-08-01 10:00:00"
    assert any("PUT 'file://" in s and f"/b9/FACT_SHIPMENTS" in s for s in conn.log)


def test_failed_validation_aborts_before_watermark(export, tmp_path):
    d, m = export
    # the FK validation statement joining DIM_PRODUCT reports 7 violations
    conn2 = FakeConn({t: 3 for t in M.LOAD_ORDER}, fail_on=f"LEFT JOIN {DB}.DWH.DIM_PRODUCT", fail_mode="rows")
    state = str(tmp_path / "state.json")
    with pytest.raises(L.LoadError, match="validation failed"):
        L.SnowflakeLoader(conn2, DB, WH, state_file=state).run(m, d)
    assert not any("ETL_WATERMARK" in s and s.strip().startswith("MERGE") for s in conn2.log)
    assert not os.path.exists(state)


def test_merge_error_rolls_back(export):
    d, m = export
    conn = FakeConn({t: 3 for t in M.LOAD_ORDER}, fail_on="MERGE INTO SC_TEST.DWH.FACT_PAYMENTS", fail_mode="raise")
    with pytest.raises(RuntimeError):
        L.SnowflakeLoader(conn, DB, WH).run(m, d)
    k = kinds(conn.log)
    assert "ROLLBACK" in k and "COMMIT" not in k


def test_row_count_mismatch_after_copy_is_fatal(export):
    d, m = export
    rows = {t: 3 for t in M.LOAD_ORDER}; rows["DIM_SELLER"] = 2
    with pytest.raises(L.LoadError, match="DIM_SELLER"):
        L.SnowflakeLoader(FakeConn(rows), DB, WH).run(m, d)


def test_dry_run_touches_nothing_and_needs_no_credentials(export, monkeypatch, capsys):
    d, _ = export
    for k in list(os.environ):
        if k.startswith("SNOWFLAKE_"):
            monkeypatch.delenv(k)
    assert L.main(["--export-dir", d, "--dry-run"]) == 0


def test_missing_credentials_error_names_variables_but_never_values(monkeypatch):
    with pytest.raises(L.LoadError) as e:
        L.connect_from_env({"SNOWFLAKE_USER": "u"})
    assert "SNOWFLAKE_ACCOUNT" in str(e.value)
    with pytest.raises(L.LoadError, match="SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_PATH"):
        L.connect_from_env({"SNOWFLAKE_USER": "u", "SNOWFLAKE_ACCOUNT": "a"})


def test_no_secrets_committed():
    pat = re.compile(r"(password|passwd|secret|api[_-]?key)\s*[:=]\s*['\"][^'\"$<{][^'\"]{5,}['\"]", re.I)
    hits = []
    for path in glob.glob(os.path.join(ROOT, "**", "*"), recursive=True):
        if os.path.isfile(path) and path.endswith((".py", ".yml", ".yaml", ".sql", ".json", ".env", ".example", ".md", ".sh")) \
                and "/legacy/" not in path and "/tests/" not in path and "/.git/" not in path:
            for i, line in enumerate(open(path, errors="ignore"), 1):
                if pat.search(line):
                    hits.append(f"{os.path.relpath(path, ROOT)}:{i}")
    assert not hits, hits
