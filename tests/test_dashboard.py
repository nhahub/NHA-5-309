"""Dashboard tests: query layer + redesigned Streamlit app against the DB produced by the real Spark streaming run.

The app is exercised with Streamlit's headless runner (`AppTest`): it executes the real script and inspects the elements
it produces.  It is NOT a browser, so pixel layout / CSS rendering is not covered here (see Docs/DASHBOARD_REDESIGN.md).
"""
import os
import shutil
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from streamlit.testing.v1 import AppTest

from dashboard import charts as C
from dashboard import queries as Q
from tests.test_streaming import streamed  # noqa: F401  (session fixture: one real Spark run shared by tests)

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dashboard", "app.py")
PAGES = {"nav_operations": "Operations", "nav_sales": "Sales", "nav_customers": "Customers & payments", "nav_data": "Data quality"}


def run_app(db, monkeypatch):
    monkeypatch.setenv("SERVING_DB_PATH", db)
    return AppTest.from_file(APP, default_timeout=90).run()


def body_html(at) -> str:
    return " ".join(m.value for m in at.markdown if "<style>" not in m.value)


# ---------------------------------------------------------------------------------------------- query layer (unchanged behaviour)
def test_kpi_summary_matches_serving_tables(streamed):  # noqa: F811
    con = Q.connect(streamed["db"])
    k = Q.kpi_summary(con)
    raw = sqlite3.connect(streamed["db"])
    assert k["orders"] == raw.execute("select sum(orders) from kpi_orders").fetchone()[0] > 0
    assert k["revenue"] == pytest.approx(raw.execute("select sum(revenue) from kpi_items").fetchone()[0])
    assert 0 <= k["late_rate"] <= 1 and k["avg_delivery_days"] > 0 and 1 <= k["avg_review"] <= 5
    assert 0 < k["invalid_rate"] < 0.2
    assert k["avg_order_value"] == pytest.approx(k["revenue"] / k["orders"])


def test_every_chart_query_returns_data(streamed):  # noqa: F811
    con = Q.connect(streamed["db"])
    for fn in (Q.orders_by_status, Q.revenue_timeline, Q.orders_timeline, Q.top_categories, Q.late_by_state,
               Q.payment_mix, Q.review_distribution, Q.top_sellers, Q.quality_breakdown, Q.quality_by_topic,
               Q.recent_orders, Q.pipeline_health):
        assert len(fn(con)) > 0, fn.__name__
    assert Q.late_by_state(con)["late_rate"].between(0, 1).all()


def test_missing_database_is_handled(tmp_path):
    assert Q.connect(str(tmp_path / "nope.db")) is None


# ---------------------------------------------------------------------------------------------- header status (live / idle / waiting / error)
def _progress_db(path, updated_at):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE stream_progress (query_name TEXT PRIMARY KEY, last_batch_id INTEGER, rows_written INTEGER, updated_at TEXT)")
    con.execute("INSERT INTO stream_progress VALUES ('orders', 1, 10, ?)", (updated_at,))
    con.commit()
    return con


def test_data_status_live_idle_waiting_error(tmp_path):
    now = datetime(2026, 11, 29, 12, 0, 0, tzinfo=timezone.utc)
    fmt = lambda dt: dt.strftime("%Y-%m-%d %H:%M:%S")  # noqa: E731
    live = Q.data_status(_progress_db(str(tmp_path / "a.db"), fmt(now - timedelta(seconds=7))), 30, now)
    assert live["state"] == "live" and live["age_seconds"] == 7 and live["updated_at"].tzinfo is not None
    assert Q.data_status(_progress_db(str(tmp_path / "b.db"), fmt(now - timedelta(minutes=5))), 30, now)["state"] == "idle"
    assert Q.data_status(None)["state"] == "waiting"
    empty = sqlite3.connect(str(tmp_path / "c.db"))                       # store exists, no table yet
    assert Q.data_status(empty)["state"] == "waiting"
    (tmp_path / "bad.db").write_text("this is not a sqlite file" * 50)
    assert Q.data_status(sqlite3.connect(str(tmp_path / "bad.db")))["state"] == "error"


# ---------------------------------------------------------------------------------------------- redesigned app
def test_app_renders_with_real_data(streamed, monkeypatch):  # noqa: F811
    at = run_app(streamed["db"], monkeypatch)
    assert not at.exception, at.exception
    assert not at.error
    vals = {m.label: m for m in at.metric}
    for label in ("Orders", "Revenue (GMV)", "On-time delivery", "Late deliveries", "Avg order value", "Avg delivery time", "Avg review"):
        assert label in vals, label
    k = Q.kpi_summary(Q.connect(streamed["db"]))                          # values come from the real queries, not hardcoded
    assert vals["Orders"].value == f"{k['orders']:,.0f}"
    assert vals["Late deliveries"].value == f"{k['late_rate']:.1%}"
    assert vals["On-time delivery"].value == f"{1 - k['late_rate']:.1%}"
    assert vals["Revenue (GMV)"].value == f"R$ {k['revenue']:,.0f}"
    assert [e.label for e in at.expander] == ["More metrics", "Full order table"]      # progressive disclosure


def test_sidebar_navigation_has_the_four_sections_and_marks_the_active_one(streamed, monkeypatch):  # noqa: F811
    at = run_app(streamed["db"], monkeypatch)
    assert {b.key: b.label for b in at.sidebar.button} == PAGES
    assert [b.key for b in at.sidebar.button if b.proto.type == "primary"] == ["nav_operations"]


def test_every_page_renders_its_charts_from_real_data(streamed, monkeypatch):  # noqa: F811
    con = Q.connect(streamed["db"])
    expected = {
        "Operations": [C.orders_by_status(Q.orders_by_status(con)), C.late_by_state(Q.late_by_state(con)), C.orders_timeline(Q.orders_timeline(con))],
        "Sales": [C.revenue_timeline(Q.revenue_timeline(con)), C.top_categories(Q.top_categories(con)), C.top_sellers(Q.top_sellers(con))],
        "Customers & payments": [C.payment_mix(Q.payment_mix(con)), C.review_distribution(Q.review_distribution(con))],
        "Data quality": [C.quality_by_topic(Q.quality_by_topic(con)), C.quality_reasons(Q.quality_breakdown(con))]}
    at = run_app(streamed["db"], monkeypatch)
    for key, page in PAGES.items():
        at.sidebar.button(key=key).click().run()
        assert not at.exception, (page, at.exception)
        assert at.session_state.page == page
        assert [b.key for b in at.sidebar.button if b.proto.type == "primary"] == [key]        # active state follows the click
        n_expected = sum(f is not None for f in expected[page])
        assert len(at.get("plotly_chart")) == n_expected >= 2, page
    # data-quality page keeps its own KPIs
    assert {"Messages processed", "Rejected (quarantined)", "Rejection rate"} <= {m.label for m in at.metric}


def test_header_shows_state_and_last_update(streamed, monkeypatch, tmp_path):  # noqa: F811
    # the shared DB is hours old by the time other tests run -> Idle; a freshly written copy -> Live
    db = str(tmp_path / "fresh.db")
    shutil.copy(streamed["db"], db)
    con = sqlite3.connect(db)
    con.execute("UPDATE stream_progress SET updated_at = ?", (datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),))
    con.commit(); con.close()
    html = body_html(run_app(db, monkeypatch))
    assert "pill pill-ok" in html and "</i>Live<" in html
    assert "Updated" in html and "UTC" in html and "s ago" in html
    con = sqlite3.connect(db)
    con.execute("UPDATE stream_progress SET updated_at = '2020-01-01 00:00:00'"); con.commit(); con.close()
    html = body_html(run_app(db, monkeypatch))
    assert "pill pill-wait" in html and "Idle" in html and "ago" in html


def test_new_data_appears_on_rerun(streamed, monkeypatch, tmp_path):  # noqa: F811
    """Real-time behaviour: the fragment re-queries the store on every refresh, so rows written by Spark show up."""
    db = str(tmp_path / "live.db")
    shutil.copy(streamed["db"], db)
    at = run_app(db, monkeypatch)
    before = next(m for m in at.metric if m.label == "Orders").value
    con = sqlite3.connect(db)
    cols = [d[0] for d in con.execute("SELECT * FROM kpi_orders LIMIT 1").description]
    row = list(con.execute("SELECT * FROM kpi_orders LIMIT 1").fetchone())
    row[cols.index("window_start")] = "2031-01-01 00:00:00"
    con.execute(f"INSERT INTO kpi_orders VALUES ({','.join('?' * len(cols))})", row)
    con.commit(); con.close()
    after = next(m for m in at.run().metric if m.label == "Orders").value
    assert int(after.replace(",", "")) == int(before.replace(",", "")) + row[cols.index("orders")]


# ---------------------------------------------------------------------------------------------- empty / waiting / error states
def test_app_waiting_state_when_store_missing(tmp_path, monkeypatch):
    at = run_app(str(tmp_path / "absent.db"), monkeypatch)
    assert not at.exception and any("Waiting" in i.value for i in at.info)
    assert "Waiting for stream" in body_html(at)                                   # header pill


def test_app_empty_state_when_store_has_no_events(tmp_path, monkeypatch):
    from streaming.serving_store import ServingStore
    db = str(tmp_path / "empty.db")
    ServingStore(db).init()
    at = run_app(db, monkeypatch)
    assert not at.exception and any("empty" in i.value.lower() for i in at.info)


def test_app_shows_friendly_error_for_unreadable_store(tmp_path, monkeypatch):
    bad = tmp_path / "bad.db"
    bad.write_text("not a database " * 100)
    at = run_app(str(bad), monkeypatch)
    assert not at.exception                                                        # no stack trace for the user
    assert any("could not be read" in e.value for e in at.error)
    assert "Store unreadable" in body_html(at)


def test_charts_handle_missing_data_and_single_window(streamed):  # noqa: F811
    import pandas as pd
    for fn in (C.orders_by_status, C.late_by_state, C.orders_timeline, C.revenue_timeline, C.top_categories, C.top_sellers,
               C.payment_mix, C.review_distribution, C.quality_by_topic, C.quality_reasons):
        assert fn(pd.DataFrame()) is None and fn(None) is None
    one = pd.DataFrame({"window_start": ["2026-11-29 10:00:00"], "orders": [5], "late_orders": [1]})
    fig = C.orders_timeline(one)                                                   # one window: visible markers + 7 minute axis
    lo, hi = fig.layout.xaxis.range
    assert (pd.Timestamp(hi) - pd.Timestamp(lo)) == pd.Timedelta(minutes=7) and fig.data[0].mode == "lines+markers"


# ---------------------------------------------------------------------------------------------- cross-OS (Docker bind mount) safety
def test_serving_store_uses_rollback_journal_not_wal(tmp_path):
    """WAL's shared-memory index is not coherent across a Windows<->Docker bind mount -> readers would see stale data."""
    from streaming.serving_store import ServingStore
    db = str(tmp_path / "s.db")
    store = ServingStore(db)
    store.upsert("kpi_orders", ["window_start", "order_status", "customer_state", "orders", "delivered_orders", "late_orders",
                                "sum_delivery_days", "n_delivery_days"], [("2026-01-01 00:00:00", "delivered", "SP", 1, 1, 0, 5.0, 1)])
    assert sqlite3.connect(db).execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"
    assert not os.path.exists(db + "-wal") and not os.path.exists(db + "-shm")      # no side files a mount could leave stale


def test_reader_sees_every_commit_immediately_without_a_checkpoint(tmp_path):
    from streaming.serving_store import ServingStore
    db = str(tmp_path / "s.db")
    store = ServingStore(db)
    ro = Q.connect(db)                                                               # long-lived reader, like the dashboard fragment
    seen = []
    for i in range(1, 4):
        store.progress("orders", i, 10 * i)
        seen.append(ro.execute("SELECT max(last_batch_id) FROM stream_progress").fetchone()[0])
    assert seen == [1, 2, 3]


def test_query_retries_once_on_a_transient_error(monkeypatch):
    import pandas as pd
    calls = {"n": 0}
    real = pd.read_sql_query

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise sqlite3.OperationalError("database is locked")
        return real(*a, **k)
    monkeypatch.setattr(pd, "read_sql_query", flaky)
    monkeypatch.setattr(Q.time, "sleep", lambda s: None)
    df = Q._df(sqlite3.connect(":memory:"), "SELECT 1 AS x")
    assert calls["n"] == 2 and df["x"].iloc[0] == 1
