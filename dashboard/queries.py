"""Read-model queries for the dashboard (pure pandas/sqlite, no Streamlit => unit-testable)."""
from __future__ import annotations

import os
import sqlite3
import time
from datetime import datetime, timezone
from typing import Dict, Optional

import pandas as pd


def connect(path: str) -> Optional[sqlite3.Connection]:
    """Read-only connection; None if the serving DB does not exist yet (stream not started)."""
    if not path or not os.path.exists(path):
        return None
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)


def _df(con, sql: str, params=()) -> pd.DataFrame:
    for attempt in (0, 1):
        try:
            return pd.read_sql_query(sql, con, params=params)
        except Exception:  # table missing / DB locked => empty frame, dashboard keeps rendering
            if attempt == 0:
                time.sleep(0.25)       # a commit by the writer on the other side of a Docker bind mount can be mid-flight
    return pd.DataFrame()


def _since(minutes: Optional[int]) -> str:
    """SQL predicate limiting windows to the last N minutes of *stream time* (max window in the DB)."""
    return "" if not minutes else f"AND window_start >= datetime((SELECT max(window_start) FROM kpi_orders), '-{int(minutes)} minutes')"


def kpi_summary(con, minutes: Optional[int] = None) -> Dict[str, float]:
    w = _since(minutes)
    o = _df(con, f"SELECT sum(orders) o, sum(delivered_orders) d, sum(late_orders) l, sum(sum_delivery_days) sd, "
                 f"sum(n_delivery_days) nd FROM kpi_orders WHERE 1=1 {w}")
    i = _df(con, f"SELECT sum(items) n, sum(revenue) r, sum(freight) f FROM kpi_items WHERE 1=1 {w.replace('kpi_orders', 'kpi_items')}")
    r = _df(con, "SELECT sum(reviews*review_score)*1.0/nullif(sum(reviews),0) s, sum(reviews) n FROM kpi_reviews")
    q = _df(con, "SELECT sum(CASE WHEN is_valid=0 THEN messages ELSE 0 END) bad, sum(messages) tot FROM kpi_quality")
    g = lambda df, c: float(df[c].iloc[0]) if len(df) and pd.notna(df[c].iloc[0]) else 0.0  # noqa: E731
    orders, delivered, late = g(o, "o"), g(o, "d"), g(o, "l")
    rev = g(i, "r")
    return {
        "orders": orders, "delivered": delivered, "late": late,
        "late_rate": late / delivered if delivered else 0.0,
        "avg_delivery_days": g(o, "sd") / g(o, "nd") if g(o, "nd") else 0.0,
        "items": g(i, "n"), "revenue": rev, "freight": g(i, "f"),
        "avg_order_value": rev / orders if orders else 0.0,
        "avg_review": g(r, "s"), "reviews": g(r, "n"),
        "bad_messages": g(q, "bad"), "messages": g(q, "tot"),
        "invalid_rate": g(q, "bad") / g(q, "tot") if g(q, "tot") else 0.0,
    }


def orders_by_status(con) -> pd.DataFrame:
    return _df(con, "SELECT order_status, sum(orders) orders FROM kpi_orders GROUP BY 1 ORDER BY 2 DESC")


def revenue_timeline(con) -> pd.DataFrame:
    return _df(con, "SELECT window_start, sum(revenue) revenue, sum(freight) freight, sum(items) items "
                    "FROM kpi_items GROUP BY 1 ORDER BY 1")


def orders_timeline(con) -> pd.DataFrame:
    return _df(con, "SELECT window_start, sum(orders) orders, sum(late_orders) late_orders "
                    "FROM kpi_orders GROUP BY 1 ORDER BY 1")


def top_categories(con, n: int = 10) -> pd.DataFrame:
    return _df(con, "SELECT category, sum(revenue) revenue, sum(items) items FROM kpi_items "
                    "GROUP BY 1 ORDER BY 2 DESC LIMIT ?", (n,))


def late_by_state(con, min_delivered: int = 5) -> pd.DataFrame:
    df = _df(con, "SELECT customer_state, sum(delivered_orders) delivered, sum(late_orders) late, "
                  "sum(sum_delivery_days)*1.0/nullif(sum(n_delivery_days),0) avg_days FROM kpi_orders "
                  "GROUP BY 1 HAVING sum(delivered_orders) >= ?", (min_delivered,))
    if not df.empty:
        df["late_rate"] = df["late"] / df["delivered"]
        df = df.sort_values("late_rate", ascending=False)
    return df


def payment_mix(con) -> pd.DataFrame:
    return _df(con, "SELECT payment_type, sum(payments) payments, sum(payment_value) value FROM kpi_payments "
                    "GROUP BY 1 ORDER BY 3 DESC")


def review_distribution(con) -> pd.DataFrame:
    return _df(con, "SELECT review_score, sum(reviews) reviews FROM kpi_reviews GROUP BY 1 ORDER BY 1")


def top_sellers(con, n: int = 10) -> pd.DataFrame:
    return _df(con, "SELECT substr(seller_id,1,8) seller, seller_state, sum(revenue) revenue, sum(items) items "
                    "FROM kpi_sellers GROUP BY seller_id, seller_state ORDER BY 3 DESC LIMIT ?", (n,))


def quality_breakdown(con) -> pd.DataFrame:
    return _df(con, "SELECT topic, reason, sum(messages) messages FROM kpi_quality WHERE is_valid=0 "
                    "GROUP BY 1,2 ORDER BY 3 DESC")


def quality_by_topic(con) -> pd.DataFrame:
    return _df(con, "SELECT topic, CASE is_valid WHEN 1 THEN 'valid' ELSE 'rejected' END status, sum(messages) messages "
                    "FROM kpi_quality GROUP BY 1,2")


def recent_orders(con, n: int = 20) -> pd.DataFrame:
    return _df(con, "SELECT order_id, event_time, order_status, customer_id, is_late, delivery_days "
                    "FROM recent_orders ORDER BY event_time DESC LIMIT ?", (n,))


def pipeline_health(con) -> pd.DataFrame:
    return _df(con, "SELECT query_name, last_batch_id, rows_written, updated_at FROM stream_progress ORDER BY 1")


def data_status(con, live_seconds: int = 30, now: Optional[datetime] = None) -> dict:
    """Connection / freshness state for the header, derived only from the existing `stream_progress` table.

    state: 'waiting' (no store / no query has written yet) | 'live' (updated <= live_seconds ago) |
           'idle' (store readable but the stream has been quiet) | 'error' (file exists but cannot be read).
    """
    out = {"state": "waiting", "updated_at": None, "age_seconds": None}
    if con is None:
        return out
    try:
        try:
            latest = con.execute("SELECT max(updated_at) FROM stream_progress").fetchone()[0]
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                raise
            time.sleep(0.25)           # transient lock while the writer commits: retry once before reporting an error
            latest = con.execute("SELECT max(updated_at) FROM stream_progress").fetchone()[0]
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc).lower():
            out["state"] = "error"
        return out
    except sqlite3.DatabaseError:
        out["state"] = "error"
        return out
    if not latest:
        return out
    try:
        updated = datetime.strptime(str(latest)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)   # written in UTC
    except ValueError:
        return out
    age = ((now or datetime.now(timezone.utc)) - updated).total_seconds()
    out.update(updated_at=updated, age_seconds=max(age, 0.0), state="live" if age <= live_seconds else "idle")
    return out
