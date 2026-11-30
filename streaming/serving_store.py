"""SQLite serving store: the low-latency read model behind the Streamlit dashboard.

Why SQLite (and not HDFS) for serving?  HDFS is a high-throughput, append-oriented file store: reading
"the last 30 minutes of KPIs" from thousands of small Parquet files is slow and awkward.  Spark therefore
writes the *aggregates* (a few thousand rows) here with idempotent upserts, while the full valid/invalid
event history goes to Parquet on HDFS (audit, replay, batch re-processing).  SQLite in WAL mode allows the
Spark writer and the dashboard reader to work concurrently on a shared volume without extra infrastructure.

Upserts are `INSERT OR REPLACE` on the aggregation key.  Spark's *update* output mode emits the complete
current value of every changed window, so replaying a micro-batch after a failure is harmless (idempotent).
"""
from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone
from typing import Iterable, Sequence

SCHEMA = {
    "kpi_orders": ("window_start TEXT, order_status TEXT, customer_state TEXT, orders INTEGER, delivered_orders INTEGER, "
                   "late_orders INTEGER, sum_delivery_days REAL, n_delivery_days INTEGER",
                   "window_start, order_status, customer_state"),
    "kpi_items": ("window_start TEXT, seller_state TEXT, category TEXT, items INTEGER, revenue REAL, freight REAL",
                  "window_start, seller_state, category"),
    "kpi_sellers": ("window_start TEXT, seller_id TEXT, seller_state TEXT, items INTEGER, revenue REAL",
                    "window_start, seller_id"),
    "kpi_payments": ("window_start TEXT, payment_type TEXT, payments INTEGER, payment_value REAL, sum_installments REAL",
                     "window_start, payment_type"),
    "kpi_reviews": ("window_start TEXT, review_score INTEGER, reviews INTEGER", "window_start, review_score"),
    "kpi_quality": ("window_start TEXT, topic TEXT, is_valid INTEGER, reason TEXT, messages INTEGER",
                    "window_start, topic, is_valid, reason"),
    "recent_orders": ("order_id TEXT PRIMARY KEY, event_time TEXT, order_status TEXT, customer_id TEXT, "
                      "is_late INTEGER, delivery_days INTEGER", None),
    "stream_progress": ("query_name TEXT PRIMARY KEY, last_batch_id INTEGER, rows_written INTEGER, updated_at TEXT", None),
}


def _iso(v):
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    return v


class ServingStore:
    def __init__(self, path: str):
        self.path = path
        if os.path.dirname(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
        self.init()

    def connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly:
            con = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=10)
        else:
            con = sqlite3.connect(self.path, timeout=30)
            # Rollback journal, NOT WAL: WAL needs a shared-memory index (-shm) that is not coherent across the
            # Windows host <-> Docker VM boundary (bind mounts), so a dashboard on the other side of the mount would only
            # see data after a checkpoint. In DELETE mode every commit lands in the main file, visible to any reader.
            con.execute("PRAGMA journal_mode=DELETE")
            con.execute("PRAGMA synchronous=FULL")
        return con

    def init(self) -> None:
        with self.connect() as con:
            for name, (cols, pk) in SCHEMA.items():
                pk_sql = f", PRIMARY KEY ({pk})" if pk else ""
                con.execute(f"CREATE TABLE IF NOT EXISTS {name} ({cols}{pk_sql})")

    def upsert(self, table: str, columns: Sequence[str], rows: Iterable[Sequence]) -> int:
        data = [tuple(_iso(v) for v in r) for r in rows]
        if not data:
            return 0
        ph = ",".join("?" * len(columns))
        with self.connect() as con:
            con.executemany(f"INSERT OR REPLACE INTO {table} ({','.join(columns)}) VALUES ({ph})", data)
        return len(data)

    def progress(self, query: str, batch_id: int, rows: int) -> None:
        with self.connect() as con:
            con.execute("INSERT OR REPLACE INTO stream_progress VALUES (?,?,?,?)",
                        (query, batch_id, rows, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")))

    def trim_recent(self, keep: int = 500) -> None:
        with self.connect() as con:
            con.execute("DELETE FROM recent_orders WHERE order_id NOT IN "
                        "(SELECT order_id FROM recent_orders ORDER BY event_time DESC LIMIT ?)", (keep,))

    def prune(self, hours: int) -> None:
        """Drop windows older than `hours` (bounded storage for a continuously running stream)."""
        if hours <= 0:
            return
        with self.connect() as con:
            for t in ("kpi_orders", "kpi_items", "kpi_sellers", "kpi_payments", "kpi_reviews", "kpi_quality"):
                con.execute(f"DELETE FROM {t} WHERE window_start < datetime('now', ?)", (f"-{hours} hours",))
