"""Print what a process can SEE in the serving DB, every 2 s (default 20 s).  Compare two vantage points:

    python scripts\\watch_serving.py                                            # on Windows (host)
    docker compose exec stream python scripts/watch_serving.py /app/serving/serving.db   # inside the container

If the container's numbers grow but the host's do not, the problem is file visibility across the Docker mount
(not the dashboard).  If neither grows, the stream/producer is not producing (check the producer is still running).
"""
import os
import sqlite3
import sys
import time

path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("SERVING_DB_PATH", "serving/serving.db")
seconds = int(sys.argv[2]) if len(sys.argv) > 2 else 20
print(f"watching {path} for {seconds}s")
print(f"{'time':8} {'journal':8} {'file bytes':>11} {'last batch':>10} {'orders':>8} {'last update (UTC)':>20}")
for _ in range(max(1, seconds // 2)):
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        jm = con.execute("PRAGMA journal_mode").fetchone()[0]
        batch = con.execute("SELECT max(last_batch_id) FROM stream_progress").fetchone()[0]
        orders = con.execute("SELECT sum(orders) FROM kpi_orders").fetchone()[0]
        upd = con.execute("SELECT max(updated_at) FROM stream_progress").fetchone()[0]
        con.close()
        print(f"{time.strftime('%H:%M:%S'):8} {jm:8} {os.path.getsize(path):>11,} {str(batch):>10} {str(orders):>8} {str(upd):>20}")
    except Exception as exc:  # noqa: BLE001
        print(f"{time.strftime('%H:%M:%S'):8} cannot read: {type(exc).__name__}: {exc}")
    time.sleep(2)
