"""Spark Structured Streaming tests: real producer (fake broker) -> consumer landing files -> Spark job.

The Kafka *source connector* needs the spark-sql-kafka jar (Maven, not reachable in the build sandbox), so tests use
the job's `files` source, which feeds the identical transformation/aggregation/sink code with the very same JSON lines
the archiving consumer writes. Everything downstream of `read_raw` is exercised for real.
"""
import json
import os
import sqlite3

import pytest

from ingestion import consumer as C
from ingestion import producer as P
from src.sc.entities import ENTITIES, STREAMED
from streaming import stream_job
from tests.fakes import FakeBroker, FakeConsumer, FakeProducer


def _landing_from_producer(olist_dir, landing, inject=0.0, limit=0, duplicate_first=0):
    broker = FakeBroker()
    st = P.run(FakeProducer(broker), os.path.join(olist_dir, "raw"), list(STREAMED), inject_invalid=inject,
               limit=limit)
    if duplicate_first:   # at-least-once redelivery of the first N orders
        for k, v in broker.topics["orders"][:duplicate_first]:
            broker.topics["orders"].append((k, v))
    c = C.run(FakeConsumer(broker), [e.topic for e in STREAMED], C.Landing(landing), exit_after_idle=0.05)
    return st, c


@pytest.fixture(scope="session")
def streamed(olist_dir, tmp_path_factory):
    """Run the streaming job once over a stream with 3% corrupted + 10 duplicated events."""
    base = tmp_path_factory.mktemp("stream")
    # the consumer already rejects corrupt events, so feed Spark the *unfiltered* stream too:
    broker = FakeBroker()
    st = P.run(FakeProducer(broker), os.path.join(olist_dir, "raw"), list(STREAMED), inject_invalid=0.03)
    for k, v in broker.topics["orders"][:10]:
        broker.topics["orders"].append((k, v))
    inp = base / "in"
    for e in STREAMED:   # Kafka-less source: <dir>/<topic>/*.jsonl with the raw (possibly corrupt) messages
        d = inp / e.topic; d.mkdir(parents=True)
        with open(d / "part-0.jsonl", "w", encoding="utf-8") as fh:
            for _, v in broker.topics[e.topic]:
                fh.write(v.decode("utf-8").replace("\n", "\\n") + "\n")
    args = stream_job.parse_args([
        "--source", "files", "--input-dir", str(inp), "--static-dir", os.path.join(olist_dir, "raw"),
        "--checkpoint-root", str(base / "ckpt"), "--output-root", str(base / "out"),
        "--serving-db", str(base / "serving.db"), "--once", "--master", "local[2]"])
    assert stream_job.main(["--source", "files", "--input-dir", str(inp), "--static-dir", os.path.join(olist_dir, "raw"),
                            "--checkpoint-root", str(base / "ckpt"), "--output-root", str(base / "out"),
                            "--serving-db", str(base / "serving.db"), "--once", "--master", "local[2]"]) == 0
    return {"base": base, "broker": broker, "sent": st, "db": str(base / "serving.db")}


def q(db, sql):
    with sqlite3.connect(db) as con:
        return con.execute(sql).fetchall()


def test_all_queries_wrote_progress(streamed):
    names = {r[0] for r in q(streamed["db"], "select query_name from stream_progress")}
    assert {"kpi_orders", "kpi_items", "kpi_sellers", "kpi_payments", "kpi_reviews", "kpi_quality",
            "recent_orders"} <= names


def test_orders_aggregate_is_deduplicated_and_validated(streamed, olist_dir):
    quality = q(streamed["db"], "select topic,is_valid,sum(messages) from kpi_quality group by 1,2")
    valid_orders = sum(m for t, v, m in quality if t == "orders" and v == 1)
    bad_orders = sum(m for t, v, m in quality if t == "orders" and v == 0)
    counted = q(streamed["db"], "select sum(orders) from kpi_orders")[0][0]
    # 10 duplicated events exist in the stream; the dedup must keep the KPI equal to the *unique* valid orders
    unique_valid = valid_orders - 10
    assert counted == unique_valid, (counted, valid_orders)
    assert bad_orders > 0


def test_every_message_is_accounted_for(streamed):
    """valid + rejected (per topic) == messages sent to that topic: nothing silently lost."""
    quality = q(streamed["db"], "select topic,sum(messages) from kpi_quality group by 1")
    sent = streamed["sent"].per_topic
    got = dict(quality)
    for topic, n in sent.items():
        extra = 10 if topic == "orders" else 0
        assert got[topic] == n + extra, (topic, got[topic], n)


def test_revenue_matches_source_for_valid_items(streamed, olist_dir):
    import csv
    ok_ids = set()
    revenue_expected = 0.0
    # Items whose JSON survived corruption are those the quarantine did not take; compare against landed copies
    items_src = list(csv.DictReader(open(os.path.join(olist_dir, "raw", "olist_order_items_dataset.csv"))))
    total_src = sum(float(r["price"]) for r in items_src)
    got = q(streamed["db"], "select sum(revenue), sum(items) from kpi_items")[0]
    bad_items = sum(m for t, v, m in q(streamed["db"], "select topic,is_valid,sum(messages) from kpi_quality group by 1,2")
                    if t == "order_items" and v == 0)
    # exact duplicate source rows (injected by the data generator) share an event_id and are de-duplicated by design
    exact_dups = len(items_src) - len({tuple(r.values()) for r in items_src})
    assert exact_dups >= 3
    assert got[1] + bad_items + exact_dups == len(items_src)   # item counts reconcile exactly
    assert 0 < got[0] <= total_src + 1e-6             # revenue never exceeds the source total


def test_late_delivery_kpi_is_consistent(streamed):
    r = q(streamed["db"], "select sum(late_orders), sum(delivered_orders), sum(n_delivery_days), sum(sum_delivery_days) from kpi_orders")[0]
    late, delivered, n, s = r
    assert 0 <= late <= delivered and n == delivered and s / n > 0


def test_quarantine_has_reasons_and_parquet_history(streamed):
    import glob
    import pyarrow.parquet as pq
    qfiles = glob.glob(str(streamed["base"] / "out" / "quarantine" / "**" / "*.parquet"), recursive=True)
    assert qfiles
    tbl = pq.read_table(os.path.dirname(qfiles[0]).split("event_date=")[0])
    reasons = set(tbl.column("reject_reason").to_pylist())
    assert reasons and None not in reasons
    assert glob.glob(str(streamed["base"] / "out" / "valid" / "orders" / "**" / "*.parquet"), recursive=True)
    assert os.path.isdir(streamed["base"] / "ckpt" / "kpi_orders")   # checkpoint exists


def test_restart_from_checkpoint_does_not_double_count(streamed, olist_dir):
    """Re-running the job with the same checkpoint must not reprocess or change results (fault tolerance)."""
    before = q(streamed["db"], "select sum(orders), sum(late_orders) from kpi_orders")[0]
    base = streamed["base"]
    rc = stream_job.main(["--source", "files", "--input-dir", str(base / "in"), "--static-dir",
                          os.path.join(olist_dir, "raw"), "--checkpoint-root", str(base / "ckpt"),
                          "--output-root", str(base / "out"), "--serving-db", streamed["db"], "--once",
                          "--master", "local[2]"])
    assert rc == 0
    assert q(streamed["db"], "select sum(orders), sum(late_orders) from kpi_orders")[0] == before
