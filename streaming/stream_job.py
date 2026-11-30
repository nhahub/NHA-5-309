"""Spark Structured Streaming job:  Kafka -> parse/validate/dedup/aggregate -> serving store (+ HDFS history).

    spark-submit streaming/stream_job.py --source kafka                (production, long running)
    python streaming/stream_job.py --source files --input-dir ... --once   (Kafka-less test / replay mode)

Queries (each with its own checkpoint => exactly-once state, restart-safe):
  kpi_orders / kpi_items / kpi_sellers / kpi_payments / kpi_reviews / kpi_quality
        stateful 1-minute tumbling-window aggregations, watermark + dedup on event_id, `update` mode,
        written by foreachBatch as idempotent upserts into the SQLite serving store
  recent_orders   latest validated orders (foreachBatch)
  history_<entity>  valid events as Parquet (HDFS) partitioned by event_date           [--history]
  quarantine      rejected events with reason as Parquet (HDFS)

Fault tolerance: checkpoints under CHECKPOINT_ROOT (HDFS in Docker), Kafka offsets tracked in the
checkpoint, `failOnDataLoss=false` (retention expiry must not kill the job), any query failure terminates
the application with a non-zero exit code so Docker `restart: unless-stopped` resumes from the checkpoint.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.sc.entities import ENTITIES, STREAMED
from streaming import transforms as T
from streaming.serving_store import ServingStore

log = logging.getLogger("stream_job")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:{v}"

KPI_TABLES = {  # query name -> (serving table, columns written)
    "kpi_orders": ("kpi_orders", ["window_start", "order_status", "customer_state", "orders", "delivered_orders",
                                   "late_orders", "sum_delivery_days", "n_delivery_days"]),
    "kpi_items": ("kpi_items", ["window_start", "seller_state", "category", "items", "revenue", "freight"]),
    "kpi_sellers": ("kpi_sellers", ["window_start", "seller_id", "seller_state", "items", "revenue"]),
    "kpi_payments": ("kpi_payments", ["window_start", "payment_type", "payments", "payment_value", "sum_installments"]),
    "kpi_reviews": ("kpi_reviews", ["window_start", "review_score", "reviews"]),
    "kpi_quality": ("kpi_quality", ["window_start", "topic", "is_valid", "reason", "messages"]),
}


def build_spark(master: str | None, shuffle_partitions: int = 4, with_kafka: bool = False) -> SparkSession:
    b = (SparkSession.builder.appName("supply-chain-streaming")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.sql.streaming.schemaInference", "false")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
         .config("spark.ui.enabled", os.environ.get("SPARK_UI_ENABLED", "false")))
    if master:
        b = b.master(master)
    if with_kafka and not os.environ.get("SPARK_KAFKA_JARS_PRELOADED"):
        # Resolved from Maven at first start (cached in the image by docker/spark.Dockerfile)
        b = b.config("spark.jars.packages", KAFKA_PACKAGE.format(v=os.environ.get("SPARK_KAFKA_VERSION", "4.3.0")))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw(spark: SparkSession, a) -> DataFrame:
    """Source abstraction: always returns (value STRING, topic STRING, kafka_ts TIMESTAMP)."""
    if a.source == "kafka":
        topics = ",".join(e.topic for e in STREAMED)
        r = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", a.bootstrap).option("subscribe", topics)
             .option("startingOffsets", a.starting_offsets).option("failOnDataLoss", "false")
             .option("maxOffsetsPerTrigger", str(a.max_offsets)).option("kafka.group.id.prefix", "sc-stream")
             .load())
        return r.select(F.col("value").cast("string").alias("value"), "topic", F.col("timestamp").alias("kafka_ts"))
    # files mode: <input-dir>/<topic>/*.jsonl (exactly what the archiving consumer writes, one dir per entity)
    r = (spark.readStream.format("text").option("recursiveFileLookup", "true")
         .option("maxFilesPerTrigger", "50").load(a.input_dir))
    topic_of = {e.name: e.topic for e in STREAMED}
    topic = F.regexp_extract(F.col("_metadata.file_path"), r"/([^/]+)/[^/]+$", 1)
    mapped = F.create_map(*[x for kv in topic_of.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])[topic]
    return r.select("value", F.coalesce(mapped, topic).alias("topic"), F.lit(None).cast("timestamp").alias("kafka_ts"))


def kpi_writer(store: ServingStore, qname: str, retention_h: int):
    table, cols = KPI_TABLES[qname]

    def write(df: DataFrame, batch_id: int) -> None:
        rows = [tuple(r[c] for c in cols) for r in df.select(*cols).collect()]
        n = store.upsert(table, cols, rows)          # idempotent: complete window values replace old ones
        store.progress(qname, batch_id, n)
        store.prune(retention_h)
        log.info("[%s] batch %d -> %d rows", qname, batch_id, n)
    return write


def recent_writer(store: ServingStore):
    cols = ["order_id", "event_time", "order_status", "customer_id", "is_late", "delivery_days"]

    def write(df: DataFrame, batch_id: int) -> None:
        rows = [tuple(r[c] for c in cols) for r in df.select(*cols).collect()]
        n = store.upsert("recent_orders", cols, rows)
        store.trim_recent(500)
        store.progress("recent_orders", batch_id, n)
    return write


def start_queries(spark: SparkSession, raw: DataFrame, static: dict, a, store: ServingStore):
    trig = {"availableNow": True} if a.once else {"processingTime": f"{a.trigger_seconds} seconds"}
    ckpt = lambda name: os.path.join(a.checkpoint_root, name)  # noqa: E731
    parsed = {n: fn(T.for_topic(raw, n)) for n, fn in T.PARSERS.items()}
    qs = []

    def kpi(qname: str, df: DataFrame):
        qs.append(df.writeStream.queryName(qname).outputMode("update").trigger(**trig)
                  .option("checkpointLocation", ckpt(qname))
                  .foreachBatch(kpi_writer(store, qname, a.retention_hours)).start())

    kpi("kpi_orders", T.orders_kpi(parsed["orders"], static, a.window, a.watermark))
    kpi("kpi_items", T.items_kpi(parsed["order_items"], static, a.window, a.watermark))
    kpi("kpi_sellers", T.sellers_kpi(parsed["order_items"], static, a.window, a.watermark))
    kpi("kpi_payments", T.payments_kpi(parsed["order_payments"], a.window, a.watermark))
    kpi("kpi_reviews", T.reviews_kpi(parsed["order_reviews"], a.window, a.watermark))
    kpi("kpi_quality", T.quality_kpi(list(parsed.values()), a.window, a.watermark))

    qs.append(parsed["orders"].filter("is_valid").select("order_id", "event_time", "order_status", "customer_id",
                                                         "is_late", "delivery_days")
              .writeStream.queryName("recent_orders").outputMode("append").trigger(**trig)
              .option("checkpointLocation", ckpt("recent_orders")).foreachBatch(recent_writer(store)).start())

    # ---- quarantine: every rejected event with its reason (Parquet on HDFS)
    bad = None
    for n, p in parsed.items():
        sel = (p.filter(~F.col("is_valid")).select(F.lit(n).alias("entity"), "topic", "event_time",
                                                   "reject_reason", F.col("value").alias("raw_message"))
               .withColumn("event_date", F.to_date("event_time")))
        bad = sel if bad is None else bad.unionByName(sel)
    qs.append(bad.writeStream.queryName("quarantine").format("parquet").outputMode("append").trigger(**trig)
              .partitionBy("event_date").option("path", os.path.join(a.output_root, "quarantine"))
              .option("checkpointLocation", ckpt("quarantine")).start())

    # ---- history: validated events (Parquet on HDFS) for audit / batch reprocessing
    if a.history:
        for n, p in parsed.items():
            cols = [c for c in ENTITIES[n].columns] + ["event_id", "event_time"]
            good = p.filter("is_valid").select(*cols).withColumn("event_date", F.to_date("event_time"))
            qs.append(good.writeStream.queryName(f"history_{n}").format("parquet").outputMode("append")
                      .trigger(**trig).partitionBy("event_date").option("path", os.path.join(a.output_root, "valid", n))
                      .option("checkpointLocation", ckpt(f"history_{n}")).start())
    return qs


def parse_args(argv=None):
    e = os.environ.get
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["kafka", "files"], default=e("STREAM_SOURCE", "kafka"))
    ap.add_argument("--bootstrap", default=e("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--starting-offsets", default=e("STARTING_OFFSETS", "earliest"))
    ap.add_argument("--max-offsets", type=int, default=int(e("MAX_OFFSETS_PER_TRIGGER", "20000")))
    ap.add_argument("--input-dir", default=e("STREAM_INPUT_DIR", "landing"))
    ap.add_argument("--static-dir", default=e("STATIC_DATA_DIR", "Data/raw"))
    ap.add_argument("--checkpoint-root", default=e("CHECKPOINT_ROOT", "checkpoints/stream"))
    ap.add_argument("--output-root", default=e("STREAM_OUTPUT_ROOT", "serving/stream_output"))
    ap.add_argument("--serving-db", default=e("SERVING_DB_PATH", "serving/serving.db"))
    ap.add_argument("--window", default=e("STREAM_WINDOW", "1 minute"))
    ap.add_argument("--watermark", default=e("STREAM_WATERMARK", "10 minutes"))
    ap.add_argument("--trigger-seconds", type=int, default=int(e("STREAM_TRIGGER_SECONDS", "5")))
    ap.add_argument("--retention-hours", type=int, default=int(e("SERVING_RETENTION_HOURS", "24")))
    ap.add_argument("--master", default=e("SPARK_MASTER", "local[*]"))
    ap.add_argument("--history", action=argparse.BooleanOptionalAction, default=True)
    ap.add_argument("--once", action="store_true", help="process everything available, then stop (tests / catch-up)")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    a = parse_args(argv)
    spark = build_spark(a.master, with_kafka=(a.source == "kafka"))
    store = ServingStore(a.serving_db)
    raw = read_raw(spark, a)
    static = T.load_static(spark, a.static_dir)
    queries = start_queries(spark, raw, static, a, store)
    log.info("started %d streaming queries: %s", len(queries), [q.name for q in queries])
    try:
        if a.once:
            for q in queries:
                q.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()   # raises if any query fails
    except Exception:
        log.exception("streaming query failed; exiting so the supervisor restarts from the checkpoint")
        return 1
    finally:
        for q in spark.streams.active:
            q.stop()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
