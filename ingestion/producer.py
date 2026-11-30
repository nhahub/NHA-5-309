"""Kafka producer: replays the Olist CSVs as a chronological real-time event stream.

* Chronological replay: order events are emitted in purchase-time order; items / payments follow their
  order, reviews are placed at their creation date. `--rate` throttles emission to N events/second so a
  dashboard sees a live flow (0 = as fast as possible).
* Reliability: idempotent producer (`enable.idempotence`, `acks=all`), bounded retries, delivery
  callbacks that count successes/failures, back-pressure handling (`BufferError`), startup wait with
  exponential back-off when the broker is not reachable (librdkafka reconnects automatically afterwards).
* Bad data: malformed CSV rows are routed to the dead-letter topic with the reason instead of the main topic.
* Resume: `--resume` keeps `<state>` (emitted event count) so a restarted run continues where it stopped
  (the replay order is deterministic); `event_id` makes any residual duplicate recognisable downstream.
* `--inject-invalid P` deliberately corrupts a fraction P of the events (demo / test of the streaming
  validation: malformed JSON, missing required field, out-of-range value).

Usage:  python -m ingestion.producer --rate 50 --limit 2000
"""
from __future__ import annotations

import argparse
import heapq
import json
import logging
import os
import random
import sys
import time
from typing import Callable, Dict, Iterator, List, Optional, Tuple

from src.sc.entities import ENTITIES, STREAMED, Entity
from src.sc.settings import get_settings
from ingestion.csv_to_json import InvalidRow, read_csv, utc_now_iso

log = logging.getLogger("producer")


# --------------------------------------------------------------------------- ordering
def _sort_ts(entity: Entity, payload: Dict[str, Optional[str]], order_ts: Dict[str, str]) -> str:
    """Timestamp used only to order the replay (ISO strings sort chronologically)."""
    if entity.time_col and payload.get(entity.time_col):
        return payload[entity.time_col]
    if entity.order_ref:
        return order_ts.get(payload.get(entity.order_ref) or "", "9999")
    return "0000"  # reference data first


def chronological_events(entities: List[Entity], csv_dir: str) -> Iterator[Tuple[Entity, object]]:
    """Merge all entities into one chronologically ordered stream (deterministic)."""
    order_ts: Dict[str, str] = {}
    if any(e.order_ref for e in entities):
        for rec in read_csv(ENTITIES["orders"], csv_dir):
            if not isinstance(rec, InvalidRow):
                order_ts[rec["payload"]["order_id"]] = rec["payload"]["order_purchase_timestamp"] or "9999"
    keyed: List[Tuple[str, int, int, Entity, object]] = []
    for ei, ent in enumerate(entities):
        for rec in read_csv(ent, csv_dir):
            if isinstance(rec, InvalidRow):
                keyed.append(("9999", ei, rec.row_number, ent, rec))
            else:
                keyed.append((_sort_ts(ent, rec["payload"], order_ts), ei, rec["row_number"], ent, rec))
    keyed.sort(key=lambda t: t[:3])
    for _, _, _, ent, rec in keyed:
        yield ent, rec


# --------------------------------------------------------------------------- corruption (demo/test)
def corrupt(entity: Entity, raw_json: str, rng: random.Random) -> str:
    kind = rng.choice(["malformed", "missing_required", "bad_value"])
    if kind == "malformed":
        return raw_json[: max(10, len(raw_json) // 2)]  # truncated JSON
    obj = json.loads(raw_json)
    if kind == "missing_required":
        obj["payload"][entity.required[-1]] = None
    else:
        pay = obj["payload"]
        for col in ("price", "payment_value", "review_score", "order_status"):
            if col in pay:
                pay[col] = "-1" if col != "order_status" else "teleported"
                break
        else:
            pay[entity.columns[-1]] = "###"
    return json.dumps(obj, ensure_ascii=False)


# --------------------------------------------------------------------------- producer wrapper
class Stats:
    def __init__(self):
        self.sent = self.delivered = self.failed = self.invalid_rows = self.injected = 0
        self.per_topic: Dict[str, int] = {}


def build_kafka_producer(bootstrap: str):
    from confluent_kafka import Producer  # imported lazily so tests can inject a fake

    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,          # no duplicates / reordering on retry
        "acks": "all",
        "retries": 2147483647,
        "delivery.timeout.ms": 120000,
        "linger.ms": 20,
        "compression.type": "lz4",
        "socket.keepalive.enable": True,
        "reconnect.backoff.ms": 200,
        "reconnect.backoff.max.ms": 10000,
        "client.id": "olist-replay-producer",
    })


def wait_for_broker(producer, timeout_s: float = 120, max_backoff: float = 10) -> None:
    """Block until cluster metadata is retrievable (exponential back-off)."""
    start, delay = time.monotonic(), 1.0
    while True:
        try:
            md = producer.list_topics(timeout=5)
            if md.brokers:
                return
        except Exception as exc:  # KafkaException while the broker is still starting
            log.warning("Kafka not reachable yet (%s); retrying in %.0fs", exc, delay)
        if time.monotonic() - start > timeout_s:
            raise ConnectionError(f"Kafka broker not reachable after {timeout_s:.0f}s")
        time.sleep(delay)
        delay = min(delay * 2, max_backoff)


def run(producer, csv_dir: str, entities: List[Entity], rate: float = 0.0, limit: int = 0,
        dlq_topic: str = "dead_letter", state_path: Optional[str] = None, resume: bool = False,
        inject_invalid: float = 0.0, seed: int = 7, failed_path: Optional[str] = None,
        sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> Stats:
    stats, rng = Stats(), random.Random(seed)
    skip = 0
    if resume and state_path and os.path.exists(state_path):
        skip = json.load(open(state_path))["emitted"]
        log.info("Resuming: skipping first %d events", skip)

    failed_fh = open(failed_path, "a", encoding="utf-8") if failed_path else None

    def on_delivery(err, msg):
        if err is not None:
            stats.failed += 1
            log.error("Delivery failed for %s: %s", msg.topic(), err)
            if failed_fh:
                failed_fh.write(json.dumps({"topic": msg.topic(), "key": (msg.key() or b"").decode(),
                                            "value": (msg.value() or b"").decode(), "error": str(err)}) + "\n")
                failed_fh.flush()
        else:
            stats.delivered += 1

    def send(topic: str, key: str, value: str) -> None:
        while True:
            try:
                producer.produce(topic, key=key.encode(), value=value.encode("utf-8"), on_delivery=on_delivery)
                break
            except BufferError:  # local queue full -> serve callbacks, then retry
                producer.poll(0.5)
        stats.sent += 1
        stats.per_topic[topic] = stats.per_topic.get(topic, 0) + 1
        producer.poll(0)

    emitted, t_start = 0, clock()
    for ent, rec in chronological_events(entities, csv_dir):
        emitted += 1
        if emitted <= skip:
            continue
        if limit and (emitted - skip) > limit:
            break
        if isinstance(rec, InvalidRow):
            stats.invalid_rows += 1
            send(dlq_topic, f"{rec.entity}|{rec.row_number}",
                 json.dumps({"entity": rec.entity, "source_file": rec.source_file, "row_number": rec.row_number,
                             "reason": rec.reason, "raw": rec.raw, "produced_at": utc_now_iso(),
                             "stage": "producer"}, ensure_ascii=False))
            continue
        rec["produced_at"] = utc_now_iso()   # event time of the *stream* (replay clock)
        value = json.dumps(rec, ensure_ascii=False)
        if inject_invalid and rng.random() < inject_invalid:
            value = corrupt(ent, value, rng)
            stats.injected += 1
        send(ent.topic, ent.message_key(rec["payload"]), value)
        if state_path and emitted % 500 == 0:
            producer.flush(30)
            json.dump({"emitted": emitted}, open(state_path, "w"))
        if rate > 0:
            ahead = (stats.sent / rate) - (clock() - t_start)
            if ahead > 0:
                sleep(ahead)

    remaining = producer.flush(60)
    if remaining:
        log.error("%d messages still undelivered after flush timeout", remaining)
        stats.failed += remaining
    if state_path:
        json.dump({"emitted": emitted if not limit else skip + min(limit, max(emitted - skip, 0))},
                  open(state_path, "w"))
    if failed_fh:
        failed_fh.close()
    return stats


class FileSinkProducer:
    """Broker-less stand-in with the confluent_kafka.Producer surface the producer uses (produce/poll/flush).

    Writes `<dir>/<topic>/part-0.jsonl`, the layout Spark's `--source files` reads, so the complete producer code path
    (CSV -> JSON -> key/serialisation -> delivery callbacks -> DLQ routing) can run on a machine without Kafka.
    """

    def __init__(self, directory: str):
        self.dir, self._fh, self._cbs = directory, {}, []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if topic not in self._fh:
            os.makedirs(os.path.join(self.dir, topic), exist_ok=True)
            self._fh[topic] = open(os.path.join(self.dir, topic, "part-0.jsonl"), "w", encoding="utf-8")
        self._fh[topic].write(value.decode("utf-8").replace("\n", "\\n") + "\n")   # one record per line
        self._cbs.append(on_delivery)

    def poll(self, timeout=0):
        n = len(self._cbs)
        for cb in self._cbs:
            if cb:
                class _M:  # minimal message for the callbacks
                    def topic(self): return ""
                    def partition(self): return 0
                    def offset(self): return 0
                cb(None, _M())
        self._cbs = []
        return n

    def flush(self, timeout=0):
        self.poll(0)
        for fh in self._fh.values():
            fh.flush()
        return 0

    def close(self):
        for fh in self._fh.values():
            fh.close()


def main(argv=None) -> int:
    s = get_settings()
    ap = argparse.ArgumentParser(description="Replay Olist CSVs into Kafka as a real-time stream")
    ap.add_argument("--csv-dir", default=s.csv_dir)
    ap.add_argument("--entities", default="streamed",
                    help="'streamed' (orders, items, payments, reviews), 'all', or comma-separated names")
    ap.add_argument("--rate", type=float, default=float(os.environ.get("PRODUCER_RATE", "0")),
                    help="events per second (0 = unthrottled)")
    ap.add_argument("--limit", type=int, default=0, help="stop after N events (0 = whole dataset)")
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--state-file", default=".producer_state.json")
    ap.add_argument("--inject-invalid", type=float, default=0.0)
    ap.add_argument("--failed-file", default="producer_failed.jsonl")
    ap.add_argument("--file-sink", metavar="DIR", help="write JSONL files instead of publishing to Kafka (no broker needed)")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if a.entities == "streamed":
        ents = list(STREAMED)
    elif a.entities == "all":
        ents = list(ENTITIES.values())
    else:
        ents = [ENTITIES[n.strip()] for n in a.entities.split(",")]

    if a.file_sink:
        producer = FileSinkProducer(a.file_sink)
    else:
        producer = build_kafka_producer(s.kafka_bootstrap)
        wait_for_broker(producer)
    st = run(producer, a.csv_dir, ents, a.rate, a.limit, s.dlq_topic, a.state_file, a.resume,
             a.inject_invalid, failed_path=a.failed_file)
    if a.file_sink:
        producer.close()
    log.info("DONE sent=%d delivered=%d failed=%d invalid_csv_rows=%d injected_invalid=%d per_topic=%s",
             st.sent, st.delivered, st.failed, st.invalid_rows, st.injected, st.per_topic)
    return 0 if st.failed == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
