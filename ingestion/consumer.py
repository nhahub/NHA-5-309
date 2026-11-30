"""Kafka consumer: validating archiver (Kafka -> JSONL landing zone).

Reads every stream topic, validates each message, and writes
    <landing>/<entity>/<entity>-<YYYYMMDD>.jsonl     valid events (verbatim envelope)
    <landing>/_rejected/rejected-<YYYYMMDD>.jsonl    invalid messages + reason (+ copy to the DLQ topic)
The landing zone is the audit trail used by `verify_delivery.py` and can be copied to HDFS
(`/supply-chain/landing`) for replay.

Delivery semantics: *at-least-once*. Offsets are committed manually, only after the batch has been
flushed to disk, so a crash can re-deliver (never lose) messages; duplicates are removed by `event_id`
in `verify_delivery` / Spark.

Fault handling: transient broker errors are logged and polling continues (librdkafka reconnects);
fatal client errors terminate the process with a non-zero code so the container restarts it.
Deserialization is explicit: UTF-8 -> JSON -> envelope/payload validation (`validate_message`).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from src.sc.entities import ENTITIES, ENVELOPE_FIELDS, STREAMED, SCHEMA_VERSION
from src.sc.settings import get_settings
from ingestion.csv_to_json import event_id_for, utc_now_iso

log = logging.getLogger("consumer")
_TOPIC_TO_ENTITY = {e.topic: e for e in ENTITIES.values()}


def validate_message(topic: str, raw: Optional[bytes]) -> Tuple[Optional[dict], Optional[str]]:
    """Deserialize + validate. Returns (envelope, None) or (None, reason)."""
    if raw is None:
        return None, "tombstone_or_empty"
    try:
        env = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"malformed_json: {exc.__class__.__name__}"
    if not isinstance(env, dict):
        return None, "not_a_json_object"
    missing = [f for f in ENVELOPE_FIELDS if f not in env]
    if missing:
        return None, f"missing_envelope_fields {missing}"
    ent = _TOPIC_TO_ENTITY.get(topic)
    if ent is None:
        return None, f"unknown_topic {topic}"
    if env["entity"] != ent.name:
        return None, f"entity_mismatch {env['entity']} != {ent.name}"
    if env["schema_version"] != SCHEMA_VERSION:
        return None, f"unsupported_schema_version {env['schema_version']}"
    pay = env["payload"]
    if not isinstance(pay, dict) or set(pay) != set(ent.columns):
        return None, "payload_fields_mismatch"
    empty_required = [c for c in ent.required if pay.get(c) in (None, "")]
    if empty_required:
        return None, f"missing_required_values {empty_required}"
    if env["event_id"] != event_id_for(ent.name, pay):
        return None, "event_id_checksum_mismatch"  # payload altered in transit
    return env, None


class Landing:
    """Append-only JSONL writer, one file per entity per UTC day."""

    def __init__(self, root: str):
        self.root = root
        self._fh: Dict[str, object] = {}

    def write(self, bucket: str, line: str) -> None:
        day = datetime.now(timezone.utc).strftime("%Y%m%d")
        d = os.path.join(self.root, bucket)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{bucket.strip('_')}-{day}.jsonl")
        fh = self._fh.get(path)
        if fh is None:
            fh = self._fh[path] = open(path, "a", encoding="utf-8")
        fh.write(line + "\n")

    def flush(self) -> None:
        for fh in self._fh.values():
            fh.flush()
            os.fsync(fh.fileno())

    def close(self) -> None:
        self.flush()
        for fh in self._fh.values():
            fh.close()


def build_kafka_consumer(bootstrap: str, group: str):
    from confluent_kafka import Consumer

    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,          # commit only after data is durably written
        "session.timeout.ms": 30000,
        "reconnect.backoff.ms": 200,
        "reconnect.backoff.max.ms": 10000,
        "client.id": "olist-archiver",
    })


class Stop:
    flag = False


def run(consumer, topics: List[str], landing: Landing, dlq_producer=None, dlq_topic: str = "dead_letter",
        batch_size: int = 200, poll_timeout: float = 1.0, exit_after_idle: float = 0.0,
        max_messages: int = 0, stop=Stop) -> Dict[str, int]:
    """Consume until stopped / idle timeout. Returns counters."""
    counters = {"valid": 0, "rejected": 0, "transient_errors": 0}
    consumer.subscribe(topics)
    last_msg = time.monotonic()
    pending = 0
    try:
        while not stop.flag:
            msg = consumer.poll(poll_timeout)
            if msg is None:
                if pending:
                    landing.flush(); consumer.commit(asynchronous=False); pending = 0
                if exit_after_idle and time.monotonic() - last_msg > exit_after_idle:
                    break
                continue
            err = msg.error()
            if err is not None:
                if getattr(err, "fatal", lambda: False)():
                    raise RuntimeError(f"fatal Kafka error: {err}")
                if err.code() == getattr(err, "_PARTITION_EOF", None):
                    continue
                counters["transient_errors"] += 1
                log.warning("transient Kafka error: %s", err)
                time.sleep(0.5)
                continue
            last_msg = time.monotonic()
            raw = msg.value()
            env, reason = validate_message(msg.topic(), raw)
            if env is not None:
                landing.write(env["entity"], raw.decode("utf-8"))
                counters["valid"] += 1
            else:
                rej = {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                       "reason": reason, "raw": (raw or b"").decode("utf-8", "replace"),
                       "rejected_at": utc_now_iso(), "stage": "consumer"}
                landing.write("_rejected", json.dumps(rej, ensure_ascii=False))
                if dlq_producer is not None:
                    dlq_producer.produce(dlq_topic, key=(msg.key() or b""), value=json.dumps(rej).encode("utf-8"))
                    dlq_producer.poll(0)
                counters["rejected"] += 1
            pending += 1
            if pending >= batch_size:
                landing.flush()
                if dlq_producer is not None:
                    dlq_producer.flush(10)
                consumer.commit(asynchronous=False)
                pending = 0
            if max_messages and counters["valid"] + counters["rejected"] >= max_messages:
                break
    finally:
        landing.flush()
        if pending:
            consumer.commit(asynchronous=False)
        if dlq_producer is not None:
            dlq_producer.flush(10)
        consumer.close()
    return counters


def main(argv=None) -> int:
    s = get_settings()
    ap = argparse.ArgumentParser(description="Validating Kafka archiver consumer")
    ap.add_argument("--landing", default=s.landing_dir)
    ap.add_argument("--group", default=s.consumer_group)
    ap.add_argument("--exit-after-idle", type=float, default=0.0, help="stop after N idle seconds (0 = run forever)")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    from confluent_kafka import Producer

    signal.signal(signal.SIGTERM, lambda *_: setattr(Stop, "flag", True))
    signal.signal(signal.SIGINT, lambda *_: setattr(Stop, "flag", True))
    consumer = build_kafka_consumer(s.kafka_bootstrap, a.group)
    dlq = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True, "acks": "all"})
    c = run(consumer, [e.topic for e in STREAMED], Landing(a.landing), dlq, s.dlq_topic,
            exit_after_idle=a.exit_after_idle)
    log.info("consumer finished: %s", c)
    return 0


if __name__ == "__main__":
    sys.exit(main())
