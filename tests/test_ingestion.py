import json
import os

from src.sc.entities import ENTITIES, STREAMED
from ingestion import consumer as C
from ingestion import producer as P
from ingestion import verify_delivery as V
from ingestion.csv_to_json import InvalidRow, read_csv, record_to_csv_row, row_to_record, event_id_for
from tests.fakes import FakeBroker, FakeConsumer, FakeError, FakeProducer


def _csv_rows(path):
    import csv
    with open(path, newline="", encoding="utf-8") as fh:
        r = csv.reader(fh); next(r); return list(r)


def test_csv_to_json_is_lossless_for_all_entities(olist_dir):
    """CSV -> JSON -> CSV must reproduce every original row exactly (all 9 datasets)."""
    for ent in ENTITIES.values():
        src = _csv_rows(os.path.join(olist_dir, "raw", ent.csv_file))
        back = []
        for rec in read_csv(ent, os.path.join(olist_dir, "raw")):
            if isinstance(rec, InvalidRow):
                continue
            back.append(record_to_csv_row(ent, rec))
        # all rows have non-empty keys in the synthetic data -> nothing skipped
        assert back == src, ent.name


def test_event_id_is_deterministic_and_content_sensitive():
    ent = ENTITIES["orders"]
    row = ["o1", "c1", "delivered", "2018-01-01 10:00:00", "", "", "", "2018-02-01 00:00:00"]
    a, b = row_to_record(ent, row, 1), row_to_record(ent, row, 99)
    assert a["event_id"] == b["event_id"] == event_id_for("orders", a["payload"])
    row2 = list(row); row2[2] = "shipped"
    assert row_to_record(ent, row2, 1)["event_id"] != a["event_id"]
    assert a["payload"]["order_approved_at"] is None  # empty -> null


def test_invalid_csv_rows_are_flagged():
    ent = ENTITIES["orders"]
    assert isinstance(row_to_record(ent, ["only", "two"], 5), InvalidRow)
    assert isinstance(row_to_record(ent, ["", "c", "s", "t", "", "", "", ""], 6), InvalidRow)


def test_end_to_end_producer_consumer_verify(olist_dir, tmp_path):
    raw = os.path.join(olist_dir, "raw")
    broker = FakeBroker()
    prod = FakeProducer(broker, buffer_errors_every=50)  # exercises back-pressure path
    st = P.run(prod, raw, list(STREAMED), rate=0, dlq_topic="dead_letter")
    assert st.failed == 0 and st.sent == st.delivered
    assert set(st.per_topic) == {e.topic for e in STREAMED}

    landing = C.Landing(str(tmp_path / "landing"))
    cons = FakeConsumer(broker)
    counters = C.run(cons, [e.topic for e in STREAMED], landing, exit_after_idle=0.05, batch_size=100)
    assert counters["rejected"] == 0 and counters["valid"] == st.sent and cons.closed

    rep = V.verify(raw, str(tmp_path / "landing"))
    assert rep["_all_pass"], rep
    for e in STREAMED:
        assert rep[e.name]["missing"] == 0 and rep[e.name]["unexpected"] == 0


def test_rate_limiting_uses_injected_clock(olist_dir):
    t = {"now": 0.0}; slept = []
    def sleep(s): slept.append(s); t["now"] += s
    st = P.run(FakeProducer(FakeBroker()), os.path.join(olist_dir, "raw"), [ENTITIES["orders"]],
               rate=100, limit=200, sleep=sleep, clock=lambda: t["now"])
    assert st.sent == 200
    assert 1.9 <= t["now"] <= 2.1  # 200 events @ 100/s ~ 2 seconds of replay time


def test_injected_invalid_messages_are_rejected_not_lost(olist_dir, tmp_path):
    raw = os.path.join(olist_dir, "raw")
    broker = FakeBroker()
    st = P.run(FakeProducer(broker), raw, [ENTITIES["orders"], ENTITIES["order_items"]], inject_invalid=0.1)
    assert st.injected > 20
    landing = C.Landing(str(tmp_path / "l"))
    dlq = FakeProducer(broker)
    c = C.run(FakeConsumer(broker), ["orders", "order_items"], landing, dlq, "dead_letter", exit_after_idle=0.05)
    assert c["rejected"] >= st.injected * 0.6   # some corruptions (bad_value on non-validated col) pass validation
    assert c["valid"] + c["rejected"] == st.sent
    assert len(broker.topics["dead_letter"]) == c["rejected"]
    rejected = open(os.path.join(tmp_path, "l", "_rejected", os.listdir(tmp_path / "l" / "_rejected")[0])).read().splitlines()
    assert all(json.loads(l)["reason"] for l in rejected)


def test_tampered_payload_detected_by_checksum():
    ent = ENTITIES["orders"]
    rec = row_to_record(ent, ["o1", "c1", "delivered", "2018-01-01 10:00:00", "", "", "", ""], 1)
    rec["payload"]["customer_id"] = "evil"
    env, reason = C.validate_message("orders", json.dumps(rec).encode())
    assert env is None and reason == "event_id_checksum_mismatch"


def test_consumer_validation_reasons():
    assert C.validate_message("orders", None)[1] == "tombstone_or_empty"
    assert C.validate_message("orders", b"{not json")[1].startswith("malformed_json")
    assert C.validate_message("orders", b"[]")[1] == "not_a_json_object"
    assert C.validate_message("orders", b"{}")[1].startswith("missing_envelope_fields")


def test_delivery_failure_goes_to_failed_file(olist_dir, tmp_path):
    ff = str(tmp_path / "failed.jsonl")
    st = P.run(FakeProducer(FakeBroker(), fail_topics={"order_payments"}), os.path.join(olist_dir, "raw"),
               [ENTITIES["order_payments"]], failed_path=ff, limit=20)
    assert st.failed == 20 and st.delivered == 0
    assert len(open(ff).read().splitlines()) == 20


def test_resume_does_not_resend(olist_dir, tmp_path):
    raw, state = os.path.join(olist_dir, "raw"), str(tmp_path / "state.json")
    b = FakeBroker()
    P.run(FakeProducer(b), raw, [ENTITIES["orders"]], limit=100, state_path=state)
    assert json.load(open(state))["emitted"] == 100
    P.run(FakeProducer(b), raw, [ENTITIES["orders"]], limit=50, state_path=state, resume=True)
    keys = [k for k, _ in b.topics["orders"]]
    assert len(keys) == 150 and len(set(keys)) == 150


def test_consumer_survives_transient_error_and_stops_on_fatal(tmp_path):
    broker = FakeBroker()
    cons = FakeConsumer(broker, inject=[__import__("tests.fakes", fromlist=["x"]).FakeMessage("orders", 0, 0, b"k", b"x", FakeError())])
    c = C.run(cons, ["orders"], C.Landing(str(tmp_path)), exit_after_idle=0.05)
    assert c["transient_errors"] == 1
    from tests.fakes import FakeMessage
    cons2 = FakeConsumer(broker, inject=[FakeMessage("orders", 0, 0, b"k", b"x", FakeError(fatal=True))])
    try:
        C.run(cons2, ["orders"], C.Landing(str(tmp_path)))
        assert False, "should raise"
    except RuntimeError:
        assert cons2.closed


def test_offsets_committed_only_after_flush(olist_dir, tmp_path):
    raw = os.path.join(olist_dir, "raw")
    broker = FakeBroker()
    P.run(FakeProducer(broker), raw, [ENTITIES["orders"]], limit=30)
    cons = FakeConsumer(broker)
    C.run(cons, ["orders"], C.Landing(str(tmp_path / "x")), exit_after_idle=0.05, batch_size=10)
    assert broker.committed[("g", "orders")] == 30 and cons.commits >= 3


def test_file_sink_runs_the_real_producer_path_without_a_broker(olist_dir, tmp_path):
    """`--file-sink` swaps only the transport: same CSV->JSON conversion, keys, callbacks and DLQ routing."""
    import csv
    import json
    import os
    from ingestion import producer as P
    out = str(tmp_path / "sink")
    rc = P.main(["--csv-dir", os.path.join(olist_dir, "raw"), "--file-sink", out,
                 "--state-file", str(tmp_path / "st.json"), "--failed-file", str(tmp_path / "failed.jsonl")])
    assert rc == 0
    n_orders = sum(1 for _ in csv.DictReader(open(os.path.join(olist_dir, "raw", "olist_orders_dataset.csv"))))
    lines = open(os.path.join(out, "orders", "part-0.jsonl")).read().splitlines()
    assert len(lines) == n_orders
    csv_rows = {r["order_id"]: r for r in csv.DictReader(open(os.path.join(olist_dir, "raw", "olist_orders_dataset.csv")))}
    for line in lines:                       # envelope + ORIGINAL fields preserved exactly (empty CSV cell -> null)
        rec = json.loads(line)
        assert {"event_id", "entity", "source_file", "row_number", "produced_at", "schema_version", "payload"} <= set(rec)
        src = csv_rows[rec["payload"]["order_id"]]
        assert list(rec["payload"]) == list(src)
        assert all(rec["payload"][k] == (v or None) for k, v in src.items())
    for topic in ("order_items", "order_payments", "order_reviews"):
        assert os.path.getsize(os.path.join(out, topic, "part-0.jsonl")) > 0
