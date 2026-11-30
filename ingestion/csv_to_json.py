"""CSV -> JSON conversion for the Olist datasets.

Design
------
* Lossless: every CSV field of every row is kept, as the original *string* (no type guessing,
  so `"0.50"` stays `"0.50"` and zip codes keep their leading zeros). The only normalisation is
  CSV empty-field -> JSON `null`, which is reversible (`null` -> empty field), see `record_to_csv_row`.
* Self-describing envelope so the stream can be audited end-to-end:

    {"event_id": "<sha256 of entity + canonical payload>", "entity": "orders",
     "source_file": "olist_orders_dataset.csv", "row_number": 17,
     "produced_at": "2026-11-28T13:00:00.123Z", "schema_version": 1,
     "payload": {<original columns>}}

  `event_id` is content-addressed => deterministic, so a re-sent record is recognisably the same event
  (consumers / Spark de-duplicate on it).
* Malformed CSV rows (wrong column count, empty natural key) are *not* converted; they are yielded
  as `InvalidRow` so the producer can route them to the dead-letter topic.

CLI:  python -m ingestion.csv_to_json --entity orders --csv-dir Data/raw --out out.jsonl
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Iterator, List, Optional, Union

from src.sc.entities import ENTITIES, SCHEMA_VERSION, Entity


@dataclass
class InvalidRow:
    entity: str
    source_file: str
    row_number: int
    reason: str
    raw: List[str]


def utc_now_iso() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def canonical_json(obj) -> str:
    """Deterministic JSON (sorted keys, no spaces, UTF-8 preserved)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def event_id_for(entity: str, payload: Dict[str, Optional[str]]) -> str:
    return hashlib.sha256(f"{entity}|{canonical_json(payload)}".encode("utf-8")).hexdigest()


def row_to_record(entity: Entity, row: List[str], row_number: int,
                  produced_at: Optional[str] = None) -> Union[dict, InvalidRow]:
    """Convert one CSV row (list of strings) to an envelope, or return an InvalidRow."""
    if len(row) != len(entity.columns):
        return InvalidRow(entity.name, entity.csv_file, row_number,
                          f"column_count {len(row)} != {len(entity.columns)}", row)
    payload = {c: (v if v != "" else None) for c, v in zip(entity.columns, row)}
    missing_key = [k for k in entity.key if payload[k] is None]
    if missing_key:
        return InvalidRow(entity.name, entity.csv_file, row_number, f"empty_key {missing_key}", row)
    return {
        "event_id": event_id_for(entity.name, payload),
        "entity": entity.name,
        "source_file": entity.csv_file,
        "row_number": row_number,
        "produced_at": produced_at or utc_now_iso(),
        "schema_version": SCHEMA_VERSION,
        "payload": payload,
    }


def read_csv(entity: Entity, csv_dir: str) -> Iterator[Union[dict, InvalidRow]]:
    """Stream-convert a whole CSV file. Header is verified against the registry."""
    path = os.path.join(csv_dir, entity.csv_file)
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header is None or tuple(h.strip() for h in header) != entity.columns:
            raise ValueError(f"{path}: header {header} does not match expected {list(entity.columns)}")
        for i, row in enumerate(reader, start=1):
            yield row_to_record(entity, row, i)


def record_to_csv_row(entity: Entity, record: dict) -> List[str]:
    """Inverse conversion used by the integrity tests: JSON null -> empty CSV field."""
    return ["" if record["payload"][c] is None else record["payload"][c] for c in entity.columns]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Convert an Olist CSV to JSON Lines (envelope format)")
    ap.add_argument("--entity", required=True, choices=sorted(ENTITIES))
    ap.add_argument("--csv-dir", default=os.environ.get("OLIST_DATA_DIR", "Data") + "/raw")
    ap.add_argument("--out", required=True, help="output .jsonl path")
    a = ap.parse_args(argv)
    ent = ENTITIES[a.entity]
    ok = bad = 0
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as out:
        for rec in read_csv(ent, a.csv_dir):
            if isinstance(rec, InvalidRow):
                bad += 1
                continue
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            ok += 1
    print(f"{a.entity}: {ok} converted, {bad} invalid rows skipped -> {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
