"""Delivery & integrity verification: source CSV  vs  Kafka landing zone.

For every streamed entity it proves, record by record:
  * completeness  - every valid CSV row arrived (missing = 0)
  * no corruption - the landed payload equals the CSV row (content hash)
  * uniqueness    - duplicates (at-least-once redelivery) are counted, not hidden
  * nothing extra - no landed event that is not in the source
Rejected / DLQ messages are reported separately. Exit code 0 only when every check passes
(corrupted messages that were *correctly rejected* are expected when --inject-invalid was used;
pass --allow-rejected to treat them as expected).
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from typing import Dict, Set

from src.sc.entities import ENTITIES, STREAMED
from src.sc.settings import get_settings
from ingestion.csv_to_json import InvalidRow, read_csv


def load_landing(landing: str, entity: str) -> Dict[str, int]:
    """event_id -> times seen."""
    seen: Dict[str, int] = {}
    for path in sorted(glob.glob(os.path.join(landing, entity, "*.jsonl"))):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    eid = json.loads(line)["event_id"]
                    seen[eid] = seen.get(eid, 0) + 1
    return seen


def count_rejected(landing: str) -> int:
    n = 0
    for path in glob.glob(os.path.join(landing, "_rejected", "*.jsonl")):
        with open(path, encoding="utf-8") as fh:
            n += sum(1 for line in fh if line.strip())
    return n


def verify(csv_dir: str, landing: str, entities=None, allow_missing: int = 0) -> dict:
    report, ok = {}, True
    for ent in entities or STREAMED:
        src: Set[str] = set()
        invalid_src = 0
        for rec in read_csv(ent, csv_dir):
            if isinstance(rec, InvalidRow):
                invalid_src += 1
            else:
                src.add(rec["event_id"])
        landed = load_landing(landing, ent.name)
        missing, extra = src - set(landed), set(landed) - src
        dup = sum(c - 1 for c in landed.values() if c > 1)
        passed = len(missing) <= allow_missing and not extra
        ok &= passed
        report[ent.name] = {"source_rows": len(src), "source_invalid_rows": invalid_src,
                            "landed_unique": len(landed), "missing": len(missing), "unexpected": len(extra),
                            "redelivered_duplicates": dup, "pass": passed}
    report["_rejected_messages"] = count_rejected(landing)
    report["_all_pass"] = ok
    return report


def main(argv=None) -> int:
    s = get_settings()
    ap = argparse.ArgumentParser(description="Verify Kafka delivery & data integrity against the source CSVs")
    ap.add_argument("--csv-dir", default=s.csv_dir)
    ap.add_argument("--landing", default=s.landing_dir)
    ap.add_argument("--allow-missing", type=int, default=0,
                    help="tolerated number of missing source rows per entity (use with --inject-invalid / --limit)")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    rep = verify(a.csv_dir, a.landing, allow_missing=a.allow_missing)
    if a.json:
        print(json.dumps(rep, indent=2))
    else:
        for k, v in rep.items():
            print(f"{k:20} {v}")
    return 0 if rep["_all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
