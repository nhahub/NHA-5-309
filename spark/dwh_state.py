"""Incremental-load state: the high-water mark of the last batch that was fully loaded into the warehouse.

Stored as a small JSON file on a local/shared volume (`state/dwh_watermark.json`) and mirrored by the
Snowflake table DWH.ETL_WATERMARK.  The watermark is advanced by whoever completes the load (the Snowflake
loader, or `dwh_build --commit-watermark` for warehouse-less runs) - never by the Spark transform alone, because
"Spark finished" does not mean "data is in the warehouse".  A failed load therefore re-processes the same slice,
and the MERGE makes that safe.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from typing import Optional

DEFAULT_PATH = os.environ.get("DWH_STATE_FILE", "state/dwh_watermark.json")


def read(path: str = DEFAULT_PATH) -> dict:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return {}


def advance(max_purchase_ts: Optional[str], batch_id: str, path: str = DEFAULT_PATH) -> dict:
    """Move the watermark forward (never backwards) and persist it atomically."""
    cur = read(path)
    candidates = [t for t in (cur.get("last_purchase_ts"), max_purchase_ts) if t]
    new = max(candidates) if candidates else None
    state = {"last_purchase_ts": new, "last_batch_id": batch_id,
             "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2)
    os.replace(tmp, path)
    return state


def since(mode: str, lookback_days: int, path: str = DEFAULT_PATH) -> Optional[str]:
    """Lower bound for order_purchase_timestamp, or None for a full load.

    Orders keep changing after purchase (status, delivery, reviews), so the slice re-reads `lookback_days`
    before the watermark; the warehouse MERGE updates only rows whose ROW_HASH changed.
    """
    if mode == "full":
        return None
    last = read(path).get("last_purchase_ts")
    if not last:
        return None                      # first run: nothing loaded yet => full load
    dt = datetime.strptime(last[:19], "%Y-%m-%d %H:%M:%S") - timedelta(days=lookback_days)
    return dt.strftime("%Y-%m-%d %H:%M:%S")
