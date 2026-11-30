"""Spark batch job: lake (HDFS/local) -> validated, cleaned star schema -> staging Parquet (+ export for Snowflake).

    python spark/dwh_build.py --mode full
    python spark/dwh_build.py --mode incremental --commit-watermark          # warehouse-less run

Pipeline: read 9 datasets (explicit types) -> triage (reject trail) -> dimensions/facts -> write staging ->
re-read staging and validate -> publish manifest.  Exit codes: 0 ok, 2 validation failed (nothing published).

Responsibilities (no duplication with Airflow/Snowflake): ALL transformations live here; Airflow only calls
this script; Snowflake only stages + MERGEs the Parquet produced here.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F  # noqa: E402

import common as C  # noqa: E402
import dwh_state as S  # noqa: E402
import dwh_transform as T  # noqa: E402
import dwh_validate as V  # noqa: E402
from src.sc import dwh_model as M  # noqa: E402

log = logging.getLogger("dwh_build")
DATASETS = ["orders", "customers", "sellers", "products", "translation", "geolocation", "items", "payments", "reviews"]


def parse_args(argv=None):
    e = os.environ.get
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=e("SUPPLY_CHAIN_BASE", C.BASE), help="lake root containing raw/ and cleaned/")
    ap.add_argument("--staging-root", default=e("DWH_STAGING_ROOT"), help="Parquet staging root (default <base>/staging/dwh)")
    ap.add_argument("--export-dir", default=e("DWH_EXPORT_DIR", "exports/dwh"), help="local dir the Snowflake loader PUTs from ('' = skip)")
    ap.add_argument("--report-dir", default=e("DWH_REPORT_DIR", "reports/dwh"))
    ap.add_argument("--state-file", default=S.DEFAULT_PATH)
    ap.add_argument("--mode", choices=["full", "incremental"], default=e("DWH_MODE", "full"))
    ap.add_argument("--lookback-days", type=int, default=int(e("DWH_LOOKBACK_DAYS", "60")))
    ap.add_argument("--batch-id", default=None)
    ap.add_argument("--commit-watermark", action="store_true", help="advance the watermark here (no Snowflake load follows)")
    ap.add_argument("--no-fail-on-validation", dest="fail", action="store_false")
    return ap.parse_args(argv)


def _count(df):
    return df.count()


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    a = parse_args(argv)
    C.set_base(a.base)
    batch_id = a.batch_id or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    staging_root = (a.staging_root or f"{C.BASE}/staging/dwh").rstrip("/")
    since = S.since(a.mode, a.lookback_days, a.state_file)
    log.info("batch %s mode=%s since=%s base=%s", batch_id, a.mode, since, C.BASE)

    spark = C.get_spark("dwh-build")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")   # Snowflake-friendly
    try:
        src = {k: C.read_dataset(spark, k).persist() for k in DATASETS}
        read_counts = {k: _count(df) for k, df in src.items()}
        clean, rejected, info = T.clean_sources(src)
        clean = {k: v.persist() for k, v in clean.items()}
        rejected = rejected.persist()

        sliced = T.restrict_orders(clean, since)
        rej = {(r["source_table"], r["reject_reason"]): r["count"]
               for r in rejected.groupBy("source_table", "reject_reason").count().collect()}
        counts = {f"sum_items_price": sliced["items"].agg(F.sum("price")).first()[0] or 0.0,
                  "sum_items_freight": sliced["items"].agg(F.sum("freight_value")).first()[0] or 0.0,
                  "sum_payments_value": sliced["payments"].agg(F.sum("payment_value")).first()[0] or 0.0}
        for k in ("orders", "items", "payments", "reviews"):
            counts[f"{k}_read"] = read_counts[k]
            counts[f"{k}_kept"] = _count(sliced[k])
            counts[f"{k}_rejected"] = sum(v for (t, _), v in rej.items() if t == k)

        tables = T.build_all(spark, clean, batch_id, since)

        # ---- write staging (system of record for the batch) then validate exactly what was written
        out_dir = f"{staging_root}/{batch_id}"
        for name, df in tables.items():
            df.coalesce(1 if M.TABLES[name].kind == "dim" else 2).write.mode("overwrite").parquet(f"{out_dir}/{name}")
        rejected.coalesce(1).write.mode("overwrite").parquet(f"{out_dir}/_rejected")
        staged = {name: spark.read.parquet(f"{out_dir}/{name}") for name in tables}
        checks = V.validate(staged, counts, full_load=since is None)
        summary = V.summarize(checks)
        meta = {"batch_id": batch_id, "mode": a.mode, "since": since, "counts": counts, "informational": info,
                "rejected_by_reason": {f"{t}.{r}": v for (t, r), v in sorted(rej.items())}}
        V.write_report(checks, os.path.join(a.report_dir, f"dwh_validation_{batch_id}"), meta)
        for c, s, d in checks:
            if s != "PASS":
                log.warning("[%s] %s: %s", s, c, d)
        log.info("validation: %s", summary)
        if summary["FAIL"] and a.fail:
            log.error("validation failed - batch %s NOT published", batch_id)
            return 2

        rows = {n: _count(df) for n, df in staged.items()}
        max_ts = staged["FACT_SHIPMENTS"].agg(F.max("PURCHASE_TS")).first()[0]
        files = {}
        if a.export_dir:
            for name, df in staged.items():
                d = os.path.join(a.export_dir, batch_id, name)
                df.coalesce(1).write.mode("overwrite").parquet("file://" + os.path.abspath(d))
                files[name] = sorted(f for f in os.listdir(d) if f.endswith(".parquet"))
        manifest = {"batch_id": batch_id, "mode": a.mode, "since": since, "created_at": datetime.now(timezone.utc).isoformat(),
                    "max_purchase_ts": max_ts.strftime("%Y-%m-%d %H:%M:%S") if max_ts else None,
                    "staging_path": out_dir, "rows": rows, "files": files, "source_counts": counts,
                    "rejected_by_reason": meta["rejected_by_reason"], "informational": info, "validation": summary}
        mdir = os.path.join(a.export_dir, batch_id) if a.export_dir else a.report_dir
        os.makedirs(mdir, exist_ok=True)
        with open(os.path.join(mdir, "manifest.json"), "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2)
        if a.export_dir:
            with open(os.path.join(a.export_dir, "latest.json"), "w", encoding="utf-8") as fh:
                json.dump({"batch_id": batch_id, "manifest": os.path.join(batch_id, "manifest.json")}, fh)
        if a.commit_watermark:
            log.info("watermark advanced: %s", S.advance(manifest["max_purchase_ts"], batch_id, a.state_file))
        log.info("batch %s published: %s", batch_id, rows)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
