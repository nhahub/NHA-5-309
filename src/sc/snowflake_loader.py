"""Load one validated Spark batch into the Snowflake data warehouse.

    python -m src.sc.snowflake_loader --export-dir exports/dwh            # latest batch
    python -m src.sc.snowflake_loader --batch-id 20261128120000 --dry-run  # print the plan, touch nothing

Steps (each logged; any failure aborts before the watermark moves):
  1. bootstrap   00_setup.sql, 01/02 DDL           (idempotent CREATE ... IF NOT EXISTS)
  2. stage       PUT parquet -> internal stage; TRUNCATE + COPY INTO STAGING.STG_<table>; row counts must equal the manifest
  3. merge       03_merge.sql in ONE transaction (all-or-nothing)
  4. validate    04_validation.sql: every statement must return 0
  5. publish     views, ETL_BATCH_LOG, ETL_WATERMARK (+ local state file)

Credentials come ONLY from environment variables (see .env.example): SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER and either
SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_PATH [+ SNOWFLAKE_PRIVATE_KEY_PASSPHRASE]; optional SNOWFLAKE_ROLE/WAREHOUSE/DATABASE.
"""
from __future__ import annotations

import argparse
import glob
import json
import logging
import os
import re
import sys
from string import Template
from typing import Callable, Dict, List, Optional, Tuple

from src.sc import dwh_model as M

log = logging.getLogger("snowflake_loader")
SQL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "snowflake", "dwh")
PIPELINE = "olist_dwh"


class LoadError(RuntimeError):
    pass


def split_statements(text: str) -> List[Tuple[str, str]]:
    """`-- @name: x` directive + statement terminated by ';' at end of line -> [(name, sql)]."""
    out, name, buf = [], None, []
    for line in text.splitlines():
        m = re.match(r"--\s*@name:\s*(.+)", line)
        if m:
            name = m.group(1).strip()
            continue
        if line.strip().startswith("--") or (not line.strip() and not buf):
            continue
        buf.append(line)
        if line.rstrip().endswith(";"):
            out.append((name or f"stmt{len(out) + 1}", "\n".join(buf).rstrip().rstrip(";")))
            name, buf = None, []
    return out


def load_sql(filename: str, db: str, wh: str, sql_dir: str = SQL_DIR) -> List[Tuple[str, str]]:
    with open(os.path.join(sql_dir, filename), encoding="utf-8") as fh:
        text = Template(fh.read()).safe_substitute(DB=db, WH=wh)
    return split_statements(text)


def connect_from_env(env=os.environ):
    """Open a Snowflake connection from environment variables (no secret ever lives in the repo)."""
    import snowflake.connector
    missing = [k for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER") if not env.get(k)]
    if missing:
        raise LoadError(f"missing environment variables: {', '.join(missing)} (see .env.example)")
    kw = dict(account=env["SNOWFLAKE_ACCOUNT"], user=env["SNOWFLAKE_USER"],
              warehouse=env.get("SNOWFLAKE_WAREHOUSE", "SUPPLY_CHAIN_WH"), application="depi_supply_chain")
    if env.get("SNOWFLAKE_ROLE"):
        kw["role"] = env["SNOWFLAKE_ROLE"]
    if env.get("SNOWFLAKE_PRIVATE_KEY_PATH"):
        from cryptography.hazmat.primitives import serialization
        with open(env["SNOWFLAKE_PRIVATE_KEY_PATH"], "rb") as fh:
            pw = env.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
            key = serialization.load_pem_private_key(fh.read(), password=pw.encode() if pw else None)
        kw["private_key"] = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption())
    elif env.get("SNOWFLAKE_PASSWORD"):
        kw["password"] = env["SNOWFLAKE_PASSWORD"]
    else:
        raise LoadError("set SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_PATH")
    return snowflake.connector.connect(**kw)


class SnowflakeLoader:
    def __init__(self, conn, database: str, warehouse: str, sql_dir: str = SQL_DIR, dry_run: bool = False,
                 state_file: Optional[str] = None):
        self.conn, self.db, self.wh, self.sql_dir, self.dry, self.state_file = conn, database, warehouse, sql_dir, dry_run, state_file
        self.plan: List[str] = []

    # ------------------------------------------------------------------ plumbing
    def _exec(self, sql: str, params=None, label: str = "", fetch: bool = False):
        self.plan.append(f"{label or sql.split(chr(10))[0][:80]}")
        log.info("exec %s", label or sql.split("\n")[0][:100])
        if self.dry:
            return [(0,)] if fetch else None
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            return cur.fetchall() if fetch else None
        finally:
            cur.close()

    def _run_file(self, filename: str, fetch: bool = False):
        res = []
        for name, sql in load_sql(filename, self.db, self.wh, self.sql_dir):
            res.append((name, self._exec(sql, label=name, fetch=fetch)))
        return res

    # ------------------------------------------------------------------ steps
    def bootstrap(self) -> None:
        for f in ("00_setup.sql", "01_ddl_staging.sql", "02_ddl_dwh.sql"):
            self._run_file(f)
        self._exec(f"USE WAREHOUSE {self.wh}", label="use warehouse")

    def stage_batch(self, manifest: dict, export_dir: str) -> Dict[str, int]:
        bid, loaded = manifest["batch_id"], {}
        for t in M.LOAD_ORDER:
            d = os.path.abspath(os.path.join(export_dir, bid, t))
            parts = sorted(glob.glob(os.path.join(d, "*.parquet")))
            if not parts and not self.dry:
                raise LoadError(f"no parquet files for {t} in {d}")
            stage_path = f"@{self.db}.STAGING.STG_STAGE/{bid}/{t}/"
            self._exec(f"TRUNCATE TABLE IF EXISTS {self.db}.STAGING.STG_{t}", label=f"truncate STG_{t}")
            self._exec(f"REMOVE {stage_path}", label=f"clear stage {t}")
            self._exec(f"PUT 'file://{d}/*.parquet' {stage_path} AUTO_COMPRESS=FALSE OVERWRITE=TRUE", label=f"put {t}")
            self._exec(f"COPY INTO {self.db}.STAGING.STG_{t} FROM {stage_path} "
                       f"FILE_FORMAT = (FORMAT_NAME = '{self.db}.STAGING.FF_PARQUET') "
                       "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT", label=f"copy {t}")
            rows = self._exec(f"SELECT COUNT(*) FROM {self.db}.STAGING.STG_{t}", label=f"count STG_{t}", fetch=True)[0][0]
            loaded[t] = int(rows)
            want = manifest["rows"].get(t)
            if not self.dry and want is not None and loaded[t] != want:
                raise LoadError(f"STG_{t}: copied {loaded[t]} rows but the manifest has {want}")
        return loaded

    def merge(self) -> None:
        self._exec("BEGIN", label="begin")
        try:
            self._run_file("03_merge.sql")
        except Exception:
            self._exec("ROLLBACK", label="rollback")
            raise
        self._exec("COMMIT", label="commit")

    def validate(self) -> List[Tuple[str, int]]:
        results = [(n, int(r[0][0])) for n, r in self._run_file("04_validation.sql", fetch=True)]
        bad = [(n, v) for n, v in results if v]
        if bad:
            raise LoadError("warehouse validation failed: " + "; ".join(f"{n}={v}" for n, v in bad))
        return results

    def publish(self, manifest: dict) -> None:
        self._run_file("05_views.sql")
        rows_json = json.dumps(manifest.get("rows", {}))
        self._exec(f"MERGE INTO {self.db}.DWH.ETL_BATCH_LOG t USING (SELECT %s AS BATCH_ID, %s AS LOAD_MODE, %s AS STATUS, "
                   "TO_TIMESTAMP_NTZ(%s) AS MAX_TS, %s AS ROWS_JSON) s ON t.BATCH_ID = s.BATCH_ID "
                   "WHEN MATCHED THEN UPDATE SET STATUS = s.STATUS, ROWS_JSON = s.ROWS_JSON, LOADED_AT = CURRENT_TIMESTAMP() "
                   "WHEN NOT MATCHED THEN INSERT (BATCH_ID, LOAD_MODE, STATUS, MAX_PURCHASE_TS, ROWS_JSON) "
                   "VALUES (s.BATCH_ID, s.LOAD_MODE, s.STATUS, s.MAX_TS, s.ROWS_JSON)",
                   (manifest["batch_id"], manifest["mode"], "LOADED", manifest.get("max_purchase_ts"), rows_json),
                   label="log batch")
        self._exec(f"MERGE INTO {self.db}.DWH.ETL_WATERMARK t USING (SELECT %s AS PIPELINE, TO_TIMESTAMP_NTZ(%s) AS TS, %s AS BATCH_ID) s "
                   "ON t.PIPELINE = s.PIPELINE WHEN MATCHED AND (t.LAST_PURCHASE_TS IS NULL OR s.TS > t.LAST_PURCHASE_TS) THEN UPDATE SET "
                   "LAST_PURCHASE_TS = s.TS, LAST_BATCH_ID = s.BATCH_ID, UPDATED_AT = CURRENT_TIMESTAMP() "
                   "WHEN NOT MATCHED THEN INSERT (PIPELINE, LAST_PURCHASE_TS, LAST_BATCH_ID, UPDATED_AT) "
                   "VALUES (s.PIPELINE, s.TS, s.BATCH_ID, CURRENT_TIMESTAMP())",
                   (PIPELINE, manifest.get("max_purchase_ts"), manifest["batch_id"]), label="advance watermark")
        if self.state_file and not self.dry:
            sys.path.insert(0, os.path.join(os.path.dirname(SQL_DIR), "..", "spark"))
            import dwh_state
            dwh_state.advance(manifest.get("max_purchase_ts"), manifest["batch_id"], self.state_file)

    def run(self, manifest: dict, export_dir: str) -> dict:
        self.bootstrap()
        staged = self.stage_batch(manifest, export_dir)
        self.merge()
        checks = self.validate()
        self.publish(manifest)
        return {"batch_id": manifest["batch_id"], "staged_rows": staged, "validation_checks": len(checks), "plan_steps": len(self.plan)}


def read_manifest(export_dir: str, batch_id: Optional[str]) -> dict:
    if not batch_id:
        with open(os.path.join(export_dir, "latest.json"), encoding="utf-8") as fh:
            batch_id = json.load(fh)["batch_id"]
    with open(os.path.join(export_dir, batch_id, "manifest.json"), encoding="utf-8") as fh:
        return json.load(fh)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    e = os.environ.get
    ap.add_argument("--export-dir", default=e("DWH_EXPORT_DIR", "exports/dwh"))
    ap.add_argument("--batch-id")
    ap.add_argument("--database", default=e("SNOWFLAKE_DATABASE", "SUPPLY_CHAIN_DWH"))
    ap.add_argument("--warehouse", default=e("SNOWFLAKE_WAREHOUSE", "SUPPLY_CHAIN_WH"))
    ap.add_argument("--state-file", default=e("DWH_STATE_FILE", "state/dwh_watermark.json"))
    ap.add_argument("--dry-run", action="store_true", help="print the plan; no connection is opened")
    a = ap.parse_args(argv)
    manifest = read_manifest(a.export_dir, a.batch_id)
    conn = None if a.dry_run else connect_from_env()
    try:
        res = SnowflakeLoader(conn, a.database, a.warehouse, dry_run=a.dry_run, state_file=a.state_file).run(manifest, a.export_dir)
        log.info("loaded: %s", json.dumps(res))
        return 0
    except LoadError as exc:
        log.error("%s", exc)
        return 3
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    sys.exit(main())
