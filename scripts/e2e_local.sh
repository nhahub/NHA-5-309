#!/usr/bin/env bash
# Local end-to-end run WITHOUT Docker/Kafka/HDFS/Snowflake, on synthetic Olist data (or your own: set DATA_DIR).
# Exercises the real code of every stage; the transport/warehouse substitutions are listed in docs/TEST_REPORT.md.
#   bash scripts/e2e_local.sh            # ~5-8 min on a small machine
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
WORK="${E2E_DIR:-/tmp/sc_e2e}"; ORDERS="${ORDERS:-1500}"
export PYTHONPATH="$PWD:$PWD/spark" SPARK_MASTER="local[2]" SPARK_SHUFFLE_PARTITIONS=4
rm -rf "$WORK"; mkdir -p "$WORK"
DATA_DIR="${DATA_DIR:-$WORK/Data}"
step() { printf '\n================ %s ================\n' "$*"; }

step "0. synthetic Olist data ($ORDERS orders) -> $DATA_DIR"
[ -d "$DATA_DIR/raw" ] || $PY -m src.sc.datagen --out "$DATA_DIR" --orders "$ORDERS" --seed 42 | cut -c1-200

step "A1. CSV -> JSON -> producer (file sink instead of Kafka), 2% corrupted events injected"
$PY -m ingestion.producer --csv-dir "$DATA_DIR/raw" --file-sink "$WORK/stream_in" --inject-invalid 0.02 \
    --state-file "$WORK/producer_state.json" --failed-file "$WORK/producer_failed.jsonl" 2>&1 | tail -2

step "B1. Spark Structured Streaming -> serving store (+ parquet history, quarantine)"
$PY streaming/stream_job.py --source files --input-dir "$WORK/stream_in" --static-dir "$DATA_DIR/raw" \
    --checkpoint-root "$WORK/checkpoints" --output-root "$WORK/stream_output" --serving-db "$WORK/serving.db" --once 2>&1 | tail -3
step "B2. Dashboard KPIs read from the serving store"
SERVING_DB_PATH="$WORK/serving.db" $PY - <<'PYEOF'
import os, json
from dashboard import queries as Q
k = Q.kpi_summary(Q.connect(os.environ["SERVING_DB_PATH"]))
print(json.dumps({a: round(b, 3) for a, b in k.items()}, indent=1))
PYEOF

step "C1. Spark batch -> validated star schema (full load, watermark committed)"
$PY spark/dwh_build.py --base "file://$DATA_DIR" --staging-root "file://$WORK/staging" --export-dir "$WORK/export" \
    --report-dir "$WORK/reports" --state-file "$WORK/state/dwh_watermark.json" --mode full --batch-id full1 --commit-watermark 2>&1 | grep -E "validation:|published"
step "C2. Spark batch -> incremental load (slice since watermark - 30d)"
$PY spark/dwh_build.py --base "file://$DATA_DIR" --staging-root "file://$WORK/staging" --export-dir "$WORK/export" \
    --report-dir "$WORK/reports" --state-file "$WORK/state/dwh_watermark.json" --mode incremental --lookback-days 30 --batch-id incr1 2>&1 | grep -E "validation:|published"
step "C3. Warehouse load: real snowflake/dwh/*.sql executed in DuckDB (Snowflake emulation), then KPIs"
$PY - "$WORK" <<'PYEOF'
import sys, json
from src.sc.duckdb_emulator import DuckWarehouse
work = sys.argv[1]; w = DuckWarehouse(work + "/warehouse.duckdb")
for b in ("full1", "incr1"):
    w.stage(work + "/export", b); w.merge()
    v = w.violations(); print(f"batch {b}: merged; validation checks={len(v)} violations={sum(v.values())}")
w.create_views()
print("rows:", {t: w.count(t) for t in ("DIM_CUSTOMER", "DIM_PRODUCT", "FACT_SHIPMENTS", "FACT_ORDER_ITEMS", "FACT_PAYMENTS", "FACT_REVIEWS")})
print("KPIs:", w.execute("SELECT ROUND(SUM(PRICE),2) revenue, COUNT(DISTINCT ORDER_ID) orders, ROUND(SUM(IS_LATE)*1.0/SUM(IS_DELIVERED),4) late_rate FROM DWH.VW_SALES").fetchall())
print("Top categories:", w.execute("SELECT CATEGORY, ROUND(SUM(PRICE),0) FROM DWH.VW_SALES GROUP BY 1 ORDER BY 2 DESC LIMIT 3").fetchall())
PYEOF
step "C4. Snowflake loader plan (dry-run: no connection opened)"
$PY -m src.sc.snowflake_loader --export-dir "$WORK/export" --batch-id full1 --dry-run 2>&1 | grep -cE "exec " | xargs echo "statements in the load plan:"

echo; echo "E2E OK - artefacts in $WORK"
