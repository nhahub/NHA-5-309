# Real-Time Supply Chain Monitoring Platform

End-to-end data-engineering platform on the **Olist Brazilian e-commerce** dataset (DEPI graduation project):

* **Pipeline 1 – real time:** CSV → JSON → **Kafka** → **Spark Structured Streaming** → serving store → **Streamlit** dashboard
* **Pipeline 2 – batch / warehouse:** **HDFS** → **Spark batch** → staging → **Snowflake** star schema → **Power BI**
* **Airflow** orchestrates the batch path. Everything is configured through environment variables (no secrets in the repo).

![architecture](Docs/architecture.png)

Design and decisions: [Docs/ARCHITECTURE.md](Docs/ARCHITECTURE.md) · model: [Docs/DATA_MODEL.md](Docs/DATA_MODEL.md) · **what was actually tested (and what was not): [Docs/TEST_REPORT.md](Docs/TEST_REPORT.md)** · original audit: [Docs/TECHNICAL_AUDIT.md](Docs/TECHNICAL_AUDIT.md)

---------------------------------------------------------------------------------------------------

## 1. Prerequisites
| Need | For |
|---|---|
| Docker Desktop (Compose v2) | the full stack (HDFS, Kafka, Spark jobs, dashboard, Airflow) – recommended on Windows |
| Python 3.12 + Java 17 (or 21) | running/testing without Docker (Linux/macOS/WSL2; native Windows additionally needs Hadoop `winutils` for Spark) |
| The Olist CSVs in `Data/raw/` (9 original files) and `Data/cleaned/` (`olist_orders_cleaned.csv`, `olist_order_payments_cleaned.csv`, `olist_order_reviews_cleaned.csv`) | real runs. No dataset? generate a synthetic one (see 2.A) |
| Snowflake account, Power BI Desktop | only for the warehouse load / dashboards |

Internet access from the containers is required once: Docker images, PyPI, and Spark resolves `spark-sql-kafka-0-10_2.13` from Maven Central (cached in the `ivy_cache` volume).

## 2. Run it

### A. No Docker – local end-to-end run on synthetic data (≈ 5 min)
```bash
python -m venv .venv && source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
bash scripts/e2e_local.sh                                    # or: make e2e
```
It generates 1 500 synthetic orders (with deliberate dirt), replays them through the real producer code (file sink instead of Kafka), runs the Spark streaming job, prints the dashboard KPIs, runs the Spark batch (full + incremental), executes the real Snowflake SQL in DuckDB and prints the loader plan. Use your own data with `DATA_DIR=/path/to/Data bash scripts/e2e_local.sh`.

### B. Docker – full stack
```bash
cp .env.example .env                       # Snowflake values only needed for step 5
# data: put the CSVs in Data/raw and Data/cleaned   -- or generate synthetic ones:
python -m src.sc.datagen --out Data --orders 5000 --seed 42

docker compose up -d --build              # 1. HDFS + Kafka; creates HDFS dirs, uploads ./Data, creates topics
docker compose --profile streaming up -d --build     # 2. producer, consumer, Spark streaming, dashboard
#   dashboard  http://localhost:8501      HDFS UI  http://localhost:9870
docker compose --profile batch run --rm batch-dwh    # 3. Spark batch -> validated star schema -> exports/dwh/<batch>
docker compose --profile batch run --rm spark-gold   # 4. (optional) original Gold analytics + verify_gold
docker compose --profile batch run --rm load-snowflake   # 5. staging -> Snowflake (needs SNOWFLAKE_* in .env)
docker compose --profile airflow up -d --build       # 6. Airflow UI http://localhost:8080 (DAG: supply_chain_batch_dwh)
docker compose logs airflow | grep -i password       #    generated admin password (standalone mode)
docker compose --profile streaming --profile batch --profile airflow down      # stop
```
Verify delivery after the producer finished: `docker compose run --rm consumer python -m ingestion.verify_delivery --csv-dir /app/Data/raw --landing /app/landing --allow-missing 0`.
The `load-snowflake` step can be previewed without credentials: `python -m src.sc.snowflake_loader --dry-run`.

### C. Snowflake
Set in `.env`: `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, and `SNOWFLAKE_PASSWORD` **or** `SNOWFLAKE_PRIVATE_KEY_PATH` (+ `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`); optional `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE` (default `SUPPLY_CHAIN_WH`), `SNOWFLAKE_DATABASE` (default `SUPPLY_CHAIN_DWH`).
The first load runs `snowflake/dwh/00_setup.sql` (warehouse, database, schemas `STAGING`/`DWH`, file format, internal stage): the role needs `CREATE WAREHOUSE/DATABASE` once; otherwise create those objects beforehand and grant `USAGE` + `CREATE TABLE/VIEW/STAGE/FILE FORMAT` on the two schemas. Re-runs are idempotent. The old manual bronze/silver/gold scripts are in `legacy/`.

### D. Power BI
See [powerbi/README.md](powerbi/README.md): connection file, semantic model (tables, relationships, 27 DAX measures), theme and the 4-page report specification.

## 3. Tests
```bash
pip install -r requirements-dev.txt
python -m pytest tests -q                  # ~10-15 min on 1 CPU: includes real Spark runs
make test-fast                             # seconds: Kafka client logic, SQL, loader, Power BI consistency
# Airflow DAG tests need Airflow, install it in a separate venv (see Docs/TEST_REPORT.md):
<venv>/bin/python -m pytest tests/test_airflow_dag.py
```
Spark batch/streaming tests use synthetic Olist-shaped data (`src/sc/datagen.py`, deterministic, with injected duplicates/orphans/negative prices) and recompute the expected KPIs independently with pandas.

## 4. Repository layout
```
docker-compose.yml  Makefile  .env.example  requirements*.txt
docker/             Dockerfiles (app, dashboard, airflow), hdfs-init.sh, kafka-init.sh
src/sc/             entities (field registry), settings, datagen, dwh_model (warehouse registry), snowflake_loader, duckdb_emulator
ingestion/          csv_to_json, producer, consumer, verify_delivery
streaming/          transforms (pure Spark), stream_job, serving_store (SQLite)
dashboard/          Streamlit app + query layer
spark/              batch: common, read_and_validate, Gold analytics, verify_gold (original) + dwh_transform/build/validate/state (new)
snowflake/dwh/     generated DDL, MERGE, validation, views (scripts/gen_snowflake_sql.py)
airflow/dags/       supply_chain_batch.py
powerbi/            semantic model (TMDL), measures.dax, theme, .pbids, report spec
scripts/            e2e_local.sh, SQL / Power BI / diagram / doc generators
tests/              pytest suite       Docs/  documentation        notebooks/, SQL/  original cleaning notebooks and SQL Server scripts
legacy/             superseded prototype (moved with git mv, nothing deleted)
```
Generated files (`snowflake/dwh/*.sql`, `powerbi/SupplyChain.SemanticModel`, `Docs/DATA_MODEL.md`, `Docs/architecture.*`) come from `scripts/gen_*.py`; tests fail if they are stale – change `src/sc/dwh_model.py`, then run `make sql` and `python scripts/gen_powerbi_model.py`.

## 5. Configuration (environment variables)
| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` (`kafka:29092` in compose) | broker |
| `PRODUCER_RATE` | `20` | events/second (0 = unthrottled) |
| `SUPPLY_CHAIN_BASE` | `hdfs://namenode:9000/supply-chain` | lake root (`file:///…` for local) |
| `SERVING_DB_PATH` | `serving/serving.db` | dashboard store |
| `DWH_MODE`, `DWH_LOOKBACK_DAYS`, `DWH_EXPORT_DIR`, `DWH_STATE_FILE` | `full`, `60`, `exports/dwh`, `state/dwh_watermark.json` | batch build |
| `SNOWFLAKE_*` | – | see 2.C |

## 6. Known limitations / external requirements
See [Docs/TEST_REPORT.md](Docs/TEST_REPORT.md) §"Not tested" – in short: Docker/Kafka/HDFS/Snowflake/Power BI could not run in the build environment, so those integrations are implemented and unit/emulation-tested but **not executed against the real services**. Power BI visuals (`.pbix`) are specified, not authored.
