# Technical Audit — DEPI Real-Time Supply Chain Monitoring Platform

Audited: repository `clambonn/Real-Time-Supply-Chain-Monitoring-Platform` (HEAD 74d4f6d), static inspection.
Not possible in the audit sandbox: Docker, a Kafka broker, HDFS, SQL Server, Snowflake, the Olist CSVs
(`Data/` is git-ignored; Kaggle, Apache mirrors and Maven Central are unreachable). Nothing below marked
"verified" was executed by this audit; "verified" only means verified by the Spark phase report's own local run.

## 1. Status matrix
| Component | Status | Evidence / finding |
|---|---|---|
| CSV cleaning notebooks | Implemented, not re-run | notebooks/*.ipynb; Data/ not in repo |
| SQL Server source DB (`SupplyChain_Source`) | Implemented, unverified | SQL/01-03; only `orders` table; watermark table |
| SQL Server DWH (`SupplyChain_DWH`) | Partial | `create_dwh.sql`: staging.stg_orders + small star (fact_orders only); no items/payments/reviews/seller/geo |
| HDFS (docker-compose.hadoop.yml) | Implemented, unverified | NameNode+DataNode on apache/hadoop:3.5.0, 1 replica |
| Spark batch (spark/) | Implemented, verified locally only | 51 Gold checks passed on local FS; HDFS run pending (per Docs/Spark_Phase_Report.md) |
| Kafka broker (root compose) | Implemented, unverified | apache/kafka:4.1.1, KRaft, INTERNAL/EXTERNAL listeners, 3 partitions |
| Kafka producer/consumer | Partial / fragile | see section 2 |
| Snowflake bronze/silver/gold SQL | Partial | manual PUT + COPY; no Spark/HDFS path; no surrogate keys/FKs; views only |
| Spark Structured Streaming | **Missing** | no code |
| Streamlit dashboard | **Missing** | no code |
| Airflow | **Missing** (task assumes it exists) | no DAGs, no compose service |
| Power BI | **Missing** | no .pbix / model doc |
| Tests | Partial | only spark/verify_gold.py; no Kafka/streaming/DWH tests |
| Docs | Partial | README mixes Kafka-consumer text (Windows paths) and Spark; Arabic run notes with stray `[cite: n]` artifacts |

## 2. Defects found
1. **Two conflicting Kafka compose files**: root `docker-compose.kafka.yml` (4.1.1, dual listener) vs `Kafka/Kafka order streaming/docker-compose.yml` (`latest`, localhost-only listener, SA password hardcoded). Keep the root one; retire the other.
2. **Hardcoded host/credentials/Windows-only auth**: `DESKTOP-4RIU2UD\SQLEXPRESS`, `Trusted_Connection=yes`, `SA_PASSWORD=YourStrong@Passw0rd`, ODBC Driver 17. Violates the env-var rule and cannot run in Docker/Linux.
3. **Producer streams only 4 of 8 order columns** (drops approved/carrier/delivered/estimated) yet consumer expects 8 -> delivery timestamps never reach staging. Contradicts "preserve all fields".
4. **Producer is a one-shot bulk reader of SQL Server**, not a replay stream; only the `orders` entity; no CSV->JSON step, no other topics, no DLQ, no reconnect logic, producer never reads CSV.
5. **Consumer commits SQL Server then Kafka offset, but invalid messages are only printed and then committed (lost)**; no DLQ; no reconnect; `sp_insert_stg_order` does check-then-insert (race-prone, no MERGE).
6. **Duplicate root `consumer.py` + `requirements.txt`** (pyodbc/kafka-python only) while `Kafka/` has a different consumer using SQLAlchemy that is not in requirements.
7. **Snowflake path is disconnected from the pipeline**: CSVs are PUT manually; Spark never writes to Snowflake. Silver rebuilt with `CREATE OR REPLACE` (no incremental load). Dimensions lack surrogate keys; no `FACT_SHIPMENTS` at item grain with FKs; geography dimension absent; `ETL_WATERMARK` exists but unused.
8. **Spark** is hard-wired to `master("local[*]")` and HDFS only; no Snowflake connector, no streaming, Silver paths assume `Data/cleaned` mounted at `/data`.
9. `.gitignore` excludes `.env` but there is no `.env.example`; `docker-compose.hadoop.yml` mounts `./Data` which is not in the repo (undocumented prerequisite).
10. Redundant: duplicate EDA notebooks in `Docs/` and `notebooks/` (products_eda, sellers_eda identical sizes).

## 3. Staging decision (MinIO vs Snowflake)
Use **Snowflake internal stage + `BRONZE`/staging schema**. Reasons: already provisioned (`RAW_STAGE`, file formats), HDFS already is the data lake, MinIO would add a third storage tier with no capability Snowflake stages lack. Spark writes Parquet staging on HDFS, then `PUT`/`COPY INTO` (or Spark-Snowflake connector) into Snowflake staging.

## 4. Streaming storage decision
Streaming aggregates -> **Parquet/Delta-less files on a local/HDFS path are poor for a live dashboard** (small files, no point lookups). Recommended: Spark `foreachBatch` upserting aggregates into a lightweight serving store the dashboard can query (SQLite/PostgreSQL, or Parquet + checkpoint on HDFS for replay/audit). Streamlit reads the serving store; HDFS keeps the immutable processed history.

## 5. Retain / modify / remove
- **Retain**: Spark jobs + `common.py` + `verify_gold.py`; Hadoop compose; root Kafka compose; notebooks; snowflake/setup + bronze DDL.
- **Modify**: producer/consumer (env vars, full schema, DLQ, reconnect); `create_dwh.sql` / Snowflake silver+gold (surrogate keys, FKs, incremental MERGE); README.
- **Remove (needs your approval)**: `Kafka/Kafka order streaming/docker-compose.yml` (hardcoded password, redundant), root `consumer.py` (superseded), `Kafka Run.txt` artifacts, duplicate notebooks in `Docs/`.

## 6. Completion estimate (honest)
Cleaning 90% | HDFS 70% | Spark batch 70% (HDFS run unverified) | Kafka 30% | Snowflake DWH 35% | Streaming 0% | Streamlit 0% | Airflow 0% | Power BI 0% | Docs 35%.
**Overall ≈ 35%.** Remaining ≈ 65% (streaming+dashboard ≈ 25%, DWH+Spark→Snowflake ≈ 20%, Kafka rework ≈ 8%, Airflow/Power BI/tests/docs ≈ 12%).

## 7. Blockers for end-to-end verification
No Docker/Kafka/HDFS/Snowflake/Power BI and no Olist data in the build environment (see top). Code can be written and unit-tested with synthetic Olist-shaped data; true end-to-end evidence must be produced on your machine.

## 8. Resolution status (added after implementation - see TEST_REPORT.md for evidence)
| Finding | Resolution |
|---|---|
| Two conflicting Kafka compose files; hardcoded SQL Server host/password; Windows auth | Superseded by one `docker-compose.yml`; credentials only via `.env`/environment; originals in `legacy/` (moved, not deleted) |
| Producer sent 4 of 8 order columns; one entity only; no CSV->JSON step | Lossless CSV->JSON for 7 entities (envelope + all original fields), 8 topics, chronological replay, DLQ, retries, resume (tested) |
| Consumer lost invalid messages, no DLQ/reconnect | Validating consumer, DLQ topic, `_rejected` archive, offsets committed after flush, transient/fatal error handling (tested with fakes) |
| No Spark Structured Streaming / dashboard | Implemented and tested (file source); Kafka source implemented, not run against a broker |
| Snowflake path manual (PUT/COPY by hand, CREATE OR REPLACE, no keys/FKs) | Registry-driven DDL, staging, MERGE (hash change detection), validation SQL, loader with transaction + watermark; executed in DuckDB, not on Snowflake |
| No Airflow | DAG written and **executed** with Airflow 2.10.5 (`dags test`) |
| No Power BI | Semantic model + DAX + spec (not opened in Desktop) |
| Spark hard-wired to `local[*]` | `SPARK_MASTER`, `SPARK_SHUFFLE_PARTITIONS`, `set_base()` (backward compatible) |
| Redundant duplicates / obsolete files | Moved to `legacy/` with `git mv` (history preserved); nothing deleted |
Completion: all required components are implemented and tested to the extent the environment allowed. The external-service integrations (Docker, Kafka broker, HDFS, Snowflake, Power BI Desktop) are implemented but have NOT been executed against the real services, so they are not counted as verified.
