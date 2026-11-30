# Test report

Date of execution: 2026-11-29 · Environment: Linux sandbox, 1 vCPU / 4 GB RAM, Python 3.12.3, Java 21 (OpenJDK; the Docker images use Java 17),
PySpark **4.3.0**, Streamlit 1.67, DuckDB 2.0.1, sqlglot 30.x, confluent-kafka 2.16.2, snowflake-connector-python 5.2.0, Apache Airflow **2.10.5** (isolated venv).
Raw logs: [`Docs/evidence/`](evidence/).

**All data used was synthetic** (`src/sc/datagen.py`: Olist-shaped, deterministic, deliberately dirty). The real Olist CSVs were not available in the build environment (not in the repository, Kaggle unreachable).

## 1. Summary
| Suite | Result |
|---|---|
| `pytest tests` (main environment) | **61 passed, 1 skipped, 0 failed** in 4 min 39 s ([log](evidence/pytest_full_run.txt)) |
| `tests/test_airflow_dag.py` (the skipped one; needs Airflow) in an Airflow 2.10.5 venv | **3 passed** ([log](evidence/airflow_dag_tests.txt)) |
| Real DAG execution (`airflow dags test supply_chain_batch_dwh`, mode=full) | DagRun **successful**; `qa_validate_sources`, `build_dwh`, `gold_analytics` SUCCESS; `load_snowflake` skipped by design (no credentials) ([log](evidence/airflow_dag_run_summary.txt)) |
| Local end-to-end script `scripts/e2e_local.sh` (1 500 orders) | **E2E OK**, exit 0 ([log](evidence/e2e_local_run.log)) |
| Original Spark phase (`spark/run_pipeline.sh`) on clean synthetic lake | QA **83 PASS / 0 FAIL**; Gold verification **51 passed, 0 failed** ([summary](evidence/spark_gold_pipeline_summary.txt)) |
| DWH validation, 2 000 dirty orders + Airflow run + e2e run | **81 PASS / 0 WARN / 0 FAIL** each ([e2e](evidence/dwh_validation_e2e_full.md), [airflow](evidence/dwh_validation_airflow_run.md)) |

## 2. What the 62 tests verify
| File (tests) | Verified behaviour | How |
|---|---|---|
| `test_ingestion.py` (13) | CSV→JSON lossless for all 7 entities; deterministic content-addressed `event_id`; invalid rows flagged; producer→consumer→verify_delivery round trip; rate limiting; injected corrupt messages rejected not lost; tampering detected by checksum; DLQ reasons; delivery failures captured; `--resume` does not resend; consumer survives transient errors and stops on fatal; **offsets committed only after flush**; broker-less `--file-sink` path preserves every original field | real producer/consumer code with **in-memory fakes of confluent-kafka** (no broker) |
| `test_streaming.py` (7) | Spark Structured Streaming run on a file source with 3 % corrupted events: dedup of orders, every message accounted for (valid + rejected = sent), revenue equals source for valid items (after the exact-duplicate rows), late-delivery KPI consistency, quarantine with reasons + Parquet history, **restart from checkpoint does not double count**, every query wrote progress | real Spark 4.3.0 |
| `test_dashboard.py` (5) | KPI summary equals the serving tables; all 12 chart queries return data; missing DB handled; the Streamlit app renders (6 KPI cards, 4 tabs); empty-state message | real streaming output + Streamlit `AppTest` (headless, **not** a browser) |
| `test_dwh_batch.py` (11) | 11 tables match the model registry; reject trail equals the injected dirty rows exactly; sales facts and delivery KPIs equal an **independent pandas recomputation from the CSVs**; unknown members and orphan-product mapping; PK uniqueness / FK integrity re-checked independently; itemless orders kept; incremental slice = orders ≥ watermark−30 d with identical row hashes; first incremental run = full load; watermark never moves backwards; **validator detects deliberately corrupted data** (bad FK, duplicate PK, lost rows) | real Spark, 2 builds |
| `test_snowflake.py` (20) | committed SQL equals generated SQL; every statement parses with sqlglot's **Snowflake dialect**; DDL declares every PK/FK of the model; **MERGE/validation/view SQL executed in DuckDB** on the real Spark output: full load clean (52 validation statements → 0), idempotent re-merge and overlapping incremental batch create no duplicates and rewrite nothing, changed row updated + new row inserted (and nothing else touched), validation SQL detects a broken warehouse, view row counts/revenue equal the independent calculation; loader control flow with a fake connection: step order, single transaction, watermark last, **abort before watermark on validation failure**, **rollback on MERGE error**, row-count mismatch after COPY fatal, dry-run needs no credentials, missing-credentials message names variables not values; no secrets in the repository | sqlglot + DuckDB + fake connection |
| `test_powerbi.py` (5) | generated TMDL/DAX up to date; relationships reference real columns; exactly one active date path per fact, no ambiguous paths, no fact-to-fact relationships; every DAX column/measure reference and every `USERELATIONSHIP` resolves; partitions point at the right Snowflake objects; JSON artefacts valid | static consistency checks |
| `test_airflow_dag.py` (3, venv) | DAG imports without errors; task graph/dependencies; retries/catch-up/concurrency; DAG calls project scripts only and contains no secrets; load skipped without credentials | Airflow 2.10.5 `DagBag` |

## 3. End-to-end numbers (e2e run, 1 500 synthetic orders, 2 % events corrupted on purpose)
| | Orders | Revenue | Notes |
|---|---|---|---|
| Producer | 6 293 events sent, 116 corrupted | | 0 delivery failures |
| Streaming KPIs (dashboard) | 1 477 | 196 296.67 | 118 messages quarantined (1.9 %) – hence ≈1.3 % lower than the warehouse |
| Warehouse (full + incremental, in DuckDB) | 1 500 shipments | 198 838.95 | 52 validation statements, 0 violations after both batches |
The difference between the two paths is exactly the deliberately corrupted events that the streaming validation rejects; the batch path reads the clean files.

## 4. Defects found by the tests and fixed
1. Generator produced cancelled orders with neither items nor payment, which real Olist data never does → the existing Gold check `payment_order ≥ orders` failed. Generator fixed (the check is valid for real data).
2. `drop("ORDER_ID")` also dropped `order_id` because Spark resolves column names case-insensitively (fact builders) → join column aliased.
3. `Decimal` + `float` mix in the validator → normalised sums.
4. Streaming reconciliation test ignored the 3 exact-duplicate item rows the generator injects (the job correctly de-duplicates them) → test formula corrected, derived from the data.
5. Test-harness issues (not product defects): FK-stripping regex, DuckDB connection attribute, UTC-aware Parquet timestamps in pandas.
6. The existing QA validator correctly **fails** on the dirty dataset (duplicates, negative price, orphans); the new DWH build quarantines those rows instead, and the DAG exposes `qa_enforce` to choose.

## 5. NOT tested / not verified (be aware)
| Area | Status |
|---|---|
| **Docker**: image builds, `docker compose up`, init jobs, healthchecks, Airflow container | Not run (no Docker). Compose file is YAML-valid and its `depends_on` graph resolves; everything else unverified. |
| **Real Kafka broker** | Not run. Client logic tested against in-memory fakes. Spark `--source kafka` code path and the Maven package `spark-sql-kafka-0-10_2.13:4.3.0` were **not exercised** (transformations are shared with the tested file source). Offsets/consumer-group behaviour on a real broker is untested. |
| **HDFS** (`hdfs://` paths, checkpoints on HDFS, `hdfs-init.sh`) | Not run; all Spark runs used `file://`. |
| **Snowflake** | Not run (no account). `PUT`, `COPY INTO … MATCH_BY_COLUMN_NAME`, key-pair auth and real constraint behaviour are untested. SQL logic was verified via sqlglot (Snowflake dialect) and DuckDB execution. Parquet timestamps are written as `TIMESTAMP_MICROS` for Snowflake compatibility but not confirmed by a real `COPY`. |
| **Power BI** | Model/DAX/Power Query generated and statically checked; **not opened in Power BI Desktop**; report visuals (.pbix) are specified, not built. DAX results were not evaluated by a DAX engine. |
| **Real Olist data** | Not available. The earlier team's report states the Spark phase passed 51 checks on the real data; this was not re-run. Scale/performance (≈100 k orders) untested. |
| Browser rendering of Streamlit; long-running streaming (days), broker restarts, network partitions | Not tested. |
| Native Windows execution; Java 17 (tested on Java 21) | Not tested. |
