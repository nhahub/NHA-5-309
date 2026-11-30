# Architecture

![architecture](architecture.png)

Two independent processing paths share the same source data and the same HDFS lake.

| Path | Flow | Latency | Serves |
|---|---|---|---|
| **Phase A + Pipeline 1** (real time) | Olist CSV → CSV→JSON → Kafka producer → Kafka → **Spark Structured Streaming** → serving store (+ HDFS history) → **Streamlit** | seconds | operations monitoring |
| **Pipeline 2** (batch / DWH) | HDFS → **Spark batch** → staging Parquet → **Snowflake** (stage → STAGING → MERGE → DWH star schema) → **Power BI** | scheduled (Airflow) | analytics, history |

## Responsibilities (no duplicated logic)
| Component | Owns | Does *not* do |
|---|---|---|
| `src/sc/entities.py`, `ingestion/csv_to_json.py` | field lists, envelope, lossless CSV→JSON | typing/cleaning |
| `ingestion/producer.py` | replay order, delivery guarantees, DLQ routing of malformed rows | business rules |
| `ingestion/consumer.py` | audit archive (landing JSONL), message validation, DLQ | aggregation |
| `streaming/transforms.py`, `stream_job.py` | parsing, validation, dedup, windowed KPIs | storage of the warehouse |
| `spark/dwh_*.py` | ALL batch transformations, star schema, validation, manifest | loading Snowflake |
| `src/sc/snowflake_loader.py` + `snowflake/dwh/*.sql` | PUT/COPY, MERGE, post-load validation, watermark | transformations |
| `airflow/dags/supply_chain_batch.py` | ordering, retries, scheduling, skip-without-credentials | any transformation |
| `src/sc/dwh_model.py` | single model registry → Spark schema, Snowflake DDL/MERGE/validation SQL, Power BI model, data-model doc | — |

## Phase A – Kafka integration
* **CSV → JSON** (`csv_to_json.py`): lossless — every field kept as the original *string* (leading zeros, decimals intact); empty cell → `null` (reversible). Envelope: `event_id` (sha256 of entity + canonical payload ⇒ deterministic, content-addressed), `entity`, `source_file`, `row_number`, `produced_at`, `schema_version`, `payload` (original columns).
* **Topics:** `orders`, `order_items`, `order_payments`, `order_reviews` (streamed), `customers`, `sellers`, `products` (reference), `dead_letter`. 3 partitions; key = natural key ⇒ per-entity ordering.
* **Producer:** chronological replay (items/payments follow their order, reviews at creation time), `--rate` events/s, `acks=all` + idempotence, bounded retries, back-pressure handling, wait-for-broker with back-off, delivery callbacks counting success/failure, malformed CSV rows → DLQ, `--resume` state file, `--inject-invalid` for demos, `--file-sink` for broker-less runs.
* **Consumer (archiver):** UTF-8 → JSON → envelope/payload validation; valid → `landing/<entity>/…jsonl`, invalid → `_rejected` + DLQ topic; offsets committed manually **after** the batch is flushed (at-least-once, duplicates removable by `event_id`); transient broker errors → keep polling (librdkafka reconnects), fatal → exit non-zero so the container restarts.
* **Delivery verification:** `ingestion/verify_delivery.py` compares CSV rows to landed events (count + content hash, per entity).

## Pipeline 1 – Spark Structured Streaming
* Reads Kafka (`startingOffsets=earliest`, `maxOffsetsPerTrigger`, `failOnDataLoss=false`), explicit envelope schema, `from_json` ⇒ malformed JSON gives NULL struct, every field via `try_cast` ⇒ bad values become NULL, never exceptions.
* **Validation** produces a *reason string* (missing field, bad timestamp, negative price, unknown status, score out of range …); rejected events go to `quarantine` (Parquet) and are counted in `kpi_quality`.
* **Dedup** on `event_id` with watermark (`dropDuplicatesWithinWatermark`), so at-least-once delivery does not double count.
* **Enrichment:** stream-static joins with customers (state) and products/translation (category) read from the reference CSVs.
* **KPIs (1-minute tumbling windows, `update` mode):** orders by status/state (late, delivery days), items/revenue/freight by category & seller state, payments by type, reviews by score, data-quality counters, latest orders.
* **Delivery rule:** identical to the batch `with_delivery_flags` (late = delivered date > estimated date).
* **Fault tolerance:** one checkpoint per query (HDFS in Docker), Kafka offsets in the checkpoint, any query failure ends the app non-zero → Docker restarts from the checkpoint.
* **Storage decision.** *HDFS vs another layer for the streaming output?* HDFS is the right place for the **immutable history** (valid events + quarantine, partitioned Parquet; checkpoints) but a poor serving layer (small files, no point lookups, no upserts). The dashboard therefore reads **small KPI aggregates from a SQLite serving store** written by `foreachBatch` as upserts of the *absolute* current value of every changed window (not increments), so replaying a micro-batch after a failure rewrites the same values; `stream_progress` records the last batch per query. No new infrastructure (SQLite ships with Python); replace with PostgreSQL by swapping `streaming/serving_store.py` if multiple writers are needed.
* **Dashboard:** Streamlit, 4 tabs (Operations, Sales, Customers & payments, Data quality & pipeline), 6 KPI cards, auto-refresh via `st.fragment(run_every=…)`, graceful empty state.

## Pipeline 2 – Spark batch → Snowflake → Power BI
1. **Read** the 9 datasets with explicit types from `SUPPLY_CHAIN_BASE` (`hdfs://…/supply-chain` or `file://…`).
2. **Triage** (`dwh_transform.clean_sources`): rules per dataset, exact reasons, duplicate removal by natural key; rejected rows kept in `_rejected` with the original record. Orphan items/payments/reviews (no order) are rejected; missing product/seller/customer map to the Unknown member.
3. **Build** 7 dimensions + 4 facts ([DATA_MODEL.md](DATA_MODEL.md)), deterministic surrogate keys, `ROW_HASH`.
4. **Stage** Parquet to `<staging>/<batch_id>/<table>` (HDFS in Docker) **and re-read it** to validate exactly what was written: schema vs registry, PK null/unique, FK integrity, source→staging reconciliation (row counts, Σprice, Σfreight, Σpayments), cross-fact consistency, business sanity. Any FAIL ⇒ exit 2, nothing published.
5. **Publish** `exports/dwh/<batch>/…` + `manifest.json` (+ `latest.json`).
6. **Load** (`snowflake_loader`): idempotent DDL → `PUT` → `COPY INTO STAGING.STG_*` (row counts must equal the manifest) → one-transaction `MERGE` (insert new keys, update only changed `ROW_HASH`) → validation SQL (all 52 statements must return 0) → views → `ETL_BATCH_LOG` → **watermark last**.
7. **Incremental loading:** `--mode incremental` reads `state/dwh_watermark.json` (max purchase timestamp of the last *fully loaded* batch) and re-processes `lookback_days` (default 60) before it, because orders change after purchase; MERGE makes the overlap harmless. Dimensions are always complete (small). The watermark is advanced only by the loader (after validation) or by `--commit-watermark` for warehouse-less runs ⇒ a failed load re-processes the same slice.

### Staging layer decision: Snowflake (internal stage + `STAGING` schema), not MinIO
* HDFS already is the data lake and Snowflake is already provisioned (earlier work created `RAW_STAGE`, file formats and schemas).
* MinIO would add a third storage tier and a service to operate while providing nothing Snowflake internal stages do not (durable file staging, `COPY INTO`, `MATCH_BY_COLUMN_NAME`, purge/retention).
* Staging therefore has two layers with distinct roles: validated Parquet on HDFS (replayable system of record of each batch) and `STAGING.STG_*` (landing tables for one batch).
* Revisit MinIO only if Snowflake must be avoided for raw landing (cost/egress rules) or an external-stage/Snowpipe flow is needed.

### Orchestration
`supply_chain_batch_dwh` (`@daily`, no catch-up, one active run): `qa_validate_sources → build_dwh → should_load_snowflake → load_snowflake → pipeline_done`, with `gold_analytics` (existing Gold jobs) in parallel. Parameters: `mode`, `lookback_days`, `qa_enforce`. Without Snowflake credentials the load task is *skipped* (visible in the UI) and the validated batch stays in `exports/dwh`. The streaming path is a long-running service and is not scheduled by Airflow.

## Failure modes handled
| Failure | Behaviour |
|---|---|
| Broker down at producer start | wait with back-off; librdkafka reconnects later |
| Malformed CSV row / JSON / field | DLQ (producer, consumer) or quarantine with reason (Spark); never crashes the stream |
| Duplicate delivery | `event_id` dedup (stream), natural-key dedup (batch), MERGE (warehouse) |
| Spark streaming crash | restart from checkpoint; a replayed micro-batch overwrites the same absolute window values (idempotent) |
| Batch validation failure | exit 2, batch not published, watermark untouched |
| Snowflake `COPY` row mismatch / MERGE error / post-load violation | abort; MERGE transaction rolled back; watermark untouched; re-run is safe |
| Missing credentials | explicit error naming the variables (never values); dry-run needs none |
