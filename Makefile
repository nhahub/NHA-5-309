# Convenience targets. Everything also works with the plain commands shown in README.md.
PY ?= python3
DATA ?= Data
ORDERS ?= 5000

.PHONY: help datagen test test-fast up streaming batch down sql e2e
help:
	@grep -E '^[a-z-]+:' Makefile | cut -d: -f1 | tr '\n' ' '; echo

datagen:           ## synthetic Olist-shaped data (only needed when the real dataset is not at ./Data)
	$(PY) -m src.sc.datagen --out $(DATA) --orders $(ORDERS) --seed 42

sql:               ## regenerate snowflake/dwh/*.sql from the model registry
	$(PY) scripts/gen_snowflake_sql.py

test:              ## full test-suite (real Spark runs, ~10 min on 1 CPU)
	$(PY) -m pytest tests -q

test-fast:         ## everything except the Spark-heavy tests
	$(PY) -m pytest tests/test_ingestion.py tests/test_snowflake.py -q -k "not full_load and not idempotent and not changed_rows and not detects_broken and not views_and_kpis"

up:                ## HDFS + Kafka + init jobs
	docker compose up -d --build

streaming:         ## producer + consumer + Spark streaming + dashboard (http://localhost:8501)
	docker compose --profile streaming up -d --build

batch:             ## Spark batch -> staging (then: docker compose --profile batch run --rm load-snowflake)
	docker compose --profile batch run --rm batch-dwh

down:
	docker compose --profile streaming --profile batch --profile airflow down

e2e:               ## local end-to-end run without Docker (synthetic data): scripts/e2e_local.sh
	bash scripts/e2e_local.sh
