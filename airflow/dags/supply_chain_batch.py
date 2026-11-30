"""Batch pipeline orchestration:  HDFS -> Spark batch -> staging -> Snowflake DWH.

The DAG ONLY orchestrates.  Every transformation lives in the Spark scripts and every warehouse statement in
`snowflake/dwh/*.sql`, so nothing is implemented twice:

    qa_validate_sources ──► build_dwh ──► should_load_snowflake ──► load_snowflake ──┐
            └────────────► gold_analytics ───────────────────────────────────────────┴─► pipeline_done

* qa_validate_sources  spark/read_and_validate.py  (QA gate on the 9 source datasets; fails on FAIL)
* build_dwh            spark/dwh_build.py          (clean + star schema + validation + manifest; fails => nothing published)
* load_snowflake       src.sc.snowflake_loader     (PUT/COPY/MERGE/validate; advances the watermark LAST)
* gold_analytics       existing Gold jobs + verify_gold.py (independent of the DWH path)

Run parameters (Trigger DAG w/ config):  mode = incremental | full,  lookback_days,  qa_enforce = 1 | 0
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator

PROJECT = os.environ.get("PROJECT_DIR", "/opt/project")
PY = os.environ.get("PYTHON_BIN", "python")
ENV = {
    "PYTHONPATH": f"{PROJECT}:{PROJECT}/spark",
    "SUPPLY_CHAIN_BASE": os.environ.get("SUPPLY_CHAIN_BASE", "hdfs://namenode:9000/supply-chain"),
    "SPARK_MASTER": os.environ.get("SPARK_MASTER", "local[*]"),
    "DWH_EXPORT_DIR": os.environ.get("DWH_EXPORT_DIR", f"{PROJECT}/exports/dwh"),
    "DWH_STATE_FILE": os.environ.get("DWH_STATE_FILE", f"{PROJECT}/state/dwh_watermark.json"),
    "DWH_REPORT_DIR": os.environ.get("DWH_REPORT_DIR", f"{PROJECT}/reports/dwh"),
    "SPARK_REPORT_DIR": os.environ.get("SPARK_REPORT_DIR", f"{PROJECT}/reports/spark"),
    "HADOOP_USER_NAME": os.environ.get("HADOOP_USER_NAME", "hadoop"),
}


def _snowflake_configured(**_) -> bool:
    """Skip (visibly, not fail) the load when no Snowflake credentials were provided; the staging output is kept."""
    ok = bool(os.environ.get("SNOWFLAKE_ACCOUNT") and os.environ.get("SNOWFLAKE_USER")
              and (os.environ.get("SNOWFLAKE_PASSWORD") or os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")))
    if not ok:
        print("Snowflake credentials not configured -> load skipped; the validated batch stays in the export directory.")
    return ok


default_args = {"owner": "data-engineering", "retries": 2, "retry_delay": timedelta(minutes=5),
                "retry_exponential_backoff": True, "execution_timeout": timedelta(hours=2)}

with DAG(
    dag_id="supply_chain_batch_dwh",
    description="HDFS -> Spark batch -> Snowflake staging -> dimensional DWH (Power BI source)",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"mode": Param("incremental", enum=["incremental", "full"]),
            "lookback_days": Param(60, type="integer", minimum=0),
            "qa_enforce": Param("1", enum=["1", "0"])},
    tags=["supply-chain", "batch", "snowflake"],
    doc_md=__doc__,
) as dag:

    qa = BashOperator(task_id="qa_validate_sources", cwd=f"{PROJECT}/spark", append_env=True,
                      env={**ENV, "QA_ENFORCE": "{{ params.qa_enforce }}"},
                      bash_command=f"{PY} read_and_validate.py")

    build = BashOperator(task_id="build_dwh", cwd=PROJECT, append_env=True, env=ENV,
                         bash_command=f"{PY} spark/dwh_build.py --mode {{{{ params.mode }}}} "
                                      f"--lookback-days {{{{ params.lookback_days }}}} --batch-id {{{{ ts_nodash }}}}")

    gate = ShortCircuitOperator(task_id="should_load_snowflake", python_callable=_snowflake_configured)

    load = BashOperator(task_id="load_snowflake", cwd=PROJECT, append_env=True, env=ENV,
                        bash_command=f"{PY} -m src.sc.snowflake_loader --batch-id {{{{ ts_nodash }}}}")

    gold = BashOperator(task_id="gold_analytics", cwd=f"{PROJECT}/spark", append_env=True, env=ENV,
                        bash_command=" && ".join(f"{PY} {s}.py" for s in (
                            "delivery_performance", "seller_performance", "product_category", "payment_analysis", "verify_gold")))

    done = EmptyOperator(task_id="pipeline_done", trigger_rule="none_failed_min_one_success")

    qa >> [build, gold]
    build >> gate >> load >> done
    gold >> done
