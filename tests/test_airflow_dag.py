"""DAG structure tests. Needs apache-airflow (isolated venv in CI):  <venv>/bin/python -m pytest tests/test_airflow_dag.py"""
import os

import pytest

try:                                    # skipped (not failed) where Airflow is absent or unusable
    from airflow.models import DagBag
except Exception as exc:                # noqa: BLE001
    pytest.skip(f"apache-airflow not usable here: {type(exc).__name__}", allow_module_level=True)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(os.path.join(ROOT, "airflow", "dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.get_dag("supply_chain_batch_dwh")


def test_tasks_and_dependencies(dag):
    assert set(dag.task_ids) == {"qa_validate_sources", "build_dwh", "should_load_snowflake", "load_snowflake",
                                 "gold_analytics", "pipeline_done"}
    up = lambda t: {x.task_id for x in dag.get_task(t).upstream_list}  # noqa: E731
    assert up("build_dwh") == {"qa_validate_sources"} and up("gold_analytics") == {"qa_validate_sources"}
    assert up("load_snowflake") == {"should_load_snowflake"} and up("should_load_snowflake") == {"build_dwh"}
    assert up("pipeline_done") == {"load_snowflake", "gold_analytics"}
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.default_args["retries"] >= 1


def test_dag_has_no_logic_of_its_own_only_calls_project_scripts(dag):
    cmds = {t.task_id: t.bash_command for t in dag.tasks if hasattr(t, "bash_command")}
    assert "dwh_build.py" in cmds["build_dwh"] and "snowflake_loader" in cmds["load_snowflake"]
    assert "read_and_validate.py" in cmds["qa_validate_sources"]
    for script in ("spark/dwh_build.py", "spark/read_and_validate.py", "spark/verify_gold.py", "src/sc/snowflake_loader.py"):
        assert os.path.exists(os.path.join(ROOT, script)), script
    assert not any(k in c for c in cmds.values() for k in ("PASSWORD", "password"))      # no secrets in task definitions


def test_load_is_skipped_without_credentials(monkeypatch, dag):
    for k in list(os.environ):
        if k.startswith("SNOWFLAKE_"):
            monkeypatch.delenv(k)
    assert dag.get_task("should_load_snowflake").python_callable() is False
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "a"); monkeypatch.setenv("SNOWFLAKE_USER", "u"); monkeypatch.setenv("SNOWFLAKE_PASSWORD", "x")
    assert dag.get_task("should_load_snowflake").python_callable() is True
