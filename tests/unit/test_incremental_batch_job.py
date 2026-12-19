"""The job file repeats schema names that the Python code also builds."""

from pathlib import Path
from typing import Any

import yaml

from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)

JOB_FILE = Path(__file__).parents[2] / "resources" / "incremental_batch.job.yml"
RUN_ID = "{{job.run_id}}"


def _tasks() -> dict[str, Any]:
    job = yaml.safe_load(JOB_FILE.read_text(encoding="utf-8"))
    tasks = job["resources"]["jobs"]["github_incremental_batch"]["tasks"]
    return {task["task_key"]: task for task in tasks}


def _config_name(attribute: str) -> str:
    """Return a schema name of the config, with the job's run id placeholder."""
    config = IncrementalBatchConfig(catalog="x_test", run_id="123")
    return str(getattr(config, attribute)).replace("123", RUN_ID)


def test_the_tasks_run_in_order_and_commit_comes_last() -> None:
    tasks = _tasks()

    assert list(tasks) == [
        "prepare",
        "build_full",
        "build_candidate",
        "compare_and_commit",
    ]
    order = list(tasks)
    for previous, task in zip(order, order[1:], strict=False):
        assert tasks[task]["depends_on"] == [{"task_key": previous}]


def test_the_dbt_builds_use_the_schema_names_of_the_config() -> None:
    tasks = _tasks()
    full = tasks["build_full"]["dbt_task"]["commands"][0]
    candidate = tasks["build_candidate"]["dbt_task"]["commands"][0]

    for command in (full, candidate):
        assert f'"silver_schema": "{_config_name("frozen_schema")}"' in command
    assert f'"gold_output_schema": "{_config_name("full_schema")}"' in full
    assert f'"gold_output_schema": "{_config_name("candidate_schema")}"' in candidate
    assert f'"workset_schema": "{_config_name("workset_schema")}"' in candidate


def test_the_commit_task_gets_no_pushed_down_job_parameters() -> None:
    task = _tasks()["compare_and_commit"]["python_wheel_task"]

    assert "named_parameters" not in task
    assert task["parameters"][0::2] == ["--catalog", "--run-id"]
