"""Typer adapter that lets a Databricks wheel task prepare an incremental batch."""

from __future__ import annotations

from typing import Annotated

import typer
from pyspark.sql import SparkSession

from github_engineering_analytics.orchestration.batch_prepare import prepare_batch
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)

app = typer.Typer(
    add_completion=False,
    help="Pin the input of an incremental Gold batch and write its workset.",
)


def _get_or_create_spark() -> SparkSession:
    """Return the active Databricks Spark session for a wheel task."""
    return SparkSession.builder.getOrCreate()


def parse_baseline(
    config: IncrementalBatchConfig, issues: str, labels: str
) -> dict[str, int] | None:
    """Turn the two job parameters into a baseline, or None when both are empty."""
    issues, labels = issues.strip(), labels.strip()
    if not issues and not labels:
        return None
    if not issues or not labels:
        raise ValueError("pass both baseline_issues and baseline_labels, or neither")
    return {
        config.silver.silver_issues_table: int(issues),
        config.silver.silver_issue_labels_table: int(labels),
    }


def prepare_batch_main(
    *,
    catalog: str,
    run_id: str,
    baseline_issues: str = "",
    baseline_labels: str = "",
) -> None:
    """Run the prepare step inside the Databricks job."""
    config = IncrementalBatchConfig(catalog=catalog, run_id=run_id)
    result = prepare_batch(
        _get_or_create_spark(),
        config=config,
        baseline=parse_baseline(config, baseline_issues, baseline_labels),
    )
    # The job log is where an operator reads what was pinned.
    print(result)


@app.callback(invoke_without_command=True)
def _run_cli(
    catalog: Annotated[str, typer.Option()],
    run_id: Annotated[str, typer.Option("--run-id")],
    baseline_issues: Annotated[str, typer.Option("--baseline_issues")] = "",
    baseline_labels: Annotated[str, typer.Option("--baseline_labels")] = "",
) -> None:
    """Map the wheel parameters onto the prepare call.

    The two baselines are job parameters. Databricks passes job parameters to a
    wheel task under their own names (with an underscore), unlike
    named_parameters such as --run-id. They are empty except on the first run.
    """
    prepare_batch_main(
        catalog=catalog,
        run_id=run_id,
        baseline_issues=baseline_issues,
        baseline_labels=baseline_labels,
    )


def cli() -> None:
    """Run the Typer adapter for the published wheel."""
    app(standalone_mode=False)
