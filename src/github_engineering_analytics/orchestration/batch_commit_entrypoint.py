"""Typer adapter that lets a Databricks wheel task finish an incremental batch."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated

import typer
from pyspark.sql import SparkSession

from github_engineering_analytics.orchestration.batch_commit import (
    compare_and_commit,
)
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)

app = typer.Typer(
    add_completion=False,
    help="Compare the candidate with the full build and commit the positions.",
)


def _get_or_create_spark() -> SparkSession:
    """Return the active Databricks Spark session for a wheel task."""
    spark = SparkSession.builder.getOrCreate()
    # The position repository only accepts timestamps in a UTC session.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def compare_and_commit_main(*, catalog: str, run_id: str) -> None:
    """Run the last batch step inside the Databricks job."""
    results = compare_and_commit(
        _get_or_create_spark(),
        config=IncrementalBatchConfig(catalog=catalog, run_id=run_id),
        now=datetime.now(UTC),
    )
    # The job log is where an operator reads the comparison.
    for result in results:
        print("COMPARE", result)


@app.callback(invoke_without_command=True)
def _run_cli(
    catalog: Annotated[str, typer.Option()],
    run_id: Annotated[str, typer.Option("--run-id")],
) -> None:
    """Map the wheel parameters onto the call."""
    compare_and_commit_main(catalog=catalog, run_id=run_id)


def cli() -> None:
    """Run the Typer adapter for the published wheel."""
    app(standalone_mode=False)
