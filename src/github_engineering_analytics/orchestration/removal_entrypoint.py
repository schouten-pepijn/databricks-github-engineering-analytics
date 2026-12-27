"""Typer adapter that lets a Databricks wheel task record removed Issues."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated

import typer
from pyspark.sql import SparkSession

from github_engineering_analytics.api.client import GitHubClient
from github_engineering_analytics.orchestration.entrypoint import (
    FullLoadSettings,
    resolve_github_token,
)
from github_engineering_analytics.orchestration.removal_recording import (
    record_removals,
)

app = typer.Typer(
    add_completion=False,
    help="Record the Issues that GitHub no longer lists.",
)


def _get_or_create_spark() -> SparkSession:
    """Return the active Databricks Spark session for a wheel task."""
    spark = SparkSession.builder.getOrCreate()
    # The writer only accepts timestamps in a UTC session.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


@app.callback(invoke_without_command=True)
def _run_cli(
    catalog: Annotated[str, typer.Option()],
    owner: Annotated[str, typer.Option()],
    repository: Annotated[str, typer.Option()],
    token_secret_scope: Annotated[str, typer.Option("--token-secret-scope")],
    token_secret_key: Annotated[str, typer.Option("--token-secret-key")],
    run_id: Annotated[str, typer.Option("--run-id")],
) -> None:
    """Map the wheel parameters onto the recording call."""
    spark = _get_or_create_spark()
    token = resolve_github_token(
        settings=FullLoadSettings(
            catalog=catalog,
            owner=owner,
            repository=repository,
            github_token_secret_scope=token_secret_scope,
            github_token_secret_key=token_secret_key,
        ),
        spark=spark,
    )
    result = record_removals(
        spark,
        GitHubClient(token=token),
        catalog=catalog,
        owner=owner,
        repository=repository,
        run_id=run_id,
        now=datetime.now(UTC),
    )
    print(result)


def cli() -> None:
    """Run the Typer adapter for the published wheel."""
    app(standalone_mode=False)
