"""Typer adapter that lets a Databricks wheel task run the Auto Loader stream."""

from __future__ import annotations

from typing import Annotated

import typer
from pyspark.sql import SparkSession

from github_engineering_analytics.bronze.autoloader_ingest import ingest_landing

app = typer.Typer(
    add_completion=False,
    help="Load the landed issue files into the scratch Bronze table.",
)


def _get_or_create_spark() -> SparkSession:
    """Return the active Databricks Spark session for a wheel task."""
    return SparkSession.builder.getOrCreate()


@app.callback(invoke_without_command=True)
def _run_cli(catalog: Annotated[str, typer.Option()]) -> None:
    """Map the wheel parameter onto the ingest call."""
    table = ingest_landing(_get_or_create_spark(), catalog=catalog)
    print("AUTOLOADER done:", table)


def cli() -> None:
    """Run the Typer adapter for the published wheel."""
    app(standalone_mode=False)
