"""Destructively empty the known GitHub analytics tables in a confirmed catalog."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated

import typer
from databricks.connect import DatabricksSession
from loguru import logger
from pyspark.sql import SparkSession

from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.common.delta_contracts import (
    quote_multipart_identifier,
)

_TEST_CATALOG_ENVIRONMENT_VARIABLE = "DATABRICKS_TEST_CATALOG"
_TEST_CONFIRMATION_ENVIRONMENT_VARIABLE = "CONFIRM_TEST_CATALOG_RESET"
_DEV_CATALOG_ENVIRONMENT_VARIABLE = "DATABRICKS_DEV_CATALOG"
_DEV_CONFIRMATION_ENVIRONMENT_VARIABLE = "CONFIRM_DEV_CATALOG_RESET"
_SUPPORTED_ENVIRONMENT_VARIABLE_PAIRS = frozenset(
    {
        (
            _TEST_CATALOG_ENVIRONMENT_VARIABLE,
            _TEST_CONFIRMATION_ENVIRONMENT_VARIABLE,
        ),
        (
            _DEV_CATALOG_ENVIRONMENT_VARIABLE,
            _DEV_CONFIRMATION_ENVIRONMENT_VARIABLE,
        ),
    }
)

# Gold relations are dbt models, so their names are defined by dbt rather than by
# PipelineConfig. A relation that does not exist in a catalog (for example the
# TEST-only smoke model) is skipped, exactly like any other absent table.
_GOLD_RELATIONS = (
    "dim_date",
    "dim_repository",
    "dim_user",
    "dim_label",
    "bridge_issue_label",
    "fact_issue",
    "smoke_connection",
)

# The daily snapshot models are dbt-owned too, but they live in their own schema
# (see dbt_project.yml: +schema: github_analytics_snapshot). They are reset with
# the Gold relations under --include-all, and never by the default reset.
_SNAPSHOT_SCHEMA = "github_analytics_snapshot"
_SNAPSHOT_RELATIONS = (
    "snapshot_day_coverage",
    "fact_issue_daily_snapshot",
    "bridge_issue_label_daily_snapshot",
)

# These options select an approved variable pair only. ``main`` still verifies
# the matching confirmation value before opening a Spark session or truncating.
app = typer.Typer(
    add_completion=False,
    help="Destructively empty known GitHub analytics tables in a confirmed catalog.",
)


@dataclass(frozen=True)
class CatalogResetResult:
    """Report the known tables that were truncated or absent during a reset."""

    truncated_tables: tuple[str, ...]
    skipped_tables: tuple[str, ...]


def reset_catalog(
    *,
    spark: SparkSession,
    catalog: str,
    include_all: bool = False,
) -> CatalogResetResult:
    """Truncate only the known project tables in one explicitly supplied catalog.

    By default only the Python-owned tables are reset. ``include_all`` also
    truncates the dbt-owned Gold relations and the replay manifests.
    """
    config = PipelineConfig(
        catalog=_require_single_identifier(catalog, environment_variable="catalog")
    )
    truncated_tables: list[str] = []
    skipped_tables: list[str] = []

    for table_name in _known_table_names(config, include_all=include_all):
        # Skipping an absent table keeps the reset usable on a catalog that is
        # only partly built (for example DEV, which has no replay manifests).
        if not spark.catalog.tableExists(table_name):
            skipped_tables.append(table_name)
            logger.bind(catalog=catalog, table_name=table_name).info(
                "Skipped absent table during catalog reset."
            )
            continue

        # TRUNCATE removes every row but keeps the table and its Delta history, so
        # time travel to older versions still works until the retention window ends.
        _ = spark.sql(f"TRUNCATE TABLE {quote_multipart_identifier(table_name)}")
        truncated_tables.append(table_name)
        logger.bind(catalog=catalog, table_name=table_name).info(
            "Truncated table during catalog reset."
        )

    return CatalogResetResult(
        truncated_tables=tuple(truncated_tables),
        skipped_tables=tuple(skipped_tables),
    )


def main(
    environment: Mapping[str, str] | None = None,
    *,
    catalog_environment_variable: str = _TEST_CATALOG_ENVIRONMENT_VARIABLE,
    confirmation_environment_variable: str = _TEST_CONFIRMATION_ENVIRONMENT_VARIABLE,
    include_all: bool = False,
) -> CatalogResetResult:
    """Reset one confirmed DEV or test catalog through Databricks Connect."""
    settings = os.environ if environment is None else environment
    catalog = _require_confirmed_catalog(
        settings,
        catalog_environment_variable=catalog_environment_variable,
        confirmation_environment_variable=confirmation_environment_variable,
    )
    spark = _get_or_create_spark(settings)
    result = reset_catalog(spark=spark, catalog=catalog, include_all=include_all)

    logger.bind(
        catalog=catalog,
        include_all=include_all,
        truncated_tables=result.truncated_tables,
        skipped_tables=result.skipped_tables,
    ).info("Completed destructive catalog reset.")

    return result


# The reset command historically accepted options without a subcommand; retain
# that shape so existing Taskfile calls continue to work.
@app.callback(invoke_without_command=True)
def _run_cli(
    catalog_environment_variable: Annotated[
        str,
        typer.Option("--catalog-environment-variable"),
    ] = _TEST_CATALOG_ENVIRONMENT_VARIABLE,
    confirmation_environment_variable: Annotated[
        str,
        typer.Option("--confirmation-environment-variable"),
    ] = _TEST_CONFIRMATION_ENVIRONMENT_VARIABLE,
    include_all: Annotated[
        bool,
        typer.Option(
            "--include-all",
            help="Also truncate the dbt-owned Gold relations and replay manifests.",
        ),
    ] = False,
) -> None:
    """Map explicit CLI options onto the confirmed-catalog reset boundary."""
    _ = main(
        catalog_environment_variable=catalog_environment_variable,
        confirmation_environment_variable=confirmation_environment_variable,
        include_all=include_all,
    )


def cli() -> None:
    """Run the Typer adapter used by the catalog-reset command."""
    app()


def _require_confirmed_catalog(
    environment: Mapping[str, str],
    *,
    catalog_environment_variable: str,
    confirmation_environment_variable: str,
) -> str:
    """Read one supported catalog only after a matching explicit confirmation."""
    environment_variable_pair = (
        catalog_environment_variable,
        confirmation_environment_variable,
    )
    if environment_variable_pair not in _SUPPORTED_ENVIRONMENT_VARIABLE_PAIRS:
        raise ValueError("Unsupported catalog reset environment-variable pair.")

    catalog = environment.get(catalog_environment_variable, "").strip()
    confirmation = environment.get(confirmation_environment_variable)

    if not catalog:
        raise ValueError(f"{catalog_environment_variable} is required.")

    _ = _require_single_identifier(catalog, catalog_environment_variable)

    # Two-key safety: the catalog name has to be typed twice, as the target and
    # as the confirmation. A stale shell variable then cannot reset the wrong one.
    if confirmation != catalog:
        raise ValueError(
            f"Set {confirmation_environment_variable} exactly to "
            + f"{catalog_environment_variable} before resetting catalog data."
        )

    return catalog


def _get_or_create_spark(environment: Mapping[str, str]) -> SparkSession:
    """Create a remote Databricks Connect session using local test settings."""
    profile = environment.get("DATABRICKS_CONFIG_PROFILE", "databricks-dev")
    cluster_id = environment.get("DATABRICKS_CLUSTER_ID", "").strip()
    builder = DatabricksSession.builder.profile(profile)

    if cluster_id:
        builder = builder.clusterId(cluster_id)
    else:
        builder = builder.serverless()

    return builder.getOrCreate()


def _known_table_names(
    config: PipelineConfig,
    *,
    include_all: bool = False,
) -> tuple[str, ...]:
    """Return only tables whose live reset behavior is currently supported.

    Entities still under construction are added only after their persistence
    and test-cleanup semantics are complete. ``include_all`` adds the dbt-owned
    Gold relations, the daily snapshot relations and the replay manifests, which
    the default reset leaves alone. V2-min replay tables are never listed here:
    remove them by exact name.
    """
    python_owned_tables = (
        config.bronze_issues_table,
        config.silver_issues_table,
        config.silver_users_table,
        config.silver_labels_table,
        config.silver_issue_labels_table,
        config.watermark_table,
        config.pipeline_runs_table,
        # Evidence about the Bronze rows, so it is emptied together with them.
        config.bronze_issue_removals_table,
    )
    if not include_all:
        return python_owned_tables

    gold_tables = tuple(
        f"{config.catalog}.{config.gold_schema}.{relation}"
        for relation in _GOLD_RELATIONS
    )
    snapshot_tables = tuple(
        f"{config.catalog}.{_SNAPSHOT_SCHEMA}.{relation}"
        for relation in _SNAPSHOT_RELATIONS
    )
    return (
        *python_owned_tables,
        *gold_tables,
        *snapshot_tables,
        config.replay_manifest_table,
    )


def _require_single_identifier(identifier: str, environment_variable: str) -> str:
    """Reject multipart or blank catalog names before generating SQL."""
    if not identifier or "." in identifier:
        raise ValueError(f"{environment_variable} must be one non-empty catalog name.")

    return identifier


if __name__ == "__main__":
    cli()
