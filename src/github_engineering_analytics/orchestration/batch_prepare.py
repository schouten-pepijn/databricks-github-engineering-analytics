"""First task of the incremental batch job: pin the input and write the workset.

Order: read the Silver versions, plan the change ranges, freeze the four Silver
tables at those versions, write the changed-Issue workset, then record the
versions. Nothing moves a consumer position here; the last task does that.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pyspark.sql import SparkSession

from github_engineering_analytics.common.delta_contracts import (
    quote_multipart_identifier,
)
from github_engineering_analytics.control.batch_input_repository import (
    DeltaBatchInputRepository,
)
from github_engineering_analytics.control.cdf_consumer_position_repository import (
    DeltaCdfConsumerPositionRepository,
)
from github_engineering_analytics.orchestration.incremental_batch import (
    CONSUMER_NAME,
    is_idle,
    plan_ranges,
)
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)
from github_engineering_analytics.orchestration.silver_freeze import (
    SILVER_TABLES,
    freeze_silver,
)
from github_engineering_analytics.orchestration.workset_table import write_workset
from github_engineering_analytics.silver.changed_issues import (
    KEY_COLUMNS,
    changed_issue_keys,
)


@dataclass(frozen=True)
class PrepareResult:
    """What the prepare task did."""

    idle: bool
    workset_rows: int
    versions: Mapping[str, int]


def latest_version(spark: SparkSession, table: str) -> int:
    """Return the newest Delta version of a table."""
    row = (
        spark.sql(f"DESCRIBE HISTORY {quote_multipart_identifier(table)}")
        .agg({"version": "max"})
        .collect()[0]
    )
    return int(row[0])


def prepare_batch(
    spark: SparkSession,
    *,
    config: IncrementalBatchConfig,
    baseline: Mapping[str, int] | None = None,
) -> PrepareResult:
    """Freeze the input of one batch and write its workset.

    ``baseline`` names the two change-feed tables and is only allowed on the
    first run, when no position is stored yet.
    """
    silver = config.silver
    issues = silver.silver_issues_table
    issue_labels = silver.silver_issue_labels_table

    positions = DeltaCdfConsumerPositionRepository(spark, config.control)
    positions.ensure_table()
    inputs = DeltaBatchInputRepository(spark, config.control)
    inputs.ensure_table()

    # Keyed by short name for freeze_silver, by full name everywhere else.
    short = {
        name: latest_version(spark, f"{config.catalog}.{silver.silver_schema}.{name}")
        for name in SILVER_TABLES
    }
    versions = {
        f"{config.catalog}.{silver.silver_schema}.{name}": version
        for name, version in short.items()
    }
    current = {table: versions[table] for table in (issues, issue_labels)}

    stored = positions.get_positions(CONSUMER_NAME)
    idle = is_idle(stored, current)
    # Planned before anything is written, so a refused batch leaves no trace.
    ranges = (
        {} if idle else plan_ranges(stored=stored, baseline=baseline, current=current)
    )

    _ = freeze_silver(
        spark,
        catalog=config.catalog,
        label=config.label,
        source_schema=silver.silver_schema,
        versions=short,
    )

    if idle:
        # The later tasks still run; an empty workset changes nothing.
        keys = spark.table(issues).select(*KEY_COLUMNS).limit(0)
    else:
        keys = changed_issue_keys(
            spark,
            issues_table=issues,
            issues_range=ranges[issues],
            issue_labels_table=issue_labels,
            issue_labels_range=ranges[issue_labels],
        )
    workset_rows = write_workset(
        spark, keys, catalog=config.catalog, schema=config.workset_schema
    )

    inputs.save(config.run_id, versions)
    return PrepareResult(idle=idle, workset_rows=workset_rows, versions=versions)
