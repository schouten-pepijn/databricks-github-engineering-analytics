"""Last task of the incremental batch job: compare, commit, clean up.

The order is the point. The consumer positions move only after the candidate
equals the full build. When the comparison fails, nothing is committed and the
per-run schemas are kept, so the difference can be inspected.
"""

from __future__ import annotations

from datetime import datetime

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
from github_engineering_analytics.orchestration.gold_candidate_compare import (
    TableComparison,
    compare_gold_candidate,
)
from github_engineering_analytics.orchestration.incremental_batch import (
    CONSUMER_NAME,
)
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)


def compare_and_commit(
    spark: SparkSession,
    *,
    config: IncrementalBatchConfig,
    now: datetime,
) -> list[TableComparison]:
    """Commit the pinned versions of this run if the candidate is correct."""
    silver = config.silver
    versions = DeltaBatchInputRepository(spark, config.control).get(config.run_id)

    # Raises on any difference, so nothing below runs.
    results = compare_gold_candidate(
        spark,
        catalog=config.catalog,
        candidate_schema=config.candidate_schema,
        full_schema=config.full_schema,
    )

    # Only the two change-feed tables have a consumer position.
    tables = (silver.silver_issues_table, silver.silver_issue_labels_table)
    DeltaCdfConsumerPositionRepository(spark, config.control).commit_positions(
        CONSUMER_NAME,
        {table: versions[table] for table in tables},
        config.run_id,
        now,
    )

    # Both names are built by the config and start with github_analytics_s5_.
    for schema in (config.frozen_schema, config.full_schema):
        name = quote_multipart_identifier(f"{config.catalog}.{schema}")
        _ = spark.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")
    return results
