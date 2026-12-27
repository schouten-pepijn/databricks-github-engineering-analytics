"""Append-only evidence that GitHub no longer lists an Issue.

A removal is an observation, like a Bronze Issue row: rows are never changed or
deleted. Whether an Issue counts as removed follows from comparing its newest
removal with its newest observation, so an Issue that comes back is live again
without touching this table, and a rebuild gives the same answer.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar, final

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.common.delta_contracts import (
    quote_multipart_identifier,
    require_utc_spark_session,
)


@dataclass(frozen=True)
class IssueRemoval:
    """One confirmed answer that an Issue is gone."""

    repository_owner: str
    repository_name: str
    issue_id: int
    issue_number: int
    status: int
    observed_at: datetime
    run_id: str

    def __post_init__(self) -> None:
        if self.observed_at.tzinfo is None or self.observed_at.utcoffset() is None:
            raise ValueError("observed_at must be timezone-aware")
        if not self.run_id.strip():
            raise ValueError("run_id must not be empty")


@final
class DeltaIssueRemovalWriter:
    """Append removals and tell which Issues are currently removed."""

    _ROW_SCHEMA: ClassVar[StructType] = StructType(
        [
            StructField("repository_owner", StringType(), nullable=False),
            StructField("repository_name", StringType(), nullable=False),
            StructField("issue_id", LongType(), nullable=False),
            StructField("issue_number", LongType(), nullable=False),
            StructField("status", IntegerType(), nullable=False),
            StructField("observed_at", TimestampType(), nullable=False),
            StructField("run_id", StringType(), nullable=False),
        ]
    )

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        """Bind the writer to one Spark session and catalog."""
        self._spark = spark
        self._schema_name = f"{config.catalog}.{config.bronze_schema}"
        self._table_name = config.bronze_issue_removals_table
        self._observations_table = config.bronze_issues_table

    def ensure_table(self) -> None:
        """Create the Bronze schema and the removals table when absent."""
        _ = self._spark.sql(
            "CREATE SCHEMA IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._schema_name)}"
        )
        # Keep this in sync with _ROW_SCHEMA above.
        _ = self._spark.sql(
            "CREATE TABLE IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._table_name)} ("
            + "repository_owner STRING NOT NULL, "
            + "repository_name STRING NOT NULL, "
            + "issue_id BIGINT NOT NULL, "
            + "issue_number BIGINT NOT NULL, "
            + "status INT NOT NULL, "
            + "observed_at TIMESTAMP NOT NULL, "
            + "run_id STRING NOT NULL"
            + ") USING DELTA"
        )

    def removed_ids(self, owner: str, repository: str) -> set[int]:
        """Return the Issues whose newest removal is after their newest sighting."""
        # Compared inside Spark, so no timestamp is converted to local time.
        rows = self._spark.sql(
            "SELECT r.issue_id FROM ("
            + "SELECT issue_id, max(observed_at) AS removed_at "
            + f"FROM {quote_multipart_identifier(self._table_name)} "
            + "WHERE repository_owner = :owner AND repository_name = :repository "
            + "GROUP BY issue_id) r "
            + "LEFT JOIN ("
            + "SELECT issue_id, max(_ingested_at) AS seen_at "
            + f"FROM {quote_multipart_identifier(self._observations_table)} "
            + "WHERE repository_owner = :owner AND repository_name = :repository "
            + "GROUP BY issue_id) o USING (issue_id) "
            + "WHERE o.seen_at IS NULL OR r.removed_at > o.seen_at",
            args={"owner": owner, "repository": repository},
        ).collect()
        return {int(row["issue_id"]) for row in rows}

    def append(self, removals: Sequence[IssueRemoval]) -> None:
        """Append removals in one Delta commit."""
        if not removals:
            return
        require_utc_spark_session(self._spark, operation="writing issue removals")
        rows = [
            (
                removal.repository_owner,
                removal.repository_name,
                removal.issue_id,
                removal.issue_number,
                removal.status,
                removal.observed_at.astimezone(UTC),
                removal.run_id,
            )
            for removal in removals
        ]
        self._spark.createDataFrame(rows, schema=self._ROW_SCHEMA).write.format(
            "delta"
        ).mode("append").saveAsTable(self._table_name)
