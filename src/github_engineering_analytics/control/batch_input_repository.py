"""Delta persistence for the Silver versions one incremental batch was built from."""

from __future__ import annotations

from collections.abc import Mapping
from typing import ClassVar, final

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.common.delta_contracts import (
    quote_multipart_identifier,
)


@final
class DeltaBatchInputRepository:
    """Remember which Silver versions a batch run was pinned to.

    The grain is one row per ``(run_id, source_table)``. The prepare task writes
    the rows and the last task reads them, so both work on exactly the same
    input. A run's input never changes: saving again with other versions fails.
    """

    _ROW_SCHEMA: ClassVar[StructType] = StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("source_table", StringType(), nullable=False),
            StructField("version", LongType(), nullable=False),
        ]
    )

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        """Bind the repository to one Spark session and control schema."""
        self._spark = spark
        self._schema_name = f"{config.catalog}.{config.control_schema}"
        self._table_name = f"{self._schema_name}.batch_inputs"

    def ensure_table(self) -> None:
        """Create the control schema and Delta table when they are absent."""
        _ = self._spark.sql(
            "CREATE SCHEMA IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._schema_name)}"
        )
        _ = self._spark.sql(
            "CREATE TABLE IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._table_name)} ("
            + "run_id STRING NOT NULL, "
            + "source_table STRING NOT NULL, "
            + "version BIGINT NOT NULL"
            + ") USING DELTA"
        )

    def save(self, run_id: str, versions: Mapping[str, int]) -> None:
        """Store the pinned versions of one run, once."""
        if not run_id.strip():
            raise ValueError("run_id must not be empty")
        if not versions:
            raise ValueError("versions must not be empty")
        for table, version in versions.items():
            # "type(x) is not int": bool is a subclass of int.
            if type(version) is not int or version < 0:
                raise ValueError(f"version of {table} must be a non-negative integer")

        source = self._spark.createDataFrame(
            [(run_id, table, version) for table, version in versions.items()],
            schema=self._ROW_SCHEMA,
        )
        # Insert only: rows of an earlier save are never overwritten.
        (
            DeltaTable.forName(self._spark, self._table_name)
            .alias("target")
            .merge(
                source.alias("source"),
                "target.run_id = source.run_id "
                + "AND target.source_table = source.source_table",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        stored = self.get(run_id)
        if stored != dict(versions):
            raise RuntimeError(
                f"run {run_id} is already pinned to other versions: {stored}"
            )

    def get(self, run_id: str) -> dict[str, int]:
        """Return the pinned version per source table; fail for an unknown run."""
        rows = (
            self._spark.table(self._table_name)
            .where(F.col("run_id") == run_id)
            .select("source_table", "version")
            .collect()
        )
        if not rows:
            raise LookupError(f"no pinned input for run {run_id}")
        return {str(row["source_table"]): int(row["version"]) for row in rows}
