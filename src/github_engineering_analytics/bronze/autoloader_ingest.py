"""Load the landed JSON files into a scratch Bronze table with Auto Loader.

TEST only. The checkpoint remembers which files were already processed, so a
rerun adds nothing. A new field in the JSON stops the stream once: Auto Loader
first stores the new schema, and the next attempt continues with it.
"""

from __future__ import annotations

from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

from github_engineering_analytics.bronze.landing_export import (
    LANDING_SCHEMA,
    LANDING_VOLUME,
)
from github_engineering_analytics.common.delta_contracts import (
    quote_multipart_identifier,
)
from github_engineering_analytics.orchestration.silver_replay import (
    require_test_catalog,
)

TARGET_TABLE = "issues_autoloader"


@dataclass(frozen=True)
class AutoLoaderPaths:
    """Where one Auto Loader stream reads, writes and keeps its state."""

    source: str
    schema: str
    checkpoint: str
    table: str


def paths_for(catalog: str) -> AutoLoaderPaths:
    """Build the paths of the issues stream in a TEST catalog."""
    require_test_catalog(catalog)
    volume = f"/Volumes/{catalog}/{LANDING_SCHEMA}/{LANDING_VOLUME}"
    return AutoLoaderPaths(
        source=f"{volume}/issues",
        # State lives next to the source folder, never inside it.
        schema=f"{volume}/_state/issues/schema",
        checkpoint=f"{volume}/_state/issues/checkpoint",
        table=f"{catalog}.{LANDING_SCHEMA}.{TARGET_TABLE}",
    )


def ingest_landing(spark: SparkSession, *, catalog: str) -> str:
    """Process every new landed file, then stop. Return the target table."""
    paths = paths_for(catalog)
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", paths.schema)
        # Without this, every JSON column (also the nested payload) is a string.
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(paths.source)
        # Lineage: which landed file each row came from.
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )
    query = (
        stream.writeStream.option("checkpointLocation", paths.checkpoint)
        # Lets the Delta table take over columns that Auto Loader adds.
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(quote_multipart_identifier(paths.table))
    )
    query.awaitTermination()
    return paths.table
