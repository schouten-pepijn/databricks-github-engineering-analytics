"""Load the landed JSON files into a scratch Bronze table with Auto Loader.

TEST only. The checkpoint remembers which files were already processed, so a
rerun adds nothing. A new field in the JSON stops the stream once: Auto Loader
first stores the new schema, and the next attempt continues with it.
"""

from __future__ import annotations

import re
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
DEFAULT_CHECKPOINT = "checkpoint"

# The name becomes a folder, so it may not contain "/" or "..".
_CHECKPOINT_NAME = re.compile(r"[a-z0-9_]{1,40}")


@dataclass(frozen=True)
class AutoLoaderPaths:
    """Where one Auto Loader stream reads, writes and keeps its state."""

    source: str
    schema: str
    checkpoint: str
    table: str


def paths_for(
    catalog: str, checkpoint_name: str = DEFAULT_CHECKPOINT
) -> AutoLoaderPaths:
    """Build the paths of the issues stream in a TEST catalog.

    Another checkpoint name starts a stream that remembers nothing: it loads
    every file again into the same table. Only for the checkpoint reset proof.
    """
    _ = require_test_catalog(catalog)
    if not _CHECKPOINT_NAME.fullmatch(checkpoint_name):
        raise ValueError("checkpoint_name must be 1-40 lowercase letters, digits or _")
    volume = f"/Volumes/{catalog}/{LANDING_SCHEMA}/{LANDING_VOLUME}"
    return AutoLoaderPaths(
        source=f"{volume}/issues",
        # State lives next to the source folder, never inside it.
        schema=f"{volume}/_state/issues/schema",
        checkpoint=f"{volume}/_state/issues/{checkpoint_name}",
        table=f"{catalog}.{LANDING_SCHEMA}.{TARGET_TABLE}",
    )


def ingest_landing(
    spark: SparkSession,
    *,
    catalog: str,
    checkpoint_name: str = DEFAULT_CHECKPOINT,
) -> str:
    """Process every new landed file, then stop. Return the target table."""
    paths = paths_for(catalog, checkpoint_name)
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
    _ = query.awaitTermination()
    return paths.table
