"""Export one Bronze run as JSON Lines files in a Unity Catalog volume.

The files are the input of the Auto Loader experiment. TEST only; the existing
Bronze table is only read.

One line holds the Bronze columns, with the issue as a nested ``payload`` object.
A file is never rewritten: repeating an export skips files that already hold the
same bytes, so a half-finished export can simply be run again.
"""

from __future__ import annotations

import io
import json
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from itertools import batched
from typing import Any, Protocol, final

import pyspark.sql.functions as F
from databricks.sdk.errors import NotFound
from pyspark.sql import SparkSession

from databricks.sdk import WorkspaceClient
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.common.delta_contracts import (
    require_utc_spark_session,
)
from github_engineering_analytics.orchestration.silver_replay import (
    require_test_catalog,
)

LANDING_SCHEMA = "github_analytics_s6_landing"
LANDING_VOLUME = "landing"
LINES_PER_FILE = 1000

# The run id becomes a folder name, so it may not contain "/" or "..".
_RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_TIMESTAMPS = ("source_updated_at", "_ingested_at", "_request_watermark")
_COLUMNS = (
    "repository_owner",
    "repository_name",
    "issue_id",
    "source_updated_at",
    "raw_json",
    "_run_id",
    "_ingested_at",
    "_request_watermark",
    "_page_or_batch_reference",
)


class FileStore(Protocol):
    """The two file operations the export needs."""

    def read(self, path: str) -> bytes | None:
        """Return the file content, or None when the file does not exist."""
        ...

    def write(self, path: str, data: bytes) -> None:
        """Create a new file; never replace an existing one."""
        ...


@final
class VolumeFileStore:
    """Files in a Unity Catalog volume, through the Databricks Files API."""

    def __init__(self, workspace: WorkspaceClient) -> None:
        self._files = workspace.files

    def read(self, path: str) -> bytes | None:
        try:
            contents = self._files.download(path).contents
        except NotFound:
            return None
        if contents is None:
            raise RuntimeError(f"{path}: the download returned no contents")
        return contents.read()

    def write(self, path: str, data: bytes) -> None:
        _ = self._files.upload(path, io.BytesIO(data), overwrite=False)


@dataclass(frozen=True)
class ExportResult:
    """What one export did."""

    rows: int
    written: int
    skipped: int


def to_line(row: Mapping[str, Any]) -> str:
    """Turn one Bronze row into one JSON line with a nested payload."""
    record = {name: row[name] for name in _COLUMNS if name != "raw_json"}
    record["payload"] = json.loads(row["raw_json"])
    # Sorted keys: the same row always gives the same bytes.
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def read_run_rows(
    spark: SparkSession, table: str, run_id: str
) -> Iterator[Mapping[str, Any]]:
    """Stream the rows of one Bronze run in a fixed order."""
    require_utc_spark_session(spark, operation="exporting Bronze timestamps")
    columns = [
        # Formatted in Spark: a collected timestamp would arrive in local time.
        F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(name)
        if name in _TIMESTAMPS
        else F.col(name)
        for name in _COLUMNS
    ]
    rows = (
        spark.table(table)
        .where(F.col("_run_id") == run_id)
        # A total order, so a repeated export puts the same rows in the same file.
        .orderBy("issue_id", "_page_or_batch_reference", "_ingested_at", "raw_json")
        .select(*columns)
        .toLocalIterator()
    )
    for row in rows:
        yield row.asDict()


def write_files(
    rows: Iterable[Mapping[str, Any]],
    *,
    store: FileStore,
    folder: str,
    lines_per_file: int = LINES_PER_FILE,
) -> ExportResult:
    """Write the rows as numbered part files and skip identical existing ones."""
    total = written = skipped = 0
    for part, chunk in enumerate(batched(rows, lines_per_file)):
        path = f"{folder}/part-{part:05d}.jsonl"
        data = "".join(to_line(row) + "\n" for row in chunk).encode("utf-8")
        existing = store.read(path)
        if existing is None:
            store.write(path, data)
            written += 1
        elif existing == data:
            skipped += 1
        else:
            raise RuntimeError(f"{path} exists with other content; not overwritten")
        total += len(chunk)
    return ExportResult(rows=total, written=written, skipped=skipped)


def export_run(
    spark: SparkSession,
    store: FileStore,
    *,
    catalog: str,
    run_id: str,
) -> ExportResult:
    """Export one Bronze run into the landing volume of a TEST catalog."""
    _ = require_test_catalog(catalog)
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError("run_id must be 1-64 letters, digits, '_' or '-'")

    schema = f"{catalog}.{LANDING_SCHEMA}"
    _ = spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    _ = spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.{LANDING_VOLUME}")

    folder = (
        f"/Volumes/{catalog}/{LANDING_SCHEMA}/{LANDING_VOLUME}/issues/run_id={run_id}"
    )
    table = PipelineConfig(catalog=catalog).bronze_issues_table
    result = write_files(
        read_run_rows(spark, table, run_id), store=store, folder=folder
    )
    if result.rows == 0:
        raise ValueError(f"no Bronze rows for run {run_id}")
    return result
