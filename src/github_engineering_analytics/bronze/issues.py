"""Pure mapping from GitHub issue responses to append-only Bronze records."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar, Self, final

from pyspark.sql import SparkSession
from pyspark.sql.types import (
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
class BronzeIssueRecord:
    """One source-oriented, append-only Bronze record for a GitHub issue."""

    repository_owner: str
    repository_name: str
    issue_id: int
    source_updated_at: datetime
    raw_json: str
    run_id: str
    ingested_at: datetime
    request_watermark: datetime | None
    page_or_batch_reference: str

    @classmethod
    def from_github_payload(
        cls,
        *,
        repository_owner: str,
        repository_name: str,
        payload: dict[str, object],
        run_id: str,
        ingested_at: datetime,
        request_watermark: datetime | None,
        page_or_batch_reference: str,
    ) -> Self:
        """Create a Bronze record while preserving the complete source payload."""
        cls._require_non_empty(repository_owner, "repository_owner")
        cls._require_non_empty(repository_name, "repository_name")
        cls._require_non_empty(run_id, "run_id")
        cls._require_non_empty(page_or_batch_reference, "page_or_batch_reference")

        # "type(x) is not int" instead of isinstance(): bool is a subclass of int,
        # so True would otherwise pass as ID 1.
        issue_id = payload.get("id")
        if type(issue_id) is not int or issue_id <= 0:
            raise ValueError("payload['id'] must be a positive integer")

        updated_at = payload.get("updated_at")
        if not isinstance(updated_at, str):
            raise ValueError("payload['updated_at'] must be an ISO 8601 string")

        return cls(
            repository_owner=repository_owner,
            repository_name=repository_name,
            issue_id=issue_id,
            source_updated_at=cls._parse_source_timestamp(updated_at),
            # The whole payload is kept as JSON text, so no source field is lost
            # before Silver decides what to extract.
            raw_json=cls._serialize_payload(payload),
            run_id=run_id,
            ingested_at=cls._normalize_to_utc(ingested_at, "ingested_at"),
            request_watermark=(
                cls._normalize_to_utc(request_watermark, "request_watermark")
                if request_watermark is not None
                else None
            ),
            page_or_batch_reference=page_or_batch_reference,
        )

    @staticmethod
    def _serialize_payload(payload: dict[str, object]) -> str:
        """Return stable JSON without dropping or classifying source fields."""
        # Sorted keys and compact separators give the same text for the same
        # payload, so Bronze rows and any later comparison are deterministic.
        # allow_nan=False rejects NaN and Infinity, which are not valid JSON.
        try:
            return json.dumps(
                payload,
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        except (TypeError, ValueError) as error:
            raise ValueError("payload must be JSON-serializable") from error

    @staticmethod
    def _parse_source_timestamp(value: str) -> datetime:
        """Parse GitHub's ISO 8601 timestamp and normalize it to UTC."""
        # GitHub writes UTC as a trailing "Z". Spelling it "+00:00" keeps the parse
        # independent of the Python version.
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError(
                "payload['updated_at'] must be an ISO 8601 timestamp"
            ) from error

        return BronzeIssueRecord._normalize_to_utc(
            parsed,
            "payload['updated_at']",
        )

    @staticmethod
    def _normalize_to_utc(value: datetime, field_name: str) -> datetime:
        """Reject naive timestamps and normalize aware values to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must be timezone-aware")

        return value.astimezone(UTC)

    @staticmethod
    def _require_non_empty(value: str, field_name: str) -> None:
        """Reject empty identifiers at the Bronze ingestion boundary."""
        if not value.strip():
            raise ValueError(f"{field_name} must not be empty")


@final
class DeltaBronzeIssueWriter:
    """Append source-oriented Bronze Issue records to a Delta table.

    Bronze is an immutable evidence layer: overlap windows and repeat API
    observations may create multiple rows for one Issue. Deduplication and
    current-state modeling belong in Silver, never in this writer.
    """

    _ROW_SCHEMA: ClassVar[StructType] = StructType(
        [
            StructField("repository_owner", StringType(), nullable=False),
            StructField("repository_name", StringType(), nullable=False),
            StructField("issue_id", LongType(), nullable=False),
            StructField("source_updated_at", TimestampType(), nullable=False),
            StructField("raw_json", StringType(), nullable=False),
            StructField("_run_id", StringType(), nullable=False),
            StructField("_ingested_at", TimestampType(), nullable=False),
            StructField("_request_watermark", TimestampType(), nullable=True),
            StructField("_page_or_batch_reference", StringType(), nullable=False),
        ]
    )

    def __init__(
        self,
        spark: SparkSession,
        config: PipelineConfig,
    ) -> None:
        """Bind the writer to one Spark session and configured Bronze table."""
        self._spark = spark
        self._schema_name = f"{config.catalog}.{config.bronze_schema}"
        self._table_name = config.bronze_issues_table

    def append(self, records: Sequence[BronzeIssueRecord]) -> None:
        """Append records without deduplicating or modifying existing Bronze rows."""
        if not records:
            return

        require_utc_spark_session(
            self._spark,
            operation="reading or writing Bronze issue records",
        )

        # One tuple per record. The values must follow the field order of
        # _ROW_SCHEMA, because Spark matches them by position, not by name.
        rows = [
            (
                record.repository_owner,
                record.repository_name,
                record.issue_id,
                record.source_updated_at,
                record.raw_json,
                record.run_id,
                record.ingested_at,
                record.request_watermark,
                record.page_or_batch_reference,
            )
            for record in records
        ]

        dataframe = self._spark.createDataFrame(
            rows,
            schema=self._ROW_SCHEMA,
        )

        # Append only: Bronze never updates or deletes rows. Duplicates from the
        # overlap window are expected and are resolved later, in Silver.
        dataframe.write.format("delta").mode("append").saveAsTable(self._table_name)

    def ensure_table(self) -> None:
        """Create the Bronze schema and append-only issue table when absent."""
        require_utc_spark_session(
            self._spark,
            operation="reading or writing Bronze issue records",
        )

        _ = self._spark.sql(
            "CREATE SCHEMA IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._schema_name)}"
        )

        # NOT NULL columns make Delta reject an incomplete row at write time.
        # Only _request_watermark may be empty: a full load has no watermark.
        # Keep this in sync with _ROW_SCHEMA above.
        _ = self._spark.sql(
            "CREATE TABLE IF NOT EXISTS "
            + f"{quote_multipart_identifier(self._table_name)} ("
            + "repository_owner STRING NOT NULL, "
            + "repository_name STRING NOT NULL, "
            + "issue_id BIGINT NOT NULL, "
            + "source_updated_at TIMESTAMP NOT NULL, "
            + "raw_json STRING NOT NULL, "
            + "_run_id STRING NOT NULL, "
            + "_ingested_at TIMESTAMP NOT NULL, "
            + "_request_watermark TIMESTAMP, "
            + "_page_or_batch_reference STRING NOT NULL"
            + ") USING DELTA"
        )
