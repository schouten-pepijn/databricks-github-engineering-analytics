from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from github_engineering_analytics.bronze.issues import (
    BronzeIssueRecord,
    DeltaBronzeIssueWriter,
)
from github_engineering_analytics.common.config import PipelineConfig


def test_bronze_issue_record_preserves_github_payload() -> None:
    payload: dict[str, object] = {
        "id": 123,
        "number": 42,
        "title": "Fix pagination",
        "updated_at": "2026-09-20T12:03:00Z",
        "pull_request": {"url": "https://api.github.com/example"},
    }

    record = BronzeIssueRecord.from_github_payload(
        repository_owner="delta-io",
        repository_name="delta",
        payload=payload,
        run_id="run-123",
        ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
        request_watermark=datetime(2026, 9, 20, 11, 55, tzinfo=UTC),
        page_or_batch_reference="page-1",
    )

    assert record.repository_owner == "delta-io"
    assert record.repository_name == "delta"
    assert record.issue_id == 123
    assert record.source_updated_at == datetime(2026, 9, 20, 12, 3, tzinfo=UTC)
    assert record.run_id == "run-123"
    assert record.raw_json == (
        '{"id":123,"number":42,"pull_request":'
        '{"url":"https://api.github.com/example"},'
        '"title":"Fix pagination","updated_at":"2026-09-20T12:03:00Z"}'
    )


@pytest.mark.parametrize(
    "payload",
    [
        {"updated_at": "2026-09-20T12:03:00Z"},
        {"id": 0, "updated_at": "2026-09-20T12:03:00Z"},
        {"id": True, "updated_at": "2026-09-20T12:03:00Z"},
        {"id": 123, "updated_at": "not-a-timestamp"},
    ],
)
def test_bronze_issue_record_rejects_invalid_required_payload_fields(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValueError):
        _ = BronzeIssueRecord.from_github_payload(
            repository_owner="delta-io",
            repository_name="delta",
            payload=payload,
            run_id="run-123",
            ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
            request_watermark=None,
            page_or_batch_reference="page-1",
        )


@pytest.mark.parametrize("timestamp_field", ["ingested_at", "request_watermark"])
def test_bronze_issue_record_rejects_naive_pipeline_timestamps(
    timestamp_field: str,
) -> None:
    with pytest.raises(ValueError, match=f"{timestamp_field} must be timezone-aware"):
        if timestamp_field == "ingested_at":
            _ = BronzeIssueRecord.from_github_payload(
                repository_owner="delta-io",
                repository_name="delta",
                payload={"id": 123, "updated_at": "2026-09-20T12:03:00Z"},
                run_id="run-123",
                ingested_at=datetime(2026, 9, 20, 12, 0),
                request_watermark=datetime(2026, 9, 20, 11, 55, tzinfo=UTC),
                page_or_batch_reference="page-1",
            )
        else:
            _ = BronzeIssueRecord.from_github_payload(
                repository_owner="delta-io",
                repository_name="delta",
                payload={"id": 123, "updated_at": "2026-09-20T12:03:00Z"},
                run_id="run-123",
                ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
                request_watermark=datetime(2026, 9, 20, 12, 0),
                page_or_batch_reference="page-1",
            )


def test_bronze_issue_record_serializes_equivalent_payloads_deterministically() -> None:
    first_payload: dict[str, object] = {
        "id": 123,
        "title": "Fix pagination",
        "updated_at": "2026-09-20T12:03:00Z",
    }
    reordered_payload: dict[str, object] = {
        "updated_at": "2026-09-20T12:03:00Z",
        "title": "Fix pagination",
        "id": 123,
    }

    first_record = BronzeIssueRecord.from_github_payload(
        repository_owner="delta-io",
        repository_name="delta",
        payload=first_payload,
        run_id="run-123",
        ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
        request_watermark=None,
        page_or_batch_reference="page-1",
    )
    reordered_record = BronzeIssueRecord.from_github_payload(
        repository_owner="delta-io",
        repository_name="delta",
        payload=reordered_payload,
        run_id="run-123",
        ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
        request_watermark=None,
        page_or_batch_reference="page-1",
    )

    assert first_record.raw_json == reordered_record.raw_json


def test_bronze_issue_record_rejects_non_json_serializable_payload() -> None:
    payload: dict[str, object] = {
        "id": 123,
        "updated_at": "2026-09-20T12:03:00Z",
        "unsupported": object(),
    }

    with pytest.raises(ValueError, match="payload must be JSON-serializable"):
        _ = BronzeIssueRecord.from_github_payload(
            repository_owner="delta-io",
            repository_name="delta",
            payload=payload,
            run_id="run-123",
            ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
            request_watermark=None,
            page_or_batch_reference="page-1",
        )


def test_delta_bronze_issue_writer_does_not_write_empty_input() -> None:
    spark = Mock()
    writer = DeltaBronzeIssueWriter(
        spark=spark,
        config=PipelineConfig(catalog="test_catalog"),
    )

    writer.append([])

    spark.conf.get.assert_not_called()
    spark.createDataFrame.assert_not_called()


def test_delta_bronze_issue_writer_creates_append_only_table() -> None:
    spark = Mock()
    spark.conf.get.return_value = "UTC"
    writer = DeltaBronzeIssueWriter(
        spark=spark,
        config=PipelineConfig(catalog="test_catalog"),
    )

    writer.ensure_table()

    assert spark.sql.call_count == 2

    schema_statement = spark.sql.call_args_list[0].args[0]
    table_statement = spark.sql.call_args_list[1].args[0]

    assert schema_statement == (
        "CREATE SCHEMA IF NOT EXISTS `test_catalog`.`github_analytics_bronze`"
    )
    assert (
        "CREATE TABLE IF NOT EXISTS "
        "`test_catalog`.`github_analytics_bronze`.`github_issues_raw`"
    ) in table_statement
    assert "issue_id BIGINT NOT NULL" in table_statement
    assert "raw_json STRING NOT NULL" in table_statement
    assert "_run_id STRING NOT NULL" in table_statement
    assert table_statement.endswith(") USING DELTA")


def test_delta_bronze_issue_writer_rejects_non_utc_session() -> None:
    spark = Mock()
    spark.conf.get.return_value = "Europe/Amsterdam"
    writer = DeltaBronzeIssueWriter(
        spark=spark,
        config=PipelineConfig(catalog="test_catalog"),
    )

    with pytest.raises(
        RuntimeError,
        match="Spark session timezone must be UTC",
    ):
        writer.ensure_table()

    spark.sql.assert_not_called()


def test_delta_bronze_issue_writer_appends_records() -> None:
    spark = Mock()
    spark.conf.get.return_value = "UTC"
    writer = DeltaBronzeIssueWriter(
        spark=spark,
        config=PipelineConfig(catalog="test_catalog"),
    )
    record = BronzeIssueRecord.from_github_payload(
        repository_owner="delta-io",
        repository_name="delta",
        payload={
            "id": 123,
            "updated_at": "2026-09-20T12:03:00Z",
        },
        run_id="run-123",
        ingested_at=datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
        request_watermark=datetime(2026, 9, 20, 11, 55, tzinfo=UTC),
        page_or_batch_reference="page-1",
    )

    dataframe = Mock()
    spark.createDataFrame.return_value = dataframe

    writer.append([record])

    spark.createDataFrame.assert_called_once_with(
        [
            (
                "delta-io",
                "delta",
                123,
                datetime(2026, 9, 20, 12, 3, tzinfo=UTC),
                '{"id":123,"updated_at":"2026-09-20T12:03:00Z"}',
                "run-123",
                datetime(2026, 9, 20, 12, 5, tzinfo=UTC),
                datetime(2026, 9, 20, 11, 55, tzinfo=UTC),
                "page-1",
            )
        ],
        schema=DeltaBronzeIssueWriter._ROW_SCHEMA,
    )
    dataframe.write.format.assert_called_once_with("delta")
    dataframe.write.format.return_value.mode.assert_called_once_with("append")
    dataframe.write.format.return_value.mode.return_value.saveAsTable.assert_called_once_with(
        "test_catalog.github_analytics_bronze.github_issues_raw"
    )
