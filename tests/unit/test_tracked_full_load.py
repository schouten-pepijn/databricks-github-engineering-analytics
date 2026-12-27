from datetime import UTC, datetime
from unittest.mock import Mock, call
from uuid import UUID

import pytest

from github_engineering_analytics.bronze.ingestion import BronzeIngestionResult
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.control.pipeline_run import PipelineRunStatus
from github_engineering_analytics.control.watermark import Watermark
from github_engineering_analytics.orchestration.tracked_load import (
    TrackedLoadResult,
    run_tracked_full_load,
)


@pytest.fixture()
def no_watermark_repository(mocker) -> Mock:
    """Provide a control repository representing a first-ever source load."""
    watermark_repository = Mock()
    watermark_repository.get.return_value = None
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaWatermarkRepository",
        return_value=watermark_repository,
    )

    return watermark_repository


def test_run_tracked_full_load_records_silver_failure_and_reraises(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    spark = Mock()
    repository = Mock()
    result = BronzeIngestionResult(
        records_extracted=3,
        batches_written=1,
    )
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    failure = RuntimeError("Silver merge failed")
    expected_run_id = "12345678123456781234567812345678"

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    bronze_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=result,
    )
    silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
        side_effect=failure,
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )

    with pytest.raises(RuntimeError, match="Silver merge failed") as exc_info:
        _ = run_tracked_full_load(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
            clock=Mock(side_effect=[started_at, finished_at]),
        )

    assert exc_info.value is failure

    bronze_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        owner="psf",
        repository="requests",
        github_token=None,
        run_id=expected_run_id,
        ingested_at=started_at,
    )
    silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    users_silver_load.assert_not_called()

    started_run = repository.record_started.call_args.args[0]
    failed_run = repository.record_finished.call_args.args[0]

    assert started_run.status is PipelineRunStatus.RUNNING
    assert failed_run.run_id == started_run.run_id
    assert failed_run.status is PipelineRunStatus.FAILED
    assert failed_run.finished_at == finished_at
    assert failed_run.error_message == "Silver merge failed"


def test_run_tracked_full_load_persists_a_pending_lifecycle_handoff(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    spark = Mock()
    repository = Mock()
    result = BronzeIngestionResult(
        records_extracted=3,
        batches_written=1,
        candidate_watermark=Watermark(
            value=datetime(2026, 9, 20, 12, 3, tzinfo=UTC),
            overlap_seconds=300,
        ),
    )
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    expected_run_id = "12345678123456781234567812345678"

    repository_constructor = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    bronze_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=result,
    )
    silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )
    labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_labels",
    )
    issue_labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_issue_labels",
    )

    # Attach all stages to one parent so the assertion also verifies ordering.
    pipeline_calls = Mock()
    pipeline_calls.attach_mock(bronze_load, "bronze")
    pipeline_calls.attach_mock(silver_load, "silver")
    pipeline_calls.attach_mock(users_silver_load, "users_silver")
    pipeline_calls.attach_mock(labels_silver_load, "labels_silver")
    pipeline_calls.attach_mock(issue_labels_silver_load, "issue_labels_silver")

    actual_result = run_tracked_full_load(
        spark=spark,
        catalog="test_catalog",
        owner="psf",
        repository="requests",
        github_token="test-token",
        run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
        clock=Mock(return_value=started_at),
    )

    assert actual_result == TrackedLoadResult(
        run_id=expected_run_id,
        ingestion=result,
    )
    repository_constructor.assert_called_once_with(
        spark=spark,
        config=PipelineConfig(catalog="test_catalog"),
    )
    repository.ensure_table.assert_called_once_with()

    started_run = repository.record_started.call_args.args[0]
    pending_run = repository.record_candidate.call_args.args[0]

    assert started_run.run_id == expected_run_id
    assert started_run.source_name == "github"
    assert started_run.entity_name == "issues"
    assert started_run.status is PipelineRunStatus.RUNNING
    assert started_run.started_at == started_at
    assert started_run.watermark_before is None

    assert pending_run.run_id == started_run.run_id
    assert pending_run.status is PipelineRunStatus.RUNNING
    assert pending_run.finished_at is None
    assert pending_run.candidate_watermark == Watermark(
        value=datetime(2026, 9, 20, 12, 3, tzinfo=UTC),
        overlap_seconds=300,
    )

    assert pipeline_calls.mock_calls == [
        call.bronze(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            github_token="test-token",
            run_id=expected_run_id,
            ingested_at=started_at,
        ),
        call.silver(
            spark=spark,
            catalog="test_catalog",
            bronze_run_id=expected_run_id,
        ),
        call.users_silver(
            spark=spark,
            catalog="test_catalog",
            bronze_run_id=expected_run_id,
        ),
        call.labels_silver(
            spark=spark,
            catalog="test_catalog",
            bronze_run_id=expected_run_id,
        ),
        call.issue_labels_silver(
            spark=spark,
            catalog="test_catalog",
            bronze_run_id=expected_run_id,
        ),
    ]

    repository.record_finished.assert_not_called()


def test_run_tracked_full_load_records_users_silver_failure_and_reraises(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    """Record failure when Users Silver fails after Issues Silver succeeds."""
    spark = Mock()
    repository = Mock()
    result = BronzeIngestionResult(records_extracted=3, batches_written=1)
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    failure = RuntimeError("Users Silver merge failed")
    expected_run_id = "12345678123456781234567812345678"

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=result,
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
        side_effect=failure,
    )

    with pytest.raises(RuntimeError, match="Users Silver merge failed") as exc_info:
        _ = run_tracked_full_load(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
            clock=Mock(side_effect=[started_at, finished_at]),
        )

    assert exc_info.value is failure
    issues_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    users_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )

    failed_run = repository.record_finished.call_args.args[0]
    assert failed_run.status is PipelineRunStatus.FAILED
    assert failed_run.finished_at == finished_at
    assert failed_run.error_message == "Users Silver merge failed"


def test_run_tracked_full_load_records_labels_silver_failure_and_reraises(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    """Record failure when Labels Silver fails after earlier stages succeed."""
    spark = Mock()
    repository = Mock()
    result = BronzeIngestionResult(records_extracted=3, batches_written=1)
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    failure = RuntimeError("Labels Silver merge failed")
    expected_run_id = "12345678123456781234567812345678"

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=result,
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )
    labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_labels",
        side_effect=failure,
    )

    with pytest.raises(RuntimeError, match="Labels Silver merge failed") as exc_info:
        _ = run_tracked_full_load(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
            clock=Mock(side_effect=[started_at, finished_at]),
        )

    assert exc_info.value is failure
    issues_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    users_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    labels_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )

    failed_run = repository.record_finished.call_args.args[0]
    assert failed_run.status is PipelineRunStatus.FAILED
    assert failed_run.finished_at == finished_at
    assert failed_run.error_message == "Labels Silver merge failed"


def test_run_tracked_full_load_records_issue_labels_silver_failure_and_reraises(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    """Record failure when the Issue-to-Label bridge fails after entity stages."""
    spark = Mock()
    repository = Mock()
    result = BronzeIngestionResult(records_extracted=3, batches_written=1)
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    failure = RuntimeError("Issue-Label Silver merge failed")
    expected_run_id = "12345678123456781234567812345678"

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=result,
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )
    labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_labels",
    )
    issue_labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_issue_labels",
        side_effect=failure,
    )

    with pytest.raises(
        RuntimeError, match="Issue-Label Silver merge failed"
    ) as exc_info:
        _ = run_tracked_full_load(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
            clock=Mock(side_effect=[started_at, finished_at]),
        )

    assert exc_info.value is failure
    for stage in (
        issues_silver_load,
        users_silver_load,
        labels_silver_load,
        issue_labels_silver_load,
    ):
        stage.assert_called_once_with(
            spark=spark,
            catalog="test_catalog",
            bronze_run_id=expected_run_id,
        )

    failed_run = repository.record_finished.call_args.args[0]
    assert failed_run.status is PipelineRunStatus.FAILED
    assert failed_run.finished_at == finished_at
    assert failed_run.error_message == "Issue-Label Silver merge failed"


def test_run_tracked_full_load_records_failure_and_reraises(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    spark = Mock()
    repository = Mock()
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    failure = RuntimeError("GitHub request timed out")

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        side_effect=failure,
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )

    with pytest.raises(RuntimeError, match="GitHub request timed out") as exc_info:
        _ = run_tracked_full_load(
            spark=spark,
            catalog="test_catalog",
            owner="psf",
            repository="requests",
            run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
            clock=Mock(side_effect=[started_at, finished_at]),
        )

    assert exc_info.value is failure
    issues_silver_load.assert_not_called()
    users_silver_load.assert_not_called()

    failed_run = repository.record_finished.call_args.args[0]
    assert failed_run.status is PipelineRunStatus.FAILED
    assert failed_run.finished_at == finished_at
    assert failed_run.error_message == "GitHub request timed out"


def test_run_tracked_full_load_records_no_candidate_for_empty_extraction(
    mocker,
    no_watermark_repository: Mock,
) -> None:
    spark = Mock()
    repository = Mock()
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
        return_value=BronzeIngestionResult(
            records_extracted=0,
            batches_written=0,
            candidate_watermark=None,
        ),
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )
    labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_labels",
    )
    issue_labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_issue_labels",
    )

    _ = run_tracked_full_load(
        spark=spark,
        catalog="test_catalog",
        owner="psf",
        repository="requests",
        run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
        clock=Mock(side_effect=[started_at, finished_at]),
    )

    pending_run = repository.record_candidate.call_args.args[0]

    assert pending_run.status is PipelineRunStatus.RUNNING
    assert pending_run.candidate_watermark is None
    assert pending_run.finished_at is None
    repository.record_finished.assert_not_called()
    issues_silver_load.assert_called_once()
    users_silver_load.assert_called_once()
    labels_silver_load.assert_called_once()
    issue_labels_silver_load.assert_called_once()


def test_run_tracked_full_load_uses_incremental_load_when_watermark_exists(
    mocker,
) -> None:
    spark = Mock()
    pipeline_run_repository = Mock()
    watermark_repository = Mock()
    started_at = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
    finished_at = datetime(2026, 9, 20, 12, 5, tzinfo=UTC)
    expected_run_id = "12345678123456781234567812345678"

    stored_watermark = Watermark(
        value=datetime(2026, 9, 20, 11, 55, tzinfo=UTC),
        overlap_seconds=300,
    )
    result = BronzeIngestionResult(
        records_extracted=3,
        batches_written=1,
        candidate_watermark=Watermark(
            value=datetime(2026, 9, 20, 12, 3, tzinfo=UTC),
            overlap_seconds=300,
        ),
    )

    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaPipelineRunRepository",
        return_value=pipeline_run_repository,
    )
    mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.DeltaWatermarkRepository",
        return_value=watermark_repository,
    )
    watermark_repository.get.return_value = stored_watermark

    full_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_full_load",
    )
    incremental_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_incremental_load",
        return_value=result,
    )
    issues_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver",
    )
    users_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_users",
    )
    labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_labels",
    )
    issue_labels_silver_load = mocker.patch(
        "github_engineering_analytics.orchestration.tracked_load.run_bronze_to_silver_issue_labels",
    )

    _ = run_tracked_full_load(
        spark=spark,
        catalog="test_catalog",
        owner="psf",
        repository="requests",
        github_token="test-token",
        run_id_factory=lambda: UUID("12345678-1234-5678-1234-567812345678"),
        clock=Mock(side_effect=[started_at, finished_at]),
    )

    watermark_repository.get.assert_called_once_with("github", "issues")
    full_load.assert_not_called()
    incremental_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        owner="psf",
        repository="requests",
        github_token="test-token",
        run_id=expected_run_id,
        ingested_at=started_at,
        watermark=stored_watermark,
    )

    started_run = pipeline_run_repository.record_started.call_args.args[0]
    assert started_run.watermark_before == stored_watermark
    issues_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    users_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    labels_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
    issue_labels_silver_load.assert_called_once_with(
        spark=spark,
        catalog="test_catalog",
        bronze_run_id=expected_run_id,
    )
