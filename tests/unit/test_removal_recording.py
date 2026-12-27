from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from typer.testing import CliRunner

import github_engineering_analytics.orchestration.removal_entrypoint as entry
import github_engineering_analytics.orchestration.removal_recording as module
from github_engineering_analytics.bronze.issue_removals import (
    DeltaIssueRemovalWriter,
    IssueRemoval,
)
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.orchestration.removal_report import (
    RemovalReport,
    Suspect,
)

CATALOG = "github_engineering_analytics_test"
NOW = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)


class Fakes:
    """Replace the listing and the table with fixed answers."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        suspects: tuple[Suspect, ...],
        removed: set[int] | None = None,
        known: int = 1000,
    ) -> None:
        self.spark = Mock()
        silver = self.spark.table.return_value
        silver.columns = ["issue_id", "issue_number"]
        query = silver.where.return_value.where.return_value
        query.select.return_value.collect.return_value = [
            {"issue_id": i, "issue_number": i * 10} for i in range(1, known + 1)
        ]
        report = RemovalReport(known, known, 0, suspects)
        self.build_report = Mock(return_value=report)
        monkeypatch.setattr(module, "build_report", self.build_report)
        self.writer = Mock()
        self.writer.removed_ids.return_value = removed or set()
        monkeypatch.setattr(
            module, "DeltaIssueRemovalWriter", Mock(return_value=self.writer)
        )

    def run(self, catalog: str = CATALOG):
        return module.record_removals(
            self.spark,
            Mock(),
            catalog=catalog,
            owner="o",
            repository="r",
            run_id="42",
            now=NOW,
        )

    def written(self) -> list[IssueRemoval]:
        return self.writer.append.call_args.args[0]


def gone(issue_id: int, status: int = 404) -> Suspect:
    return Suspect(issue_id, issue_id * 10, status, "removed")


def test_only_gone_answers_are_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch, (gone(1), gone(2, 410), gone(3, 301), gone(4, 200)))

    result = fakes.run()

    assert [(r.issue_id, r.status) for r in fakes.written()] == [(1, 404), (2, 410)]
    assert fakes.written()[0].observed_at == NOW
    assert (result.recorded, result.other) == (2, 2)


def test_a_second_run_adds_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch, (gone(1), gone(2)), removed={1, 2})

    result = fakes.run()

    assert fakes.written() == []
    assert (result.already_recorded, result.recorded) == (2, 0)


def test_too_many_new_removals_record_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, (gone(1), gone(2), gone(3)), known=200)

    with pytest.raises(ValueError, match="nothing was recorded"):
        _ = fakes.run()
    fakes.writer.append.assert_not_called()


def test_old_removals_do_not_count_against_the_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, (gone(1), gone(2), gone(3)), removed={1, 2}, known=200)

    assert fakes.run().recorded == 1


def test_a_non_test_catalog_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch, ())

    with pytest.raises(ValueError):
        _ = fakes.run("github_engineering_analytics_prod")
    fakes.spark.table.assert_not_called()


def test_the_table_is_append_only_and_compares_with_bronze() -> None:
    spark = Mock()
    spark.sql.return_value.collect.return_value = [{"issue_id": 7}]
    writer = DeltaIssueRemovalWriter(spark, PipelineConfig(catalog="demo_test"))

    assert writer.removed_ids("o", "r") == {7}

    query = spark.sql.call_args.args[0]
    assert "github_issue_removals" in query
    assert "github_issues_raw" in query
    assert "r.removed_at > o.seen_at" in query
    assert spark.sql.call_args.kwargs["args"] == {"owner": "o", "repository": "r"}


def test_a_naive_observation_time_is_refused() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        _ = IssueRemoval("o", "r", 1, 1, 404, datetime(2026, 1, 1), "1")


def test_the_cli_reads_the_token_from_the_secret_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = Mock(return_value="t")
    record = Mock(return_value="result")
    monkeypatch.setattr(entry, "resolve_github_token", token)
    monkeypatch.setattr(entry, "record_removals", record)
    monkeypatch.setattr(entry, "_get_or_create_spark", Mock())

    result = CliRunner().invoke(
        entry.app,
        [
            "--catalog", CATALOG, "--owner", "o", "--repository", "r",
            "--token-secret-scope", "s", "--token-secret-key", "k", "--run-id", "42",
        ],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    assert token.call_args.kwargs["settings"].github_token_secret_scope == "s"
    assert record.call_args.kwargs["run_id"] == "42"


def test_recorded_removals_are_not_compared_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, ())
    silver = fakes.spark.table.return_value
    silver.columns = ["issue_id", "issue_number", "deleted_at"]
    live = silver.where.return_value
    rows = live.where.return_value.where.return_value.select.return_value.collect
    rows.return_value = [{"issue_id": 1, "issue_number": 10}]

    _ = fakes.run()

    # Only the rows left after the deleted_at filter are compared with GitHub.
    silver.where.assert_called_once()
    assert fakes.build_report.call_args.kwargs["known"] == {1: 10}
