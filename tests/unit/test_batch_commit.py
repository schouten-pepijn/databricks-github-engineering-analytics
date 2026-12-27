from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from typer.testing import CliRunner

import github_engineering_analytics.orchestration.batch_commit as module
import github_engineering_analytics.orchestration.batch_commit_entrypoint as entry
from github_engineering_analytics.orchestration.gold_candidate_compare import (
    CandidateMismatchError,
)
from github_engineering_analytics.orchestration.incremental_batch import (
    CONSUMER_NAME,
)
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)

CATALOG = "github_engineering_analytics_test"
SILVER = f"{CATALOG}.github_analytics_silver"
ISSUES = f"{SILVER}.github_issues"
ISSUE_LABELS = f"{SILVER}.github_issue_labels"
CONFIG = IncrementalBatchConfig(catalog=CATALOG, run_id="42")
NOW = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
PINNED = {ISSUES: 5, ISSUE_LABELS: 6, f"{SILVER}.github_users": 3}


class Fakes:
    """Replace the Delta collaborators and record the order of the steps."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, error: Exception | None = None
    ) -> None:
        self.calls: list[str] = []
        inputs = Mock()
        inputs.get.return_value = PINNED
        self.positions = Mock()
        self.positions.commit_positions.side_effect = lambda *a: self.calls.append(
            "commit"
        )
        self.spark = Mock()
        self.spark.sql.side_effect = lambda statement: self.calls.append(statement)

        def compare(*args: object, **kwargs: object) -> list[str]:
            self.calls.append("compare")
            if error is not None:
                raise error
            return ["ok"]

        self.compare = Mock(side_effect=compare)
        monkeypatch.setattr(
            module, "DeltaBatchInputRepository", Mock(return_value=inputs)
        )
        monkeypatch.setattr(
            module,
            "DeltaCdfConsumerPositionRepository",
            Mock(return_value=self.positions),
        )
        monkeypatch.setattr(module, "compare_gold_candidate", self.compare)

    def run(self):
        return module.compare_and_commit(self.spark, config=CONFIG, now=NOW)


def test_compare_then_commit_then_clean_up(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch)

    assert fakes.run() == ["ok"]

    assert fakes.calls == [
        "compare",
        "commit",
        f"DROP SCHEMA IF EXISTS `{CATALOG}`.`github_analytics_s5_frozen_r42` CASCADE",
        f"DROP SCHEMA IF EXISTS `{CATALOG}`.`github_analytics_s5_full_r42` CASCADE",
    ]
    fakes.positions.commit_positions.assert_called_once_with(
        CONSUMER_NAME, {ISSUES: 5, ISSUE_LABELS: 6}, "42", NOW
    )
    assert fakes.compare.call_args.kwargs["full_schema"] == (
        "github_analytics_s5_full_r42"
    )


def test_a_mismatch_commits_and_drops_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, CandidateMismatchError("different"))

    with pytest.raises(CandidateMismatchError):
        _ = fakes.run()

    assert fakes.calls == ["compare"]


def test_the_cli_passes_the_run_to_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    step = Mock(return_value=["ok"])
    monkeypatch.setattr(entry, "compare_and_commit", step)
    monkeypatch.setattr(entry, "_get_or_create_spark", Mock())

    result = CliRunner().invoke(entry.app, ["--catalog", CATALOG, "--run-id", "42"])

    assert result.exit_code == 0, result.output
    assert step.call_args.kwargs["config"] == CONFIG
