from unittest.mock import Mock

import pytest

import github_engineering_analytics.orchestration.batch_prepare as module
from github_engineering_analytics.orchestration.incremental_batch import (
    NothingToProcessError,
    is_idle,
)
from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)
from github_engineering_analytics.silver.changed_issues import ChangeRange

CATALOG = "github_engineering_analytics_test"
SILVER = f"{CATALOG}.github_analytics_silver"
ISSUES = f"{SILVER}.github_issues"
ISSUE_LABELS = f"{SILVER}.github_issue_labels"
CONFIG = IncrementalBatchConfig(catalog=CATALOG, run_id="42")
CURRENT = {
    "github_issues": 5,
    "github_users": 3,
    "github_labels": 3,
    "github_issue_labels": 6,
}


class Fakes:
    """Replace every Delta collaborator of prepare_batch and record the calls."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, stored: dict[str, int]) -> None:
        self.positions = Mock()
        self.positions.get_positions.return_value = stored
        self.inputs = Mock()
        self.freeze = Mock()
        self.changed = Mock(return_value="keys")
        self.write = Mock(return_value=4)
        monkeypatch.setattr(
            module,
            "DeltaCdfConsumerPositionRepository",
            Mock(return_value=self.positions),
        )
        monkeypatch.setattr(
            module, "DeltaBatchInputRepository", Mock(return_value=self.inputs)
        )
        monkeypatch.setattr(module, "freeze_silver", self.freeze)
        monkeypatch.setattr(module, "changed_issue_keys", self.changed)
        monkeypatch.setattr(module, "write_workset", self.write)
        monkeypatch.setattr(
            module,
            "latest_version",
            lambda _spark, table: CURRENT[table.rsplit(".", 1)[1]],
        )


def test_a_batch_freezes_reads_the_changes_and_records_the_versions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, {ISSUES: 3, ISSUE_LABELS: 4})
    spark = Mock()

    result = module.prepare_batch(spark, config=CONFIG)

    assert result.idle is False
    assert result.workset_rows == 4
    fakes.freeze.assert_called_once_with(
        spark,
        catalog=CATALOG,
        label="r42",
        source_schema="github_analytics_silver",
        versions=CURRENT,
    )
    fakes.changed.assert_called_once_with(
        spark,
        issues_table=ISSUES,
        issues_range=ChangeRange(4, 5),
        issue_labels_table=ISSUE_LABELS,
        issue_labels_range=ChangeRange(5, 6),
    )
    saved = fakes.inputs.save.call_args.args
    assert saved[0] == "42"
    assert saved[1][ISSUES] == 5
    assert len(saved[1]) == 4
    fakes.positions.commit_positions.assert_not_called()


def test_an_idle_run_writes_an_empty_workset(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch, {ISSUES: 5, ISSUE_LABELS: 6})
    spark = Mock()

    result = module.prepare_batch(spark, config=CONFIG)

    assert result.idle is True
    fakes.changed.assert_not_called()
    empty = spark.table.return_value.select.return_value.limit
    empty.assert_called_once_with(0)
    assert fakes.write.call_args.args[1] is empty.return_value
    fakes.freeze.assert_called_once()


def test_the_first_run_needs_a_baseline_and_writes_nothing_without_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, {})

    with pytest.raises(ValueError, match="pass a baseline"):
        _ = module.prepare_batch(Mock(), config=CONFIG)
    fakes.freeze.assert_not_called()
    fakes.inputs.save.assert_not_called()


def test_the_first_run_uses_the_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    fakes = Fakes(monkeypatch, {})

    _ = module.prepare_batch(
        Mock(), config=CONFIG, baseline={ISSUES: 4, ISSUE_LABELS: 5}
    )

    assert fakes.changed.call_args.kwargs["issues_range"] == ChangeRange(5, 5)


def test_a_partial_change_is_refused_before_anything_is_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = Fakes(monkeypatch, {ISSUES: 5, ISSUE_LABELS: 4})

    with pytest.raises(NothingToProcessError):
        _ = module.prepare_batch(Mock(), config=CONFIG)
    fakes.freeze.assert_not_called()
    fakes.write.assert_not_called()


@pytest.mark.parametrize(
    ("stored", "current", "expected"),
    [
        ({}, {"a": 1}, False),
        ({"a": 1}, {"a": 1}, True),
        ({"a": 1, "b": 2}, {"a": 1, "b": 3}, False),
        ({"a": 1}, {"a": 1, "b": 1}, False),
    ],
)
def test_is_idle(
    stored: dict[str, int], current: dict[str, int], expected: bool
) -> None:
    assert is_idle(stored, current) is expected
