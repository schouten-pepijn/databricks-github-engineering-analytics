from unittest.mock import Mock

import pytest
from typer.testing import CliRunner

import github_engineering_analytics.orchestration.batch_prepare_entrypoint as module

CATALOG = "github_engineering_analytics_test"
SILVER = f"{CATALOG}.github_analytics_silver"


@pytest.fixture
def prepare(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Replace Spark and the prepare step, and return the prepare mock."""
    fake = Mock(return_value="result")
    monkeypatch.setattr(module, "prepare_batch", fake)
    monkeypatch.setattr(module, "_get_or_create_spark", Mock())
    return fake


def invoke(*extra: str):
    return CliRunner().invoke(
        module.app, ["--catalog", CATALOG, "--run-id", "42", *extra]
    )


def test_a_later_run_has_no_baseline(prepare: Mock) -> None:
    # A job passes empty job parameters as "--name=".
    result = invoke("--baseline_issues=", "--baseline_labels=")

    assert result.exit_code == 0, result.output
    assert prepare.call_args.kwargs["baseline"] is None
    assert prepare.call_args.kwargs["config"].run_id == "42"


def test_the_first_run_passes_the_baseline_per_table(prepare: Mock) -> None:
    result = invoke("--baseline_issues=4", "--baseline_labels=5")

    assert result.exit_code == 0, result.output
    assert prepare.call_args.kwargs["baseline"] == {
        f"{SILVER}.github_issues": 4,
        f"{SILVER}.github_issue_labels": 5,
    }


@pytest.mark.parametrize(
    "extra", [("--baseline_issues=4",), ("--baseline_labels=x", "--baseline_issues=1")]
)
def test_a_bad_baseline_fails_the_task(prepare: Mock, extra: tuple[str, ...]) -> None:
    result = invoke(*extra)

    assert result.exit_code != 0
    assert isinstance(result.exception, ValueError)
    prepare.assert_not_called()
