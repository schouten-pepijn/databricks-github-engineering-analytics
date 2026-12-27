from unittest.mock import Mock

import pytest

import github_engineering_analytics.control.batch_input_repository as module
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.control.batch_input_repository import (
    DeltaBatchInputRepository,
)

CONFIG = PipelineConfig(catalog="demo_test", control_schema="ctl")
VERSIONS = {"t.issues": 4, "t.issue_labels": 6}


def rows(spark: Mock) -> Mock:
    return spark.table.return_value.where.return_value.select.return_value.collect


def stored(versions: dict[str, int]) -> list[dict[str, object]]:
    return [{"source_table": t, "version": v} for t, v in versions.items()]


@pytest.fixture
def merge(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Replace DeltaTable so the MERGE chain can be inspected."""
    delta_table = Mock()
    monkeypatch.setattr(module, "DeltaTable", delta_table)
    return delta_table.forName.return_value.alias.return_value.merge


def test_ensure_table_is_idempotent_and_uses_the_control_schema() -> None:
    spark = Mock()

    DeltaBatchInputRepository(spark, CONFIG).ensure_table()

    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert statements[0] == "CREATE SCHEMA IF NOT EXISTS `demo_test`.`ctl`"
    assert statements[1].startswith(
        "CREATE TABLE IF NOT EXISTS `demo_test`.`ctl`.`batch_inputs` "
    )


def test_save_inserts_only_and_reads_back(merge: Mock) -> None:
    spark = Mock()
    rows(spark).return_value = stored(VERSIONS)

    DeltaBatchInputRepository(spark, CONFIG).save("run_1", VERSIONS)

    builder = merge.return_value
    builder.whenNotMatchedInsertAll.assert_called_once_with()
    builder.whenNotMatchedInsertAll.return_value.execute.assert_called_once_with()
    builder.whenMatchedUpdate.assert_not_called()


def test_saving_other_versions_for_the_same_run_fails(merge: Mock) -> None:
    spark = Mock()
    rows(spark).return_value = stored({"t.issues": 3, "t.issue_labels": 6})

    with pytest.raises(RuntimeError, match="already pinned"):
        DeltaBatchInputRepository(spark, CONFIG).save("run_1", VERSIONS)


def test_an_unknown_run_is_an_error() -> None:
    spark = Mock()
    rows(spark).return_value = []

    with pytest.raises(LookupError, match="run_9"):
        _ = DeltaBatchInputRepository(spark, CONFIG).get("run_9")


@pytest.mark.parametrize(
    ("run_id", "versions"),
    [(" ", VERSIONS), ("run_1", {}), ("run_1", {"t.issues": -1}), ("r", {"t": True})],
)
def test_bad_input_is_refused_before_any_write(
    run_id: str, versions: dict[str, int]
) -> None:
    spark = Mock()

    with pytest.raises(ValueError):
        DeltaBatchInputRepository(spark, CONFIG).save(run_id, versions)
    spark.createDataFrame.assert_not_called()
