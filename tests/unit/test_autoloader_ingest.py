from unittest.mock import MagicMock, Mock

import pytest
from typer.testing import CliRunner

import github_engineering_analytics.bronze.autoloader_ingest as module
import github_engineering_analytics.orchestration.autoloader_entrypoint as entry

CATALOG = "github_engineering_analytics_test"
VOLUME = f"/Volumes/{CATALOG}/github_analytics_s6_landing/landing"


def test_state_is_kept_outside_the_source_folder() -> None:
    paths = module.paths_for(CATALOG)

    assert paths.source == f"{VOLUME}/issues"
    assert not paths.schema.startswith(paths.source + "/")
    assert not paths.checkpoint.startswith(paths.source + "/")
    assert paths.table == f"{CATALOG}.github_analytics_s6_landing.issues_autoloader"


def test_a_non_test_catalog_is_refused_before_any_read() -> None:
    spark = Mock()

    with pytest.raises(ValueError):
        _ = module.ingest_landing(spark, catalog="github_engineering_analytics_prod")
    spark.readStream.format.assert_not_called()


def test_the_stream_processes_new_files_once_and_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(module, "F", MagicMock())
    spark = MagicMock()

    table = module.ingest_landing(spark, catalog=CATALOG)

    reader = spark.readStream.format.return_value
    spark.readStream.format.assert_called_once_with("cloudFiles")
    options = {}
    while reader.option.called:
        name, value = reader.option.call_args.args
        options[name] = value
        reader = reader.option.return_value
    assert options["cloudFiles.inferColumnTypes"] == "true"
    assert options["cloudFiles.schemaEvolutionMode"] == "addNewColumns"
    assert options["cloudFiles.schemaLocation"] == module.paths_for(CATALOG).schema

    writer = reader.load.return_value.select.return_value.writeStream
    writer.option.assert_called_once_with(
        "checkpointLocation", module.paths_for(CATALOG).checkpoint
    )
    merged = writer.option.return_value.option
    merged.assert_called_once_with("mergeSchema", "true")
    trigger = merged.return_value.trigger
    trigger.assert_called_once_with(availableNow=True)
    trigger.return_value.toTable.return_value.awaitTermination.assert_called_once_with()
    assert table == module.paths_for(CATALOG).table


def test_the_cli_passes_the_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    ingest = Mock(return_value="t")
    monkeypatch.setattr(entry, "ingest_landing", ingest)
    monkeypatch.setattr(entry, "_get_or_create_spark", Mock())

    result = CliRunner().invoke(entry.app, ["--catalog", CATALOG])

    assert result.exit_code == 0, result.output
    assert ingest.call_args.kwargs["catalog"] == CATALOG


def test_another_checkpoint_name_changes_only_the_checkpoint() -> None:
    default = module.paths_for(CATALOG)
    reset = module.paths_for(CATALOG, "checkpoint_reset")

    assert reset.checkpoint == f"{VOLUME}/_state/issues/checkpoint_reset"
    assert (reset.source, reset.schema, reset.table) == (
        default.source,
        default.schema,
        default.table,
    )


@pytest.mark.parametrize("name", ["", "../schema", "A", "x" * 41])
def test_a_bad_checkpoint_name_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="checkpoint_name"):
        _ = module.paths_for(CATALOG, name)
