import pytest

from github_engineering_analytics.orchestration.incremental_batch_config import (
    IncrementalBatchConfig,
)

CATALOG = "github_engineering_analytics_test"


def test_per_run_schemas_are_named_after_the_run() -> None:
    config = IncrementalBatchConfig(catalog=CATALOG, run_id="1085189061857688")

    assert config.label == "r1085189061857688"
    assert config.frozen_schema == "github_analytics_s5_frozen_r1085189061857688"
    assert config.full_schema == "github_analytics_s5_full_r1085189061857688"


def test_fixed_schemas_do_not_depend_on_the_run() -> None:
    first = IncrementalBatchConfig(catalog=CATALOG, run_id="1")
    second = IncrementalBatchConfig(catalog=CATALOG, run_id="2")

    assert first.candidate_schema == second.candidate_schema
    assert first.workset_schema == second.workset_schema


def test_the_batch_reads_real_silver_and_scratch_control() -> None:
    config = IncrementalBatchConfig(catalog=CATALOG, run_id="1")

    assert config.silver.silver_issues_table == (
        f"{CATALOG}.github_analytics_silver.github_issues"
    )
    assert config.control.cdf_consumer_positions_table == (
        f"{CATALOG}.github_analytics_s5_control.cdf_consumer_positions"
    )


def test_every_written_schema_is_a_scratch_schema() -> None:
    config = IncrementalBatchConfig(catalog=CATALOG, run_id="1")

    written = [
        config.frozen_schema,
        config.full_schema,
        config.candidate_schema,
        config.workset_schema,
        config.control.control_schema,
    ]
    assert all(name.startswith("github_analytics_s5_") for name in written)


@pytest.mark.parametrize("run_id", ["", "abc", "12; DROP", "1" * 21, " 1"])
def test_a_bad_run_id_is_refused(run_id: str) -> None:
    with pytest.raises(ValueError, match="run_id"):
        IncrementalBatchConfig(catalog=CATALOG, run_id=run_id)


def test_a_non_test_catalog_is_refused() -> None:
    with pytest.raises(ValueError):
        IncrementalBatchConfig(catalog="github_engineering_analytics_prod", run_id="1")
