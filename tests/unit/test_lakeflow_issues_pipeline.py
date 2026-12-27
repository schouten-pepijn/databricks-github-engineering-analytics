"""The Lakeflow SQL repeats rules that the Python Silver code also defines."""

import dataclasses
import re
from pathlib import Path
from typing import Any

import yaml

from github_engineering_analytics.bronze.autoloader_ingest import paths_for
from github_engineering_analytics.silver.issues import SilverIssue

ROOT = Path(__file__).parents[2]
SQL = ROOT / "pipelines" / "lakeflow_issues" / "transformations"
RESOURCE = ROOT / "resources" / "lakeflow_issues.pipeline.yml"


def _sql(name: str) -> str:
    return (SQL / name).read_text(encoding="utf-8")


def _pipeline() -> dict[str, Any]:
    resource = yaml.safe_load(RESOURCE.read_text(encoding="utf-8"))
    return resource["resources"]["pipelines"]["github_lakeflow_issues"]


def test_the_table_has_exactly_the_silver_columns() -> None:
    match = re.search(r"COLUMNS \(([^)]*)\)", _sql("issues.sql"))
    assert match

    columns = [name.strip() for name in match.group(1).split(",")]

    assert columns == [field.name for field in dataclasses.fields(SilverIssue)]


def test_the_cdc_flow_uses_the_silver_business_key() -> None:
    assert "KEYS (repository_owner, repository_name, issue_id)" in _sql("issues.sql")


def test_an_invalid_row_fails_the_update() -> None:
    view = _sql("landed_issue_changes.sql")

    assert view.count("CONSTRAINT ") == view.count("ON VIOLATION FAIL UPDATE") == 3


def test_the_pipeline_reads_the_auto_loader_table() -> None:
    catalog = "github_engineering_analytics_test"

    source = _pipeline()["configuration"]["source_table"]

    assert source.replace("${var.catalog}", catalog) == paths_for(catalog).table


def test_the_pipeline_writes_only_to_its_own_scratch_schema() -> None:
    assert _pipeline()["schema"] == "github_analytics_s7_lakeflow"
