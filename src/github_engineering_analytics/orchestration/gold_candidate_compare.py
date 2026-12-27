"""Compare the incremental Gold candidate with a full build (TEST only).

Both builds must come from the same frozen Silver input. Rows are compared as
multisets in both directions (EXCEPT ALL, so duplicate rows count too).
Read-only: nothing is written.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

from github_engineering_analytics.orchestration.silver_replay import (
    require_test_catalog,
)

# Lineage columns are ignored by the change filter on purpose (see
# silver/changed_issues.py): an Issue that was only re-observed keeps its old
# source_run_id in the candidate, while a full build shows the newest run. They
# are compared separately and reported as drift, not as a business difference.
LINEAGE_COLUMNS = ("source_run_id",)

# Report name -> (candidate table, full-build table).
TABLE_PAIRS = {
    "fact_issue": ("fact_issue_incremental", "fact_issue"),
    "bridge_issue_label": ("bridge_issue_label_incremental", "bridge_issue_label"),
}


class CandidateMismatchError(RuntimeError):
    """Raised when the candidate differs from the full build."""


@dataclass(frozen=True)
class TableComparison:
    """The outcome for one table. -1 means the columns did not match."""

    name: str
    candidate_rows: int
    full_rows: int
    only_candidate: int
    only_full: int
    lineage_drift_rows: int

    @property
    def ok(self) -> bool:
        """Return True when both tables hold the same business rows."""
        return self.only_candidate == 0 and self.only_full == 0


def _compare_table(
    spark: SparkSession, name: str, candidate_table: str, full_table: str
) -> TableComparison:
    candidate_all = spark.table(candidate_table)
    full_all = spark.table(full_table)
    candidate = candidate_all.drop(*LINEAGE_COLUMNS)
    full = full_all.drop(*LINEAGE_COLUMNS)

    # Same columns in the same order, otherwise EXCEPT would compare wrongly.
    columns_equal = candidate.columns == full.columns
    return TableComparison(
        name=name,
        candidate_rows=candidate.count(),
        full_rows=full.count(),
        only_candidate=candidate.exceptAll(full).count() if columns_equal else -1,
        only_full=full.exceptAll(candidate).count() if columns_equal else -1,
        # Only meaningful when everything else is equal.
        lineage_drift_rows=(
            candidate_all.exceptAll(full_all).count() if columns_equal else -1
        ),
    )


def compare_gold_candidate(
    spark: SparkSession,
    *,
    catalog: str,
    candidate_schema: str,
    full_schema: str,
) -> list[TableComparison]:
    """Compare every table pair, or raise with all results if one differs."""
    _ = require_test_catalog(catalog)
    results = [
        _compare_table(
            spark,
            name,
            f"{catalog}.{candidate_schema}.{candidate_table}",
            f"{catalog}.{full_schema}.{full_table}",
        )
        for name, (candidate_table, full_table) in TABLE_PAIRS.items()
    ]
    if not all(result.ok for result in results):
        raise CandidateMismatchError(f"candidate differs from full build: {results}")
    return results
