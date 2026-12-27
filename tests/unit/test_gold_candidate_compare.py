from collections import Counter
from unittest.mock import Mock

import pytest

from github_engineering_analytics.orchestration.gold_candidate_compare import (
    CandidateMismatchError,
    compare_gold_candidate,
)

CATALOG = "github_engineering_analytics_test"


class FakeFrame:
    """The four DataFrame operations the comparison uses, on plain tuples."""

    def __init__(self, columns: list[str], rows: list[tuple[object, ...]]) -> None:
        self.columns = columns
        self.rows = rows

    def drop(self, *names: str) -> "FakeFrame":
        keep = [i for i, column in enumerate(self.columns) if column not in names]
        return FakeFrame(
            [self.columns[i] for i in keep],
            [tuple(row[i] for i in keep) for row in self.rows],
        )

    def exceptAll(self, other: "FakeFrame") -> "FakeFrame":
        left = Counter(self.rows) - Counter(other.rows)
        return FakeFrame(self.columns, list(left.elements()))

    def count(self) -> int:
        return len(self.rows)


def _frame(*rows: tuple[object, ...]) -> FakeFrame:
    return FakeFrame(["issue_key", "state", "source_run_id"], list(rows))


def _spark(candidate: FakeFrame, full: FakeFrame) -> Mock:
    def table(name: str) -> FakeFrame:
        if name.endswith("_incremental"):
            return candidate
        return full

    spark = Mock()
    spark.table.side_effect = table
    return spark


def _compare(spark: Mock):
    return compare_gold_candidate(
        spark,
        catalog=CATALOG,
        candidate_schema="github_analytics_s5_cand",
        full_schema="github_analytics_s5_full_r1",
    )


def test_equal_tables_pass_for_both_pairs() -> None:
    spark = _spark(_frame(("a", "open", "r1")), _frame(("a", "open", "r1")))

    results = _compare(spark)

    assert [r.name for r in results] == ["fact_issue", "bridge_issue_label"]
    assert all(r.ok and r.lineage_drift_rows == 0 for r in results)
    spark.table.assert_any_call(
        f"{CATALOG}.github_analytics_s5_cand.fact_issue_incremental"
    )
    spark.table.assert_any_call(f"{CATALOG}.github_analytics_s5_full_r1.fact_issue")


def test_a_lineage_only_difference_is_drift_not_a_mismatch() -> None:
    spark = _spark(_frame(("a", "open", "r1")), _frame(("a", "open", "r2")))

    results = _compare(spark)

    assert all(r.ok and r.lineage_drift_rows == 1 for r in results)


def test_a_business_difference_fails() -> None:
    spark = _spark(_frame(("a", "open", "r1")), _frame(("a", "closed", "r1")))

    with pytest.raises(CandidateMismatchError, match="fact_issue"):
        _ = _compare(spark)


def test_a_duplicate_row_counts_as_a_difference() -> None:
    row = ("a", "open", "r1")
    spark = _spark(_frame(row, row), _frame(row))

    with pytest.raises(CandidateMismatchError, match="only_candidate=1"):
        _ = _compare(spark)


def test_different_columns_fail() -> None:
    other = FakeFrame(["issue_key", "source_run_id"], [("a", "r1")])
    spark = _spark(_frame(("a", "open", "r1")), other)

    with pytest.raises(CandidateMismatchError, match="only_full=-1"):
        _ = _compare(spark)


def test_a_non_test_catalog_is_refused_before_any_read() -> None:
    spark = Mock()

    with pytest.raises(ValueError):
        _ = compare_gold_candidate(
            spark,
            catalog="github_engineering_analytics_prod",
            candidate_schema="a",
            full_schema="b",
        )
    spark.table.assert_not_called()
