"""Compare the incremental Gold candidate with a full build (TEST only).

A thin caller of orchestration/gold_candidate_compare.py for the scratch proof.
"""

from databricks.connect import DatabricksSession

from github_engineering_analytics.orchestration.gold_candidate_compare import (
    compare_gold_candidate,
)

CATALOG = "github_engineering_analytics_test"
CANDIDATE_SCHEMA = "github_analytics_s5_proof_cand"
FULL_SCHEMA = "github_analytics_s5_full_end"


def main() -> None:
    spark = (
        DatabricksSession.builder.profile("databricks-dev").serverless().getOrCreate()
    )
    for result in compare_gold_candidate(
        spark,
        catalog=CATALOG,
        candidate_schema=CANDIDATE_SCHEMA,
        full_schema=FULL_SCHEMA,
    ):
        print("COMPARE", result)
    print("OK")


if __name__ == "__main__":
    main()
