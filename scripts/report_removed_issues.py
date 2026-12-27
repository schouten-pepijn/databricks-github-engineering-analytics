"""Print which Issues in TEST Silver are no longer listed on GitHub. Read-only.

Run: uv run python scripts/report_removed_issues.py
Needs GITHUB_TOKEN: the full listing takes more requests than the anonymous
rate limit allows.
"""

import os
from collections import Counter

import pyspark.sql.functions as F
from databricks.connect import DatabricksSession

from github_engineering_analytics.api.client import GitHubClient
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.orchestration.removal_report import build_report

CATALOG = "github_engineering_analytics_test"
OWNER = "psf"
REPOSITORY = "requests"


def main() -> None:
    token = os.environ.get("GITHUB_TOKEN", "").strip()
    if not token:
        raise SystemExit("set GITHUB_TOKEN first")

    spark = (
        DatabricksSession.builder.profile("databricks-dev").serverless().getOrCreate()
    )
    silver = spark.table(PipelineConfig(catalog=CATALOG).silver_issues_table)
    if "deleted_at" in silver.columns:
        silver = silver.where(F.col("deleted_at").isNull())
    rows = (
        silver.where(F.col("repository_owner") == OWNER)
        .where(F.col("repository_name") == REPOSITORY)
        .select("issue_id", "issue_number")
        .collect()
    )
    known = {int(row["issue_id"]): int(row["issue_number"]) for row in rows}

    report = build_report(
        GitHubClient(token=token), owner=OWNER, repository=REPOSITORY, known=known
    )

    print(f"known in Silver : {report.known}")
    print(f"listed on GitHub: {report.listed}")
    print(f"not yet loaded  : {report.not_yet_loaded}")
    print(f"suspects        : {len(report.suspects)}")
    for suspect in report.suspects:
        print(f"  #{suspect.issue_number}: {suspect.status} {suspect.outcome}")
    print(dict(Counter(suspect.outcome for suspect in report.suspects)))


if __name__ == "__main__":
    main()
