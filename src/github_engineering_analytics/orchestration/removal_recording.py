"""Record the confirmed removals of one repository (TEST only).

Compares Silver with the full GitHub listing and appends one row for each Issue
that answered 404 or 410 and is not recorded as removed already. Silver is not
changed here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

from github_engineering_analytics.api.client import GitHubClient
from github_engineering_analytics.bronze.issue_removals import (
    DeltaIssueRemovalWriter,
    IssueRemoval,
)
from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.orchestration.removal_report import build_report
from github_engineering_analytics.orchestration.silver_replay import (
    require_test_catalog,
)

REMOVED_STATUSES = (404, 410)
# More new removals than this in one run is treated as a fault, not as news.
MAX_NEW_FRACTION = 0.01


@dataclass(frozen=True)
class RecordResult:
    """What one run found and wrote."""

    known: int
    confirmed: int
    already_recorded: int
    recorded: int
    other: int


def record_removals(
    spark: SparkSession,
    client: GitHubClient,
    *,
    catalog: str,
    owner: str,
    repository: str,
    run_id: str,
    now: datetime,
) -> RecordResult:
    """Append the newly confirmed removals of one repository."""
    config = PipelineConfig(catalog=require_test_catalog(catalog))
    silver = spark.table(config.silver_issues_table)
    # Only live Issues are compared. The column appears with the first pipeline
    # run that knows about removals.
    if "deleted_at" in silver.columns:
        silver = silver.where(F.col("deleted_at").isNull())
    rows = (
        silver.where(F.col("repository_owner") == owner)
        .where(F.col("repository_name") == repository)
        .select("issue_id", "issue_number")
        .collect()
    )
    known = {int(row["issue_id"]): int(row["issue_number"]) for row in rows}
    report = build_report(client, owner=owner, repository=repository, known=known)

    # Only a plain "gone" answer counts. A transfer or an unexpected status stays
    # out until there is a rule for it.
    confirmed = [s for s in report.suspects if s.status in REMOVED_STATUSES]

    writer = DeltaIssueRemovalWriter(spark, config)
    writer.ensure_table()
    removed = writer.removed_ids(owner, repository)
    new = [s for s in confirmed if s.issue_id not in removed]
    if len(new) > MAX_NEW_FRACTION * len(known):
        raise ValueError(
            f"{len(new)} new removals out of {len(known)} known issues is above the "
            + f"{MAX_NEW_FRACTION:.0%} limit; nothing was recorded"
        )

    writer.append(
        [
            IssueRemoval(
                repository_owner=owner,
                repository_name=repository,
                issue_id=suspect.issue_id,
                issue_number=suspect.issue_number,
                status=suspect.status,
                observed_at=now,
                run_id=run_id,
            )
            for suspect in new
        ]
    )
    return RecordResult(
        known=len(known),
        confirmed=len(confirmed),
        already_recorded=len(confirmed) - len(new),
        recorded=len(new),
        other=len(report.suspects) - len(confirmed),
    )
