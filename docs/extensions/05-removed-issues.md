# Extension 5: Removed Issues

> **Extension.** Added after the first edition. Unlike the other extensions, part
> of it runs in the **real pipeline**: every full load applies the removals to
> Silver.

An Issue that is deleted on GitHub used to stay in the platform for good. An
incremental load only asks for Issues that were updated, so a removed Issue is
simply never mentioned again, and no `MERGE` ever deletes a row.

This page describes the **soft delete**: the row is kept and marked.

## The route

```mermaid
flowchart LR
    G["GitHub<br/>full listing"] --> C["compare with<br/>live Silver Issues"]
    C --> L["look up each<br/>missing Issue"]
    L -->|"404 or 410"| R["Bronze<br/>github_issue_removals<br/>append only"]
    R --> S["Silver<br/>deleted_at, removal_reason"]
    S --> F["Gold fact_issue<br/>deleted_at"]
```

A removal is **evidence, like an observation**. It is recorded in Bronze, and the
state in Silver is derived from it, so a rebuild gives the same answer.

## 1. Find and confirm

[`build_report`](../../src/github_engineering_analytics/orchestration/removal_report.py)
lists all Issues sorted by creation, so an edit during paging cannot reorder the
list. A missing Issue is only a suspect: each is looked up on its own, without
following redirects, so a transfer is not mistaken for an Issue that still exists.

```bash
uv run --env-file .env python scripts/report_removed_issues.py   # read-only
```

## 2. Record

The TEST job `github_record_removals` appends one row per confirmed removal to
`github_issue_removals`.

| Rule | Why |
|---|---|
| Only 404 and 410 are recorded | A transfer or an unexpected answer has no rule yet. |
| A removal is recorded once | A rerun adds nothing, unless the Issue was seen again in between. |
| More than 1% new removals records nothing | That is more likely a fault than news. |
| More than 100 missing Issues stops before any lookup | Check the fetch first. |

## 3. Apply

After its Issues `MERGE`, the full load sets `deleted_at` and `removal_reason`:

> An Issue is removed when its newest removal is later than its newest
> observation.

An Issue that is seen again loses the mark by the same rule. Rows that already
agree are not updated.

## 4. Serve

`fact_issue` carries `deleted_at`. To count only Issues that exist:

```sql
SELECT count(*) FROM fact_issue WHERE deleted_at IS NULL;
```

The incremental candidate has the same column. `on_schema_change` added it to the
existing table without a rebuild.

`fact_issue` needs the Silver column. A Gold build alone, on a catalog that has
not had a full load since this change, fails.

## What was proven (TEST, 27 December 2026)

| Step | Result |
|---|---|
| Report | 14 Issues in Silver that GitHub no longer lists; all answered 404 |
| Record, first run | 14 rows written |
| Record, second run | 0 rows written, 14 already recorded |
| Full load, twice | 14 Issues marked; the second run changed no row |
| Gold | 14 marked in `fact_issue`, none of them open |
| Incremental batch | 14 marked in the candidate; 0 differences from the full build |

A first attempt failed with 401: the token in the secret scope was no longer
valid. Nothing was written, and the job passed after the secret was replaced.

## Limits

- **A wrong mark is slow to undo.** A marked Issue is no longer compared with
  GitHub. It is restored only when an extraction sees it again, which needs an
  update to the Issue.
- **Restore is proven by unit tests only.** No removed Issue has come back.
- **Transfers are not handled**; none has been seen.
- **Snapshots, replays and the Lakeflow pipeline ignore removals.** Daily
  snapshots still count a removed Issue.
- **The removals job is started by hand**, and only runs in a `*_test` catalog.
- **Users, labels and Issue labels** are not marked.

Back to the [README](../../README.md).
