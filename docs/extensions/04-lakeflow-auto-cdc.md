# Extension 4: Lakeflow AUTO CDC

> **Extension, not part of the first edition.** The first edition (documents 1 to 5)
> is complete without this page. Read
> [Extension 3: Auto Loader](03-auto-loader.md) first: it produces the input.

The real Silver Issues table is built by hand-written Python: validate, pick the
latest observation, `MERGE`. This page builds the same table **declaratively**,
with a Lakeflow Spark Declarative Pipeline, and compares the two.

> **Status.** TEST only, started by hand. It reads the Auto Loader table and writes
> only to the scratch schema `github_analytics_s7_lakeflow`. The Python Silver
> stays the real one.

## The pipeline

```mermaid
flowchart LR
    A["issues_autoloader<br/>landed observations"] --> V["landed_issue_changes<br/>private streaming table<br/>normalize + check"]
    V -->|"AUTO CDC, SCD type 1"| I["issues<br/>one row per Issue"]
    I -. "compare" .- S["Silver github_issues<br/>built by Python"]
```

The code is in
[`pipelines/lakeflow_issues/transformations/`](../../pipelines/lakeflow_issues/transformations),
the resource in
[`lakeflow_issues.pipeline.yml`](../../resources/lakeflow_issues.pipeline.yml).

| Hand-written Python | Declarative version |
|---|---|
| `_require_valid_normalized_rows` raises | `CONSTRAINT ... EXPECT ... ON VIOLATION FAIL UPDATE` |
| Window that picks the latest row, then `MERGE` with `>=` | `SEQUENCE BY STRUCT(updated_at, ingested_at, source_run_id, page_or_batch_reference)` |
| `MERGE` condition on the business key | `KEYS (repository_owner, repository_name, issue_id)` |
| Explicit `whenMatchedUpdate` and `whenNotMatchedInsert` | Nothing: `STORED AS SCD TYPE 1` |
| `"pull_request" in payload` | `payload.pull_request IS NOT NULL` |

Timestamps arrive as text from Auto Loader, so the first table casts them with
`try_to_timestamp`. The invented row of the schema evolution proof is filtered out.

One rule differs: the Python tie-breaker ends with `raw_json`, which the landed
data no longer has. It only matters when two observations are equal in every
other ordering column.

A unit test keeps the column list, the key and the source table in step with the
Python code.

## What was proven (TEST, 27 December 2026)

Each time the table was compared with the real Silver table: the 11 business
columns in both directions (`EXCEPT ALL`), and `source_run_id` per Issue.

| Run | Input | `AUTO CDC` | Rows (both tables) | Differences |
|---|---|---|---|---|
| First load | four Bronze runs, 7,331 observations | 7,262 inserted | 7,262 | 0 |
| Incremental | a new full load, 15 observations | 4 inserted, 11 updated | 7,266 | 0 |

The incremental run shows the point: applied on top of an existing table, the
declarative flow matches the `MERGE`. The table history shows it as a `MERGE`.

## A lesson from the first attempt

The checks were first placed on a `LIVE VIEW`, because a `TEMPORARY VIEW` takes no
constraints. The update failed: a `LIVE VIEW` of that form cannot be read as a
stream, and `AUTO CDC` needs a streaming source. A **private streaming table**
takes constraints, can be streamed, and is not published to the catalog.

## Run it yourself

```bash
task bundle:deploy:test
databricks bundle run -t test github_issues_full_load    # new data
# export that run and ingest it: see Extension 3
databricks bundle run -t test github_lakeflow_issues
```

The comparison was run by hand:

```sql
SELECT repository_owner, repository_name, issue_id, issue_number, title, state,
       is_pull_request, author_user_id, created_at, updated_at, closed_at
FROM github_engineering_analytics_test.github_analytics_s7_lakeflow.issues
EXCEPT ALL
SELECT repository_owner, repository_name, issue_id, issue_number, title, state,
       is_pull_request, author_user_id, created_at, updated_at, closed_at
FROM github_engineering_analytics_test.github_analytics_silver.github_issues
-- and again with the two tables swapped
```

## What is not proven yet

- **Out-of-order arrival:** no older version arrived after a newer one.
- **Deletes:** the data has none, and the flow has no delete rule.
- **A bad row:** the constraints have never fired.
- **Issues only.** Users, labels and Issue labels were not built.
- **Cost** was not measured.
- **The export to files is still a manual script**, so the route is not automated.

Back to the [README](../../README.md).
