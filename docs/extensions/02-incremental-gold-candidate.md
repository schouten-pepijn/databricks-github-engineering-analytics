# Extension 2: The incremental Gold candidate

> **Extension, not part of the first edition.** The first edition (documents 1 to 5)
> is complete without this page. This is the **first addition after v1.0.0**.

The normal pipeline rebuilds the whole Gold layer on every run. This page explains
the experiment that builds **only the Issues that changed**, and how we prove that
the smaller build gives exactly the same answer as the full one. Read
[Extension 1: Change Data Feed](01-change-data-feed.md) first: it explains how the changed
Issues are found.

> **Status.** A manual **TEST job** that reads the real TEST Silver tables and has
> merged real changes. It writes only to `github_analytics_s5_*` schemas. The real
> Gold tables and their consumers are untouched. See
> [What is not done yet](#what-is-not-done-yet).

## The idea

Speed is only worth having if the result stays the same. So the rule of this
experiment is: **the incremental build must equal a full build**, row for row, for
the cases that are easiest to get wrong.

```mermaid
flowchart LR
    S["Silver<br/>(frozen at a Delta version)"] --> W["workset<br/>changed Issue keys"]
    W --> C["incremental candidate<br/>fact_issue_incremental<br/>bridge_issue_label_incremental"]
    S --> F["full build<br/>fact_issue<br/>bridge_issue_label"]
    C --> X{"equal?"}
    F --> X
    X -- "yes" --> P["move the consumer positions"]
    X -- "no" --> N["stop, positions stay"]
```

Four pieces make this work.

## 1. The workset as a table

dbt can only read tables, so the changed-Issue keys from the Change Data Feed are
written to a Delta table first.

[`write_workset`](../../src/github_engineering_analytics/orchestration/workset_table.py)
writes one row per changed Issue, with only the three key columns. It is built to be
safe to run by accident:

- It only runs in a catalog whose name ends in `_test`.
- The schema must match `github_analytics_s5_` followed by 1 to 40 lowercase letters,
  digits or `_`, matched in full, so a live schema name or `x; DROP` is refused.
- The table is **overwritten**, never appended to: a workset belongs to exactly one
  batch, so a stale batch cannot leak into the next one.
- After writing it counts the rows and fails if the count differs.

## 2. The candidate models

They live in `dbt/models/gold_candidate/`, not in `gold/`, so nothing serves them
to BI. Their tables carry an `_incremental` suffix.

| Model | Strategy | What it does |
|---|---|---|
| `fact_issue_incremental` | `merge` on `issue_key` | First run: reads all of Silver. Later runs: reads only the Issues in the workset and merges them in. |
| `bridge_issue_label_incremental` | `append` plus a pre-hook | A pre-hook deletes every bridge row of the workset Issues, then the model appends their current rows. |

The bridge needs the extra step because of one case. If an Issue **loses its last
label**, there is no new row to merge on, so a merge would leave the old row behind.
The delete therefore comes from the **workset**, not from the new rows. An Issue with
no labels left gets the delete but adds no rows. Running the same batch twice gives
the same table, because the second delete undoes the first append.

Both models filter with `where exists (...)` against the workset. Unlike a join, it
cannot multiply rows, even if the workset had a duplicate.

Two inputs are variables, so a proof can point dbt elsewhere without changing the
models: `silver_schema` (where Silver is read) and `workset_schema` (where the
workset table lives). A safety net in the schema macro refuses a build that reads a
different Silver but has no `gold_output_schema`, because it would overwrite the real
Gold tables with results from a frozen copy.

## 3. The same input for both builds

The live Silver moves on with every run, so a full build and an incremental build
would see different input. The proof therefore first copies the four Silver tables at
**pinned Delta versions** into their own schema
([`freeze_silver`](../../src/github_engineering_analytics/orchestration/silver_freeze.py)).
Each table has its own version numbers, so each is pinned separately.

[`compare_gold_candidate`](../../src/github_engineering_analytics/orchestration/gold_candidate_compare.py)
then compares the candidate with the full build in both directions (`EXCEPT ALL`,
so a duplicate row counts) and reports the row counts.

## 4. Positions that move last

The consumer must remember how far it has read. A control table
([`DeltaCdfConsumerPositionRepository`](../../src/github_engineering_analytics/control/cdf_consumer_position_repository.py))
stores one row per consumer and source table: the last Delta version processed.

- **All positions are written in a single MERGE**, so the Issues position and the
  labels position move together or not at all.
- A position **never moves back**: the MERGE only updates when the new version is
  equal or higher.
- The next range is `position + 1` up to the current version.

[`run_batch`](../../src/github_engineering_analytics/orchestration/incremental_batch.py)
fixes the order:

```mermaid
flowchart LR
    A["read positions<br/>and current versions"] --> B["plan one range<br/>per table"]
    B --> C["write workset"]
    C --> D["build candidate"]
    D --> E["compare with<br/>full build"]
    E --> F["commit positions<br/>(one MERGE)"]
```

Anything that fails before the last step leaves the positions where they were, so the
next run reads the same range again. Nothing is skipped.

Two rules protect the first run:

- The first run has no position, so it needs an explicit **baseline**: the version
  the candidate was last built from. Without one the run is refused instead of
  silently starting at version 0.
- A baseline next to stored positions is also refused, because it would silently
  reset them.

The versions are read **before** the batch and are exactly what gets committed. A
write that lands in Silver while the batch runs is therefore not covered by the new
position, and is read next time.

## The job

`github_incremental_batch` (`[TEST] GitHub incremental Gold batch`, in
[`resources/incremental_batch.job.yml`](../../resources/incremental_batch.job.yml))
runs the steps above as four tasks. It is started by hand.

```mermaid
flowchart LR
    P["prepare<br/>(Python)"] --> F["build_full<br/>(dbt)"]
    F --> C["build_candidate<br/>(dbt)"]
    C --> M["compare_and_commit<br/>(Python)"]
```

| Task | What it does |
|---|---|
| `prepare` | Reads the Silver versions, plans the ranges, freezes the four Silver tables, writes the workset, and records the versions in `batch_inputs`. |
| `build_full` | `dbt run` of `fact_issue` and `bridge_issue_label` on the frozen copy. |
| `build_candidate` | `dbt run` of the two candidate models on the same copy. |
| `compare_and_commit` | Compares, commits the positions only if equal, then drops the frozen and full schemas. |

The dbt steps are separate `dbt_task`s because a Python task has no dbt
credentials: the job supplies them to a `dbt_task` itself.

| Schema (`github_analytics_s5_...`) | Holds | Lifetime |
|---|---|---|
| `cand` | the candidate tables | grows from run to run |
| `workset` | the changed Issue keys | replaced every run |
| `control` | `cdf_consumer_positions`, `batch_inputs` | permanent |
| `frozen_r<run id>`, `full_r<run id>` | this run's input and full build | dropped after success |

An **idle run** (no new Silver version) skips no task: the workset is empty, the
positions stay where they are, and the comparison still runs.

**When a task fails**, no position moves. The frozen and full schemas stay for
inspection. Start a new run instead of repairing the failed one, because `prepare`
refuses to write over tables it already froze. Drop the leftover schemas by hand.

## What was proven

### In the job, on real TEST data (19 December 2026)

The first run (`461278545765024`, baseline 66 / 50) found no candidate tables, so
dbt built them from all of Silver. The two runs after it:

| Run | Workset | `fact_issue` rows | Bridge rows | Differences |
|---|---|---|---|---|
| `1121352505495717` no new data | 0 (`idle`) | 7,260 | 1,461 | 0 |
| `1016003393655759` after a full load | 3 changed Issues | 7,262 | 1,461 | 0 |

The last run is the one that shows the point: dbt merged a small workset into the
existing candidate and the result equals a full build. It reported 6 rows of
lineage drift in `fact_issue`, which is expected (see below).

### The failure path in the job (19 December 2026)

One row of the candidate (Issue 1) was changed by hand, after a new full load.

| Run | Result | Positions (issues / labels) |
|---|---|---|
| `155684301636394` pinned 70 / 54 | `compare_and_commit` failed: 1 row differs in `fact_issue` | stayed at 68 / 53 |
| `329911734660437` after restoring the row | succeeded, 0 differences | moved to 70 / 54 |

The failed run kept its frozen and full schemas; they were dropped by hand.

A hand edit is only repaired by the next merge of that Issue. An Issue that never
changes keeps the wrong value, and every later run keeps failing until the row is
restored or the candidate is rebuilt.

### On invented data in scratch schemas

The hard cases were proven earlier with
[`scripts/run_incremental_batch.py`](../../scripts/run_incremental_batch.py):

| Case | Issue | Result |
|---|---|---|
| Update | 1 (closed) | candidate equals full build |
| Last label removed | 2 | the bridge row is gone in both |
| Empty label set | 4 (new, no labels) | in the fact, absent from the bridge, in both |
| Repeated batch | the same workset twice | same table after the second run |

Result: `fact_issue` 5 rows, `bridge_issue_label` 4 rows, 0 differences in either
direction. The recovery proof ran like this:

1. With `--fail-after-write`: the candidate is built and equal to the full build,
   then the run stops. The position table has **no rows**.
2. The same run without the flag: the same 4-row workset, the comparison passes and
   **both positions move to version 4 in one commit**.

### The one known difference: `source_run_id`

Issue 5 was read again without a real change. The change filter ignores lineage
columns on purpose, so the candidate keeps `source_run_id = s4_run_1`, while a full
build shows the newest run `s4_run_2`. The comparison therefore leaves lineage
columns out of the equality check and reports them separately as
`lineage_drift_rows` (1 in `fact_issue`, 0 in the bridge). Do not read
`source_run_id` in the candidate as "the last run that saw this Issue".

## Run it yourself

The job needs the TEST catalog and `BUNDLE_VAR_sql_warehouse_id` (see
[Operations](../05-operations.md)).

```bash
task bundle:deploy:test

# First run only, when no position is stored yet. The baseline is the Silver
# version before the last pipeline write, after the feed was switched on.
databricks bundle run -t test github_incremental_batch \
  --params "baseline_issues=<version>,baseline_labels=<version>"

# Every later run
databricks bundle run -t test github_issues_full_load
databricks bundle run -t test github_incremental_batch
```

Find the versions with `DESCRIBE HISTORY` on `github_issues` and
`github_issue_labels`. To start over, drop the `cand` and `control` schemas.

The scratch proof (`scripts/run_incremental_batch.py`) keeps its candidate and
positions in `github_analytics_s5_proof_cand` and
`github_analytics_s5_proof_control`, so its invented rows never reach the job's
tables. A test guards that separation.

## How it is tested

| Level | What | Where |
|---|---|---|
| Unit tests | Safety guards of `write_workset`; the batch order (positions committed last); the planning rules; the position and batch-input MERGEs; the comparison; both job entry points; the job file's schema names | `tests/unit/test_workset_table.py`, `test_incremental_batch*.py`, `test_batch_*.py`, `test_gold_candidate_compare.py`, `test_cdf_consumer_position_repository.py` |
| dbt unit tests | The incremental SELECT of both models, for a first run and an incremental run | `dbt/models/gold_candidate/*.yml` |
| Live proof | The job on real TEST tables; the hard cases on invented data | the runs above, `scripts/workset_table_proof.py` |

Mock tests cannot see everything. A typo in a test helper (`return_vale`) and a space
inside a table name constant (`"changed_issues "`) both passed until the result was
checked. Check the outcome, not only that the tests are green.

## What is not done yet

- **Not a switch-over.** Nothing serves the candidate, and the existing Gold
  consumers still use the full build.
- **A removed label is not confirmed on real data.** The bridge row count did not
  change in the live run; the case is proven on invented data only.
- **Cost is not measured.** Every run also pays for a full build, to compare. The
  speed gain only appears once that check is no longer needed on every run.
- **A partial change is still an error.** If only one of the two Silver tables
  has a new version, the batch stops with `NothingToProcessError`.
- **Failed runs leave schemas behind**, to be dropped by hand.
- **TEST only.** The job has not run on DEV or PROD, and the code refuses a catalog
  that does not end in `_test`.
- **Deletions at the source** are still invisible, as described on the
  [Change Data Feed page](01-change-data-feed.md#what-is-not-done-yet).

Back to the [README](../../README.md).
