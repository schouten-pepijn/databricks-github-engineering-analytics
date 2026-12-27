# Extension 3: Auto Loader

> **Extension, not part of the first edition.** The first edition (documents 1 to 5)
> is complete without this page.

The normal pipeline writes GitHub responses straight into Bronze. This page covers
an experiment with the other common way data arrives: **as files**. Auto Loader
reads files from a volume, remembers which ones it has processed, and adapts when
their fields change.

> **Status.** TEST only, started by hand. It reads the real Bronze table to make
> its input files and writes only to the scratch schema
> `github_analytics_s6_landing`. The real Bronze table, Silver and the watermark
> are untouched.

## The route

```mermaid
flowchart LR
    B["Bronze<br/>one source run"] -->|"export script"| F["volume<br/>issues/run_id=.../part-n.jsonl"]
    F -->|"Auto Loader job"| T["issues_autoloader<br/>(scratch table)"]
    K[("checkpoint<br/>which files are done")] -.-> T
```

The files are exported from Bronze instead of fetched again from GitHub. That
makes no GitHub calls, leaves the watermark alone, and gives every landed row a
source row to compare with.

## 1. The landing files

[`export_run`](../../src/github_engineering_analytics/bronze/landing_export.py)
writes one Bronze run as JSON Lines, 1,000 lines per file. A line holds the Bronze
columns, with the issue as a nested `payload` object.

A file is **never rewritten**. A repeated export skips files that already hold the
same bytes, so a half-finished export can simply be run again. Other content under
an existing name is an error.

## 2. The stream

[`ingest_landing`](../../src/github_engineering_analytics/bronze/autoloader_ingest.py)
runs as the job `github_autoloader_ingest` with an `availableNow` trigger: it
processes every new file and stops.

| Choice | Why |
|---|---|
| `cloudFiles.inferColumnTypes=true` | Without it every JSON column, also the nested `payload`, is a string. |
| `schemaEvolutionMode=addNewColumns` and `mergeSchema` | A new field is added to the schema and to the Delta table. |
| `max_retries: 1` | A new field stops the stream once; the next attempt continues. |
| `_source_file` column | Which landed file each row came from. |
| State in `landing/_state/`, next to `issues/` | The stream must not read its own checkpoint as input. |

Two things in the resulting table are easy to miss:

- Timestamps are **strings**, because JSON has no timestamp type. Cast them, or
  give schema hints, before comparing with Bronze.
- There is a `run_id` column that no file contains. Auto Loader read it from the
  folder name `run_id=<id>`.

## What was proven (TEST, 27 December 2026)

| Proof | What was done | Result |
|---|---|---|
| First load | 9 files from two Bronze runs | 7,234 rows, nothing rescued, `issue_id` equals `payload.id` |
| Exactly once | the job again, no new files | still 7,234 rows |
| Schema evolution | one **invented** row with a new field at the top and one inside `payload` | first attempt `UnknownFieldException`, retry succeeded, both columns added, 7,235 rows |
| Checkpoint reset | the job with a new checkpoint name | **14,470 rows, 7,235 distinct**: every file loaded again |

After the last proof the table was restored to its state before it
(`RESTORE TABLE ... TO VERSION AS OF`). A later run of the job loaded only the two new files, with no
duplicates, so the original checkpoint stayed valid. The invented row (`issue_id = -1`,
`_run_id = 'invented-schema-probe'`) is still in the table and the volume.

### The lesson of the reset

The exactly-once guarantee belongs to the **checkpoint**, not to the table or the
files. A lost or renamed checkpoint duplicates every row, without any error. The
reverse also holds: dropping the table does not reload it, because the checkpoint
still remembers the files.

In this proof only the checkpoint was new. The schema location was shared, so the
schema was not inferred again.

## Run it yourself

```bash
# find a large source run in the Bronze table, then export it
uv run python scripts/export_landing.py --run-id <run id>

task bundle:deploy:test
databricks bundle run -t test github_autoloader_ingest
```

The job parameter `checkpoint_name` exists only for the reset proof. Any value
other than the default loads every file again.

## What is not done yet

- **No comparison with Bronze row by row.** Counts and ids were checked, not every
  column.
- **It does not feed the real Silver.** Only the
  [Lakeflow comparison](04-lakeflow-auto-cdc.md) reads the table.
- **The export is a script**, not a job, and runs through Databricks Connect.
- **A changed type** (for example a number that becomes text) was not tried.
- **TEST only.** Neither DEV nor PROD was run.

Back to the [README](../../README.md).
