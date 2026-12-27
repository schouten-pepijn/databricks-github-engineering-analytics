# GitHub Engineering Analytics

A small, complete data platform on Databricks. It reads the issues of a GitHub
repository (this project uses `psf/requests`), stores them safely, cleans them,
and serves them as a star schema that a BI tool can query. It is also built to
**teach**: every design choice has a reason, and the docs explain those reasons.

If you want to understand the *ideas* in this repository, start with the
[reading guide](#reading-guide) below. If you only want to run something, jump to
[Quick start](#quick-start).

## The idea in one minute

Think of a restaurant that wants to know how busy it is.

- Every order slip is kept in a drawer and **never thrown away or edited**.
  That is **Bronze**: the raw evidence.
- Each morning someone writes a tidy list of "what is the current state of every
  order". That is **Silver**: one clean row per thing.
- The owner wants a report: orders per day, per waiter, per dish. That is
  **Gold**: tables shaped for questions.
- A logbook records when the list was last updated and whether the last update
  went well. That is **Control**.

This repository does exactly that for GitHub issues, and adds two extras:
**replay** (rebuild a past state from the kept evidence) and **daily snapshots**
(see what the backlog looked like on a given day, not only today).

```mermaid
flowchart LR
    GH["GitHub REST API"] -->|"extract"| B["Bronze<br/>raw observations<br/>append-only"]
    B -->|"normalize and keep latest"| S["Silver<br/>current state<br/>one row per entity"]
    S -->|"dbt models and tests"| G["Gold<br/>star schema<br/>for BI"]
    B -.->|"read at a locked version"| SN["Snapshots<br/>backlog per day"]
    C[("Control<br/>runs, watermark,<br/>replay manifests")] -.->|"decides what to read<br/>and records the outcome"| B
    C -.-> SN
```

## Reading guide

The project has a finished **first edition** and a set of **extensions**. The first
edition is complete on its own; the extensions are experiments built on top of it.

### First edition

Read in this order. Each document stands on the previous one.

| # | Document | Read it to learn |
|---|---|---|
| 1 | [Concepts](docs/01-concepts.md) | The principles behind every table and job, and a glossary. Start here. |
| 2 | [Data model](docs/02-data-model.md) | Every table: its purpose, grain, columns, keys, and how tables relate (with diagrams). |
| 3 | [The pipeline](docs/03-pipeline.md) | The job DAG, what each task does, the run lifecycle, and how failures are handled. |
| 4 | [Replay and snapshots](docs/04-replay-and-snapshots.md) | Manifests, replaying the past, and daily backlog snapshots. |
| 5 | [Operations](docs/05-operations.md) | Environments, commands, jobs, testing, releases, resetting, and troubleshooting. |

### Extensions

Optional and not part of the real pipeline. They build on the first edition.

| Document | Read it to learn |
|---|---|
| [Extension 1: Change Data Feed](docs/extensions/01-change-data-feed.md) | How to find only the Issues that changed between two Delta versions, the rules that are easy to get wrong, and what is not done yet. |
| [Extension 2: Incremental Gold candidate](docs/extensions/02-incremental-gold-candidate.md) | Building only the changed Issues in a TEST job, proving the result equals a full build, and moving the consumer positions last. |
| [Extension 3: Auto Loader](docs/extensions/03-auto-loader.md) | Loading landed JSON files into a scratch table: exactly once, schema evolution, and what a checkpoint reset does. |
| [Extension 4: Lakeflow AUTO CDC](docs/extensions/04-lakeflow-auto-cdc.md) | Building the Silver Issues table declaratively and comparing it with the hand-written `MERGE`. |
| [Extension 5: Removed Issues](docs/extensions/05-removed-issues.md) | Finding Issues that GitHub no longer has and marking them, from Bronze evidence to Gold. |

## Where things live

```text
src/github_engineering_analytics/   Python package (becomes the deployable wheel)
  api/            GitHub REST client
  bronze/         extraction and the append-only Bronze writer
  silver/         normalization and MERGE logic per entity, plus replay
  control/        runs, watermark, replay manifests and CDF positions (state, not analytics)
  orchestration/  the entry points a Databricks job calls
  common/         naming (PipelineConfig), Delta helpers, test-catalog reset
dbt/              Gold and snapshot models, source contracts, dbt tests
resources/        Databricks job definitions (Declarative Automation Bundles)
tests/            unit tests (no Databricks) and integration tests (opt-in)
scripts/          manual helpers for manifests, replays and comparisons
fixtures/         small data sets used by tests
```

## Quick start

You need Python 3.12, [uv](https://docs.astral.sh/uv/), the
[Go Task](https://taskfile.dev) runner and the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/install).

```bash
task setup      # install dependencies (uv sync --dev)
task check      # lint, format check, type check and unit tests
```

Always run Python tools through `uv run` (or through `task`). A tool started
outside the project environment misses the Databricks adapters and fails with
errors such as "Could not find adapter type databricks".

Everything else (deploying, running jobs, resetting a test catalog) is in
[Operations](docs/05-operations.md).

## Environments at a glance

| Target | Catalog | Purpose |
|---|---|---|
| `dev` | `github_engineering_analytics_dev` | Default development copy. |
| `test` | `github_engineering_analytics_test` | Where learning, replays and experiments happen. |
| `prod` | `github_engineering_analytics_prod` | Production-mode target. Defined, not used for experiments. |

A replay refuses to run outside a `*_test` catalog; this is enforced in code. The
daily snapshot Job is a TEST job by convention (it is named and meant for TEST) but
the code does not enforce it.

Why these tools stay in TEST, and what it would take to move them, is explained in
[Operations](docs/05-operations.md#why-replays-and-snapshots-run-only-in-test).

## Status

### First edition (finished)

Built and proven on the TEST catalog:

- Extraction to Bronze (pagination, retries, rate limiting), normalization to
  Silver with idempotent MERGE, Gold star schema built with dbt, and a run
  lifecycle that only commits progress after Gold passed.
- One Databricks Job runs the whole chain, Bronze to Gold, and finalizes the
  watermark last.
- Immutable replay manifests and replay of Bronze into isolated Silver tables.
- Daily snapshot models with their own manual Job.
- DEV, TEST and PROD bundle targets, and GitHub Actions CI.

### Extensions (experimental, not in the real pipeline)

These were added after `v1.0.0` or are not part of it.

- **Change Data Feed**: finds the Issues that changed between two Delta versions.
  It is switched on for the two Silver tables it reads on TEST
  ([details](docs/extensions/01-change-data-feed.md)).
- **Incremental Gold batch** for `fact_issue` and `bridge_issue_label`. A manual
  TEST job merges only the changed Issues into a candidate, proves the result
  equals a full build of the same input, and only then moves its positions
  ([details](docs/extensions/02-incremental-gold-candidate.md)). Nothing serves
  the candidate: the real Gold tables are still built in full.
- **Auto Loader**: a manual TEST job loads JSON files, exported from Bronze, into a
  scratch table ([details](docs/extensions/03-auto-loader.md)).
- **Lakeflow AUTO CDC**: a TEST pipeline builds the Issues table from that scratch
  table and matches the hand-written Silver
  ([details](docs/extensions/04-lakeflow-auto-cdc.md)).
- **Removed Issues**: a TEST job records Issues that GitHub no longer has; the
  full load marks them and `fact_issue` shows `deleted_at`
  ([details](docs/extensions/05-removed-issues.md)).
- **Planned, not built:** a Databricks SQL dashboard, and proving snapshots
  against a real backlog change.

### Roadmap after v1.0.0

This is a learning project, so the order follows what each step teaches about
Databricks, not what a production system would need first. The incremental Gold
job (above) is the first addition and shipped in `v1.1.0`. Steps 1, 2 and 4 are done.

| # | Step | What it teaches |
|---|---|---|
| 1 | **Auto Loader ingestion** (done, [Extension 3](docs/extensions/03-auto-loader.md)) | Structured Streaming, `availableNow` triggers, checkpoints, schema evolution, managed volumes. |
| 2 | **Lakeflow AUTO CDC comparison** (done, [Extension 4](docs/extensions/04-lakeflow-auto-cdc.md)) | Declarative pipelines against the hand-written Silver MERGE, on the same data. |
| 3 | **Performance and cost measurement** | Reading Spark plans, Delta file health, query history and billing. Full against incremental Gold first; all three implementations at the end. |
| 4 | **Deletions at the source** (done, [Extension 5](docs/extensions/05-removed-issues.md)) | How a hard delete reaches Silver, the change feed and Gold. |
| 5 | **Schedules, alerts and orchestration** | Job triggers, failure notifications, and one parent job that runs the full load and then the batch. |
| 6 | **Databricks SQL dashboard** | AI/BI dashboards as code in the bundle. |
| 7 | **Cleanup after failed batch runs** | Job failure handling. |
| 8 | **Partial change in the incremental batch** | One Silver table moving without the other. |
| 9 | **Real-data proofs** | Snapshots on a real backlog change and a removed label. They only need real changes, so keep running the pipeline. |

Left out on purpose: switching the real Gold tables to incremental (only worth
reconsidering if step 3 shows a clear gain) and a second source repository.

### Known limitations of the first edition

- **Changing backlog is unproven on real data.** The snapshot logic for an issue
  that closes or a label that is removed is proven on a fixture only. See
  [Replay and snapshots](docs/04-replay-and-snapshots.md#what-is-proven-and-what-is-not).
- **No schedules.** Jobs are started by hand. `prod` is defined and deployable,
  but it is not scheduled and not used for experiments.
- **Integration tests are opt-in.** They need Databricks Connect and a dedicated
  catalog (`task test:integration`) and cover ingestion, Silver, control tables
  and changed-issue detection. CI runs lint, types, unit tests, the wheel build
  and `dbt parse`, but never queries Databricks. Gold and snapshots are verified
  by dbt tests and manual proof scripts.
- **One source repository.** The bundle is configured for `psf/requests` only.
- **No dashboard.** Gold is ready for BI, but none ships with the project.
