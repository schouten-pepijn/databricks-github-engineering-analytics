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

Optional and not wired into the real pipeline. They build on the first edition.

| Document | Read it to learn |
|---|---|
| [Extension 1: Change Data Feed](docs/extensions/01-change-data-feed.md) | How to find only the Issues that changed between two Delta versions, the rules that are easy to get wrong, and what is not done yet. |
| [Extension 2: Incremental Gold candidate](docs/extensions/02-incremental-gold-candidate.md) | Building only the changed Issues, proving the result equals a full build, and moving the consumer positions last. |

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

- **Change Data Feed**: a tool that finds the Issues that changed between two
  Delta versions ([details](docs/extensions/01-change-data-feed.md)).
- **Incremental Gold candidate** for `fact_issue` and `bridge_issue_label`, proven
  equal to a full build on invented runs in scratch schemas
  ([details](docs/extensions/02-incremental-gold-candidate.md)). The real Gold
  tables are still built in full and no job uses it.
- **Next after v1.0.0:** the incremental Gold candidate is the **first addition**
  after the first release. What is left to finish it is listed in
  [what is not done yet](docs/extensions/02-incremental-gold-candidate.md#what-is-not-done-yet)
  and in the roadmap below.
- **Planned, not built:** Auto Loader ingestion, a Lakeflow comparison, a
  Databricks SQL dashboard, and proving snapshots against a real backlog change.

### Roadmap after v1.0.0

1. **Incremental Gold candidate (first addition).** Enable the Change Data Feed on
   the real Silver tables, make an idle run a clean no-op, wrap the batch in a
   Databricks job, prove it on a real data change, measure cost against the full
   build, and decide how to handle deletions at the source.
2. Then, in no fixed order: prove snapshots on a real backlog change, a small
   Databricks SQL dashboard, Auto Loader ingestion, a Lakeflow comparison.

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

### Before tagging v1.0.0

1. Run `task check` and `task test:integration`; confirm the TEST job run is
   green. DEV is not part of the release gate.
2. Tag `v1.0.0`.
