"""Schema names for one incremental Gold batch (TEST only).

The batch reads the real Silver tables, but it writes only to scratch schemas
that start with ``github_analytics_s5_``. Two kinds of schema exist:

* fixed: the candidate (it grows from batch to batch), the workset (replaced on
  every batch) and the control schema that holds the consumer positions;
* per run: the frozen Silver copy and the full Gold build, named after the job
  run, so two batches never share an input and a leftover is easy to find.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from github_engineering_analytics.common.config import PipelineConfig
from github_engineering_analytics.orchestration.silver_freeze import (
    frozen_schema_name,
)
from github_engineering_analytics.orchestration.silver_replay import (
    require_test_catalog,
)

CANDIDATE_SCHEMA = "github_analytics_s5_cand"
WORKSET_SCHEMA = "github_analytics_s5_workset"
CONTROL_SCHEMA = "github_analytics_s5_control"
FULL_SCHEMA_PREFIX = "github_analytics_s5_full_"

# A Databricks job run id is a number. Digits only keeps every schema name that
# is built from it safe to put in SQL.
_RUN_ID = re.compile(r"[0-9]{1,20}")


@dataclass(frozen=True)
class IncrementalBatchConfig:
    """Names for one batch, built from the catalog and the job run id."""

    catalog: str
    run_id: str

    def __post_init__(self) -> None:
        _ = require_test_catalog(self.catalog)
        # fullmatch (not match) so that "123; DROP" is rejected.
        if not _RUN_ID.fullmatch(self.run_id):
            raise ValueError("run_id must be 1-20 digits")

    @property
    def label(self) -> str:
        """Return the run label used in per-run schema names (at most 21 chars)."""
        return f"r{self.run_id}"

    @property
    def frozen_schema(self) -> str:
        """Return the schema of the frozen Silver copy of this run."""
        return frozen_schema_name(self.label)

    @property
    def full_schema(self) -> str:
        """Return the schema of this run's full Gold build."""
        return f"{FULL_SCHEMA_PREFIX}{self.label}"

    @property
    def candidate_schema(self) -> str:
        """Return the fixed schema of the incremental candidate."""
        return CANDIDATE_SCHEMA

    @property
    def workset_schema(self) -> str:
        """Return the fixed schema that holds the changed-Issue workset."""
        return WORKSET_SCHEMA

    @property
    def silver(self) -> PipelineConfig:
        """Return the names of the real Silver tables the batch reads."""
        return PipelineConfig(catalog=self.catalog)

    @property
    def control(self) -> PipelineConfig:
        """Return names whose control schema is the scratch control schema."""
        return PipelineConfig(catalog=self.catalog, control_schema=CONTROL_SCHEMA)
