"""Export one Bronze run into the landing volume (TEST only).

Run: uv run python scripts/export_landing.py --run-id <job run id>
"""

import argparse

from databricks.connect import DatabricksSession

from databricks.sdk import WorkspaceClient
from github_engineering_analytics.bronze.landing_export import (
    VolumeFileStore,
    export_run,
)

CATALOG = "github_engineering_analytics_test"


def main() -> None:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    spark = (
        DatabricksSession.builder.profile("databricks-dev").serverless().getOrCreate()
    )
    # Timestamps are formatted in this session, with a literal "Z".
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    store = VolumeFileStore(WorkspaceClient(profile="databricks-dev"))

    print("EXPORT", export_run(spark, store, catalog=CATALOG, run_id=args.run_id))


if __name__ == "__main__":
    main()
