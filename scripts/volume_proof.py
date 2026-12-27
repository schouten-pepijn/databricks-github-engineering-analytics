"""Prove that a managed Unity Catalog volume can be created and written in TEST.

Sprint 6, step 1. Auto Loader reads landed files from a volume, so before any
ingestion is built we check three things:

1. the volume is created as a MANAGED volume (Databricks owns its storage),
2. a small JSON file can be uploaded into it and read back unchanged,
3. the volume is listed with the expected type and path.

TEST only. Everything is created in one scratch schema with a fixed prefix, so
the cleanup is a single DROP SCHEMA on an exact name. Run without arguments to
create and check; run with --drop only after the contents were shown and the
drop was approved.
"""

from __future__ import annotations

import io
import json
import sys

from databricks.connect import DatabricksSession

from databricks.sdk import WorkspaceClient

CATALOG = "github_engineering_analytics_test"
SCHEMA = "github_analytics_s6_probe"
VOLUME = "landing_probe"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
FILE_PATH = f"{VOLUME_PATH}/input/probe_issue.json"

PROBE_RECORD = {"id": 1, "number": 1, "title": "volume probe", "state": "open"}


def check(condition: bool, message: str) -> None:
    """Fail loudly; unlike assert, this stays active under python -O."""
    if not condition:
        raise SystemExit(f"CHECK FAILED: {message}")


def main() -> None:
    check(CATALOG.endswith("_test"), "catalog must end with _test")
    spark = (
        DatabricksSession.builder.profile("databricks-dev").serverless().getOrCreate()
    )
    workspace = WorkspaceClient(profile="databricks-dev")

    if "--drop" in sys.argv:
        _ = spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
        print("DROPPED", f"{CATALOG}.{SCHEMA}")
        return

    # 1. Create the scratch schema and a managed volume inside it. "IF NOT EXISTS"
    #    keeps a repeated run from failing, and a MANAGED volume has no external
    #    location to set up.
    _ = spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    _ = spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

    volume_type = spark.sql(
        "SELECT volume_type FROM system.information_schema.volumes "
        + f"WHERE volume_catalog = '{CATALOG}' AND volume_schema = '{SCHEMA}' "
        + f"AND volume_name = '{VOLUME}'"
    ).collect()
    check(len(volume_type) == 1, "volume is not listed in information_schema")
    check(volume_type[0][0] == "MANAGED", f"expected MANAGED, got {volume_type[0][0]}")
    print("VOLUME", f"{CATALOG}.{SCHEMA}.{VOLUME}", "type", volume_type[0][0])

    # 2. Upload one small JSON file and read the same bytes back.
    payload = json.dumps(PROBE_RECORD).encode("utf-8")
    _ = workspace.files.upload(FILE_PATH, io.BytesIO(payload), overwrite=True)

    contents = workspace.files.download(FILE_PATH).contents
    if contents is None:
        raise SystemExit("CHECK FAILED: the download returned no contents")
    readback = contents.read()

    check(readback == payload, "the file read back differs from what was uploaded")
    print("ROUNDTRIP", FILE_PATH, "bytes", len(readback))

    # 3. The file is visible in the listing of its directory.
    names = [
        entry.name
        for entry in workspace.files.list_directory_contents(f"{VOLUME_PATH}/input")
    ]
    check("probe_issue.json" in names, f"file not listed, found {names}")
    print("LISTING", names)
    print("OK")


if __name__ == "__main__":
    main()
