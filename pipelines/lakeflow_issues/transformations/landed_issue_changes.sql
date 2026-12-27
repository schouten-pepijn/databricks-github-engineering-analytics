-- Every landed observation of an Issue, normalized like silver/issues.py.
-- TEST experiment: the hand-written Python stays the real Silver.
--
-- A streaming table, because AUTO CDC needs a streaming source and only tables
-- take constraints in that form. PRIVATE: it is not published to the catalog.
-- One invalid row fails the update, as the Python transformer does.
CREATE OR REFRESH PRIVATE STREAMING TABLE landed_issue_changes (
  CONSTRAINT valid_keys EXPECT (
    issue_id > 0
    AND payload_issue_id = issue_id
    AND length(trim(repository_owner)) > 0
    AND length(trim(repository_name)) > 0
    AND length(trim(source_run_id)) > 0
  ) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_issue EXPECT (
    issue_number > 0
    AND length(trim(title)) > 0
    AND length(trim(state)) > 0
    AND author_user_id > 0
  ) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_timestamps EXPECT (
    created_at IS NOT NULL
    AND updated_at IS NOT NULL
    AND updated_at = source_updated_at
    AND ingested_at IS NOT NULL
    AND (closed_at_raw IS NULL OR closed_at IS NOT NULL)
  ) ON VIOLATION FAIL UPDATE
) AS
SELECT
  repository_owner,
  repository_name,
  issue_id,
  payload.number AS issue_number,
  payload.title AS title,
  payload.state AS state,
  -- Only pull requests carry this key; a missing key reads as a null struct.
  payload.pull_request IS NOT NULL AS is_pull_request,
  payload.user.id AS author_user_id,
  -- JSON has no timestamp type, so Auto Loader stored these as text.
  try_to_timestamp(payload.created_at) AS created_at,
  try_to_timestamp(payload.updated_at) AS updated_at,
  try_to_timestamp(payload.closed_at) AS closed_at,
  _run_id AS source_run_id,
  -- Helper columns: for the checks and the ordering, not part of the table.
  payload.id AS payload_issue_id,
  payload.closed_at AS closed_at_raw,
  try_to_timestamp(source_updated_at) AS source_updated_at,
  try_to_timestamp(_ingested_at) AS ingested_at,
  _page_or_batch_reference AS page_or_batch_reference
FROM STREAM(${source_table})
-- The row invented for the schema evolution proof is not an Issue.
WHERE _run_id <> 'invented-schema-probe';
