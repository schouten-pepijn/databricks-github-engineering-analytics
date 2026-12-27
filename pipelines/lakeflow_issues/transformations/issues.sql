-- Current state of every Issue, maintained by AUTO CDC instead of MERGE.
CREATE OR REFRESH STREAMING TABLE issues;

CREATE FLOW issues_cdc AS AUTO CDC INTO issues
FROM STREAM(landed_issue_changes)
KEYS (repository_owner, repository_name, issue_id)
-- Newest source state wins. At an equal updated_at the later ingestion wins,
-- like the ">=" guard of the Python MERGE; the rest only makes ties stable.
SEQUENCE BY STRUCT(updated_at, ingested_at, source_run_id, page_or_batch_reference)
-- Exactly the columns of the real Silver table.
COLUMNS (
  repository_owner,
  repository_name,
  issue_id,
  issue_number,
  title,
  state,
  is_pull_request,
  author_user_id,
  created_at,
  updated_at,
  closed_at,
  source_run_id
)
STORED AS SCD TYPE 1;
