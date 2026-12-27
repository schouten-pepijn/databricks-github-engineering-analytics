from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import cast

import pytest

from github_engineering_analytics.silver.issues import SilverIssue


def _valid_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "id": 1001,
        "number": 42,
        "title": "Improve retry handling",
        "state": "open",
        "user": {
            "id": 2001,
            "login": "octocat",
            "type": "User",
        },
        "created_at": "2026-09-20T10:00:00+02:00",
        "updated_at": "2026-09-20T11:30:00Z",
        "closed_at": None,
    }
    payload.update(overrides)
    return payload


def _from_payload(
    payload: dict[str, object],
    *,
    repository_owner: str = "psf",
    repository_name: str = "requests",
    source_run_id: str = "run-123",
) -> SilverIssue:
    return SilverIssue.from_bronze_row(
        repository_owner=repository_owner,
        repository_name=repository_name,
        issue_id=1001,
        raw_json=json.dumps(payload),
        source_run_id=source_run_id,
    )


def test_from_bronze_row_normalizes_a_valid_issue() -> None:
    issue = _from_payload(_valid_payload())

    assert issue == SilverIssue(
        repository_owner="psf",
        repository_name="requests",
        issue_id=1001,
        issue_number=42,
        title="Improve retry handling",
        state="open",
        is_pull_request=False,
        author_user_id=2001,
        created_at=datetime(2026, 9, 20, 8, 0, tzinfo=UTC),
        updated_at=datetime(2026, 9, 20, 11, 30, tzinfo=UTC),
        closed_at=None,
        source_run_id="run-123",
    )


def test_from_bronze_row_identifies_pull_requests() -> None:
    issue = _from_payload(_valid_payload(pull_request={}))

    assert issue.is_pull_request is True


def test_from_bronze_row_rejects_invalid_json() -> None:
    with pytest.raises(ValueError, match="raw_json must contain valid JSON"):
        _ = SilverIssue.from_bronze_row(
            repository_owner="psf",
            repository_name="requests",
            issue_id=1001,
            raw_json="not-json",
            source_run_id="run-123",
        )


def test_from_bronze_row_rejects_naive_timestamp() -> None:
    with pytest.raises(
        ValueError,
        match="payload\\['created_at'\\] must include timezone information",
    ):
        _ = _from_payload(_valid_payload(created_at="2026-09-20T10:00:00"))


def test_from_bronze_row_rejects_mismatched_issue_ids() -> None:
    with pytest.raises(
        ValueError, match="Bronze issue_id must match payload\\['id'\\]"
    ):
        _ = _from_payload(_valid_payload(id=2002))


@pytest.mark.parametrize(
    "user",
    [
        None,
        {"id": 0},
        {"id": "2001"},
    ],
)
def test_from_bronze_row_rejects_an_invalid_issue_author(user: object) -> None:
    """An Issue must expose a stable positive author ID for Gold joins."""
    with pytest.raises(
        ValueError,
        match=(
            r"payload\['user'\](?:\['id'\])? must be "
            r"(?:a JSON object|a positive integer)"
        ),
    ):
        _ = _from_payload(_valid_payload(user=user))


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("repository_owner", ""),
        ("repository_owner", 123),
        ("repository_name", ""),
        ("source_run_id", ""),
    ],
)
def test_from_bronze_row_rejects_invalid_bronze_metadata(
    field_name: str,
    value: object,
) -> None:
    with pytest.raises(ValueError, match=f"{field_name} must be a non-empty string"):
        if field_name == "repository_owner":
            # The cast preserves the deliberately invalid runtime value for this test.
            _ = _from_payload(_valid_payload(), repository_owner=cast(str, value))
        elif field_name == "repository_name":
            _ = _from_payload(_valid_payload(), repository_name=cast(str, value))
        else:
            _ = _from_payload(_valid_payload(), source_run_id=cast(str, value))
