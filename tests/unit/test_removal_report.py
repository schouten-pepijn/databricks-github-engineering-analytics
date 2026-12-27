from unittest.mock import Mock

import pytest

from github_engineering_analytics.orchestration.removal_report import (
    MAX_LOOKUPS,
    Suspect,
    build_report,
)


def make_client(listed: list[int], statuses: dict[int, int] | None = None) -> Mock:
    client = Mock()
    client.iter_issues.return_value = iter([{"id": i} for i in listed])
    client.issue_status.side_effect = lambda _owner, _repo, n: (statuses or {})[n]
    return client


def report(client: Mock, known: dict[int, int]):
    return build_report(client, owner="o", repository="r", known=known)


def test_only_unlisted_issues_are_looked_up() -> None:
    client = make_client([1, 3, 9], {20: 301, 40: 410})

    result = report(client, {1: 10, 2: 20, 3: 30, 4: 40})

    assert result.suspects == (
        Suspect(2, 20, 301, "transferred"),
        Suspect(4, 40, 410, "removed"),
    )
    assert (result.known, result.listed, result.not_yet_loaded) == (4, 3, 1)
    assert client.issue_status.call_count == 2
    client.iter_issues.assert_called_once_with("o", "r", sort="created")


def test_an_issue_the_listing_skipped_is_reported_as_still_there() -> None:
    result = report(make_client([1], {20: 200}), {1: 10, 2: 20})

    assert [s.outcome for s in result.suspects] == ["still there"]


def test_an_unknown_answer_is_not_guessed() -> None:
    result = report(make_client([1], {20: 302}), {1: 10, 2: 20})

    assert result.suspects[0].outcome == "unexpected"


def test_an_empty_listing_never_means_everything_is_gone() -> None:
    client = make_client([])

    with pytest.raises(ValueError, match="listed no issues"):
        _ = report(client, {1: 10})
    client.issue_status.assert_not_called()


def test_too_many_suspects_stop_before_any_lookup() -> None:
    known = {i: i for i in range(MAX_LOOKUPS + 2)}
    client = make_client([0])

    with pytest.raises(ValueError, match="more than"):
        _ = report(client, known)
    client.issue_status.assert_not_called()


def test_no_known_issues_is_an_error() -> None:
    with pytest.raises(ValueError, match="no known issues"):
        _ = report(make_client([1]), {})
