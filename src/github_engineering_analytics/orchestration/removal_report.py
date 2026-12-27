"""Find Issues that Silver holds but GitHub no longer lists. Read-only.

A missing Issue is only a suspect: paging can skip a record. Each one is looked
up on its own before it gets a verdict. Nothing is written anywhere.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from github_engineering_analytics.api.client import GitHubClient

# A guard, not a tuning knob: this many suspects means the fetch is wrong or
# something large happened, and a person should look first.
MAX_LOOKUPS = 100

# Believed meanings of the answers of GET /issues/{number}. The report prints the
# raw status too, so a wrong assumption is visible.
OUTCOMES = {200: "still there", 301: "transferred", 404: "removed", 410: "removed"}


@dataclass(frozen=True)
class Suspect:
    """One Issue that Silver knows and the full listing did not contain."""

    issue_id: int
    issue_number: int
    status: int
    outcome: str


@dataclass(frozen=True)
class RemovalReport:
    """What one comparison found."""

    known: int
    listed: int
    not_yet_loaded: int
    suspects: tuple[Suspect, ...]


def build_report(
    client: GitHubClient,
    *,
    owner: str,
    repository: str,
    known: Mapping[int, int],
) -> RemovalReport:
    """Compare ``known`` (issue_id to issue_number) with what GitHub lists now."""
    if not known:
        raise ValueError("no known issues to compare with")

    # Sorted by creation: an edit during paging then cannot reorder the list.
    listed: set[object] = {
        issue.get("id")
        for issue in client.iter_issues(owner, repository, sort="created")
    }
    if not listed:
        raise ValueError("GitHub listed no issues; refusing to compare")

    missing = sorted(set(known) - listed)
    if len(missing) > MAX_LOOKUPS:
        raise ValueError(
            f"{len(missing)} of {len(known)} known issues are not listed, more than "
            + f"{MAX_LOOKUPS}; check the fetch before looking them up"
        )

    suspects: list[Suspect] = []
    for issue_id in missing:
        number = known[issue_id]
        status = client.issue_status(owner, repository, number)
        outcome = OUTCOMES.get(status, "unexpected")
        suspects.append(Suspect(issue_id, number, status, outcome))

    return RemovalReport(
        known=len(known),
        listed=len(listed),
        not_yet_loaded=len(listed - set(known)),
        suspects=tuple(suspects),
    )
