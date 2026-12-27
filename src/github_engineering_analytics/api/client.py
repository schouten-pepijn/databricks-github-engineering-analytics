"""GitHub REST client with bounded retries for transient failures."""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, ClassVar, final, override

import requests
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)
from tenacity.wait import wait_base


class GitHubApiError(RuntimeError):
    """Base exception for GitHub API errors."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        """Keep the HTTP status, for callers that expect some failures."""
        super().__init__(message)
        self.status_code: int | None = status_code


class GitHubRetryableError(GitHubApiError):
    """Base exception for retryable GitHub API errors."""


@final
class GitHubRateLimitError(GitHubRetryableError):
    """Raised when GitHub rate limiting is encountered."""

    def __init__(
        self,
        message: str,
        retry_after_seconds: float | None = None,
    ) -> None:
        """Store the optional server-directed delay for the retry strategy."""
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class GitHubServerError(GitHubRetryableError):
    """Raised for retryable GitHub 5xx responses."""


@final
class WaitGitHubRateLimit(wait_base):
    """Use GitHub's requested delay before falling back to local backoff.

    If GitHub explicitly provides a retry delay through Retry-After
    or X-RateLimit-Reset, that delay is used. Otherwise the fallback
    Tenacity wait strategy is used.
    """

    def __init__(self, fallback: wait_base) -> None:
        """Create the strategy with the wait policy used as a fallback."""
        self.fallback = fallback

    @override
    def __call__(self, retry_state: RetryCallState) -> float:
        """Return the server delay when present, otherwise the fallback delay."""
        if retry_state.outcome is not None:
            exception = retry_state.outcome.exception()

            if isinstance(exception, GitHubRateLimitError):
                if exception.retry_after_seconds is not None:
                    return exception.retry_after_seconds

        return self.fallback(retry_state)


@final
class GitHubClient:
    """Retrieve GitHub repository data without exposing HTTP details to callers.

    Authentication is optional to support public repositories. All requests use
    a finite timeout and retry only failures that are expected to be transient.
    """

    BASE_URL = "https://api.github.com"

    RETRYABLE_STATUS_CODES: ClassVar[set[int]] = {
        500,
        502,
        503,
        504,
    }

    def __init__(
        self,
        token: str | None = None,
        timeout_seconds: int = 30,
        max_attempts: int = 5,
    ) -> None:
        """Create a client with optional token authentication and bounded retries."""
        self.timeout_seconds = timeout_seconds

        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "github-engineering-analytics",
        }

        if token:
            headers["Authorization"] = f"Bearer {token}"

        self.session = requests.Session()
        self.session.headers.update(headers)

        # The retry policy answers three questions: which errors are worth
        # retrying, how many attempts to make, and how long to wait between them.
        self.retrying = Retrying(
            # Only transient failures. A 400, 401 or 404 would fail again.
            retry=retry_if_exception_type(
                (
                    GitHubRetryableError,
                    requests.Timeout,
                    requests.ConnectionError,
                )
            ),
            # The total number of attempts, including the first one.
            stop=stop_after_attempt(max_attempts),
            # Use GitHub's own delay when it gives one; otherwise back off
            # 1s, 2s, 4s ... up to a maximum of 30s.
            wait=WaitGitHubRateLimit(
                fallback=wait_exponential(
                    multiplier=1,
                    min=1,
                    max=30,
                )
            ),
            # After the last attempt raise the original error, not tenacity's
            # RetryError wrapper, so callers can catch the real exception type.
            reraise=True,
        )

    def _request(
        self,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> requests.Response:
        """Execute a request with retry handling.

        Retries:
        - GitHub rate-limit errors
        - HTTP 500/502/503/504
        - requests.Timeout
        - requests.ConnectionError

        Does not retry regular client errors such as 400, 401 or 404.
        """
        return self.retrying(
            self._request_once,
            method,
            url,
            **kwargs,
        )

    def _request_once(
        self,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> requests.Response:
        """Execute exactly one HTTP request."""
        response = self.session.request(
            method=method,
            url=url,
            timeout=self.timeout_seconds,
            **kwargs,
        )

        # The order of these checks matters. A rate limit can arrive as a 403 or
        # a 429, so it is recognized first; otherwise the generic error handling
        # below would treat it as a permanent failure.
        if self._is_rate_limited(response):
            retry_after_seconds = self._get_rate_limit_delay(response)
            message = (
                "GitHub API rate limit exceeded: "
                f"{response.status_code} {response.text}"
            )

            raise GitHubRateLimitError(
                message,
                retry_after_seconds=retry_after_seconds,
            )

        if response.status_code in self.RETRYABLE_STATUS_CODES:
            raise GitHubServerError(
                f"GitHub server error: {response.status_code} {response.text}"
            )

        # Anything else that is not a success (400, 401, 404 ...) is a request or
        # configuration problem. It is not retried.
        if not response.ok:
            raise GitHubApiError(
                f"GitHub API request failed: {response.status_code} {response.text}",
                status_code=response.status_code,
            )

        return response

    @staticmethod
    def _is_rate_limited(
        response: requests.Response,
    ) -> bool:
        """Recognize GitHub's explicit and implicit rate-limit responses."""
        if response.status_code == 429:
            return True

        if response.status_code == 403:
            # A regular 403 is not retryable. GitHub marks primary-limit 403s
            # with this header, which makes the distinction actionable.
            remaining = response.headers.get("X-RateLimit-Remaining")

            if remaining == "0":
                return True

        return False

    @staticmethod
    def _get_rate_limit_delay(
        response: requests.Response,
    ) -> float | None:
        """Prefer GitHub's server-provided retry delay over local backoff."""
        retry_after = response.headers.get("Retry-After")

        if retry_after is not None:
            try:
                return max(float(retry_after), 0.0)
            except ValueError:
                # An unreadable header is ignored; try the next source of a delay.
                pass

        # X-RateLimit-Reset is the epoch second at which the limit resets, so the
        # delay is the time left until then (never negative).
        reset_at = response.headers.get("X-RateLimit-Reset")

        if reset_at is not None:
            try:
                reset_timestamp = float(reset_at)

                return max(
                    reset_timestamp - time.time(),
                    0.0,
                )
            except ValueError:
                pass

        # No usable header: the caller falls back to exponential backoff.
        return None

    def issue_status(self, owner: str, repository: str, number: int) -> int:
        """Return the HTTP status of one Issue, without following a redirect.

        A redirect is the interesting answer: following it would make a moved
        Issue look like one that is still here.
        """
        url = f"{self.BASE_URL}/repos/{owner}/{repository}/issues/{number}"
        try:
            response = self._request(method="GET", url=url, allow_redirects=False)
        except GitHubApiError as error:
            if error.status_code in (404, 410):
                return error.status_code
            raise
        return response.status_code

    def iter_issues(
        self,
        owner: str,
        repository: str,
        since: datetime | None = None,
        per_page: int = 100,
        sort: str = "updated",
    ) -> Iterator[dict[str, object]]:
        """Iterate over every issue record updated on or after ``since``.

        GitHub's issues endpoint also returns pull requests. Retain both raw
        record types here; Silver owns their classification. ``since`` must be
        timezone-aware so the incremental extraction boundary is unambiguous.
        """
        if not 1 <= per_page <= 100:
            raise ValueError("per_page must be between 1 and 100")

        url = f"{self.BASE_URL}/repos/{owner}/{repository}/issues"

        # Oldest-updated first. An Issue edited while we are paging then moves to
        # the end of the list instead of shifting earlier pages, so page-number
        # pagination does not skip records.
        params: dict[str, str | int] = {
            "state": "all",
            "sort": sort,
            "direction": "asc",
            "per_page": per_page,
            "page": 1,
        }

        if since is not None:
            if since.tzinfo is None or since.utcoffset() is None:
                raise ValueError("since must be timezone-aware")

            params["since"] = since.astimezone(UTC).isoformat().replace("+00:00", "Z")

        while True:
            # Send a copy: this loop changes "page" in place afterwards.
            response = self._request(
                method="GET",
                url=url,
                params=params.copy(),
            )

            records = response.json()

            if not isinstance(records, list):
                raise GitHubApiError(
                    "Expected GitHub API response to contain a list of issues."
                )

            if not records:
                break

            yield from records

            # A short final page proves there are no later pages. A full page
            # needs another request because this endpoint has no parsed Link
            # header at this boundary.
            if len(records) < per_page:
                break

            params["page"] = int(params["page"]) + 1
