"""One HTTP server of the platform. Its errors never have the request or the answer in them."""

from typing import Any

import httpx2

from pipeline_oncall_agent.collectors.errors import SourceError


class Web:
    def __init__(self, source: str, transport: httpx2.BaseTransport | None, **more: Any) -> None:
        self._source = source
        # No proxy, no netrc and no redirect: the login goes to one address.
        self._client = httpx2.Client(
            trust_env=False, follow_redirects=False, timeout=30, transport=transport, **more
        )

    def send(self, method: str, url: str, **options: Any) -> httpx2.Response:
        try:
            return self._client.request(method, url, **options)
        except (httpx2.HTTPError, httpx2.InvalidURL, ValueError):
            pass
        # Outside the except block: the original error, which has the request, is not chained.
        raise self.error("does not answer")

    def json(self, answer: httpx2.Response) -> object:
        if answer.status_code in (401, 403):
            raise self.error("refused the login or the read")
        if not answer.is_success:
            raise self.error(f"answered with status {answer.status_code}")
        try:
            return answer.json()
        except (ValueError, RecursionError):
            pass
        raise self.error("the answer is not JSON")

    def error(self, what: str) -> SourceError:
        return SourceError(f"{self._source}: {what}")
