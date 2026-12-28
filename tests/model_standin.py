"""The Claude API as a script: the real SDK on a transport that answers from a list.

Adapted from `tests/fixtures/model_standin.py` of governed-metrics-mcp at e1dbbde.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx2

SONNET, HAIKU, OPUS = "claude-sonnet-5-6", "claude-haiku-5-5", "claude-opus-5-6"
# Not in the form of a real key, so only the registered value can catch it.
KEY = 'fake"key/with\\odd-characters-0123456789'
Answer = httpx2.Response | Exception | Callable[[dict[str, Any]], httpx2.Response]


def says(text: str = ".", model: str = SONNET, **usage: Any) -> httpx2.Response:
    counts = {
        "input_tokens": 1_000,
        "output_tokens": 100,
        "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0,
    } | usage
    return httpx2.Response(
        200,
        headers={"request-id": "req_ok"},
        json={
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn",
            "stop_sequence": None,
            "usage": counts,
        },
    )


def fails(status: int, words: str = "no", **headers: str) -> httpx2.Response:
    return httpx2.Response(
        status,
        headers={"request-id": "req_failed1", **headers},
        json={"type": "error", "error": {"type": "some_error", "message": words}},
    )


class Model(httpx2.BaseTransport):
    """Gives the answers in order and keeps each request. The last answer repeats if `again`."""

    def __init__(self, *answers: Answer, again: bool = False) -> None:
        self._answers, self._again = list(answers), again
        self.requests: list[httpx2.Request] = []

    @property
    def bodies(self) -> list[dict[str, Any]]:
        return [json.loads(request.content) for request in self.requests]

    def handle_request(self, request: httpx2.Request) -> httpx2.Response:
        request.read()
        self.requests.append(request)
        last = self._again and len(self._answers) == 1
        answer = self._answers[0] if last else self._answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        if callable(answer):
            return answer(json.loads(request.content))
        # A response object can be read once.
        return httpx2.Response(
            answer.status_code, headers=dict(answer.headers), content=answer.content
        )


def calls(*wanted: tuple[str, Any], stop: str = "tool_use", words: str = "") -> httpx2.Response:
    """A turn of the model with these tool calls, after a thought and maybe some words."""
    thought = {"type": "thinking", "thinking": "", "signature": "c2lnbmVk"}
    blocks: list[dict[str, Any]] = [thought]
    if words:
        blocks.append({"type": "text", "text": words})
    blocks += [
        {"type": "tool_use", "id": f"toolu_{n}", "name": name, "input": given}
        for n, (name, given) in enumerate(wanted)
    ]
    return httpx2.Response(
        200, json=json.loads(says().content) | {"content": blocks, "stop_reason": stop}
    )
