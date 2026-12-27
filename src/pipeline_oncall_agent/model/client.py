"""The one place that calls the model: one address, one key, one model, and a reservation of the
most each request can cost before it is sent.

Adapted from `evals/harness/api.py` of governed-metrics-mcp at e1dbbde.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable
from decimal import Decimal
from types import TracebackType
from typing import Any, Literal, Self

import anthropic
import httpx2
from anthropic.types import Message

from pipeline_oncall_agent.model.credentials import take_key
from pipeline_oncall_agent.model.errors import ApiFailure, PaidRunError
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.prices import Usage, cost_usd, most_usd, price_of
from pipeline_oncall_agent.model.spending import Spending, spending_by_stage

Effort = Literal["low", "medium", "high", "xhigh", "max"]

BASE_URL = "https://api.anthropic.com"
MAX_OUTPUT_TOKENS = 16_000
SDK = f"anthropic {anthropic.__version__}"
# The API adds text of its own when a request has tools: 286 tokens at most for these models, on
# the pricing page.
_HIDDEN_INPUT_TOKENS = 3_000
# For these a token is never shorter than a byte. An image or a document can be sent as a short
# reference, and a server tool costs money of its own.
_COUNTED_BLOCKS = {"text", "thinking", "redacted_thinking", "tool_use", "tool_result"}
_RETRY_WAITS = (5, 30)
_LONGEST_WAIT = 60
# There was no connection yet, so nothing can have been billed.
_NEVER_SENT = (httpx2.ConnectError, httpx2.ConnectTimeout, httpx2.PoolTimeout)


def start_paid_run(stage: Stage, run: str, model: str, effort: Effort) -> ModelClient:
    """The client of a run. Raises `PaidRunError` when the key, the price or the record is missing
    or wrong, before anything is sent or written."""
    key = take_key(os.environ)
    client = ModelClient(key, Spending(stage, run), model, effort)
    spending_by_stage()
    return client


class ModelClient:
    def __init__(
        self,
        key: str,
        spending: Spending,
        model: str,
        effort: Effort,
        transport: httpx2.BaseTransport | None = None,
        wait: Callable[[float], None] = time.sleep,
    ) -> None:
        price_of(model, 0)
        self.model, self.effort = model, effort
        # No proxy, no netrc and no redirect: the key goes to one address.
        options: dict[str, Any] = {"trust_env": False, "follow_redirects": False}
        if transport is not None:
            options["transport"] = transport
        self._client = anthropic.Anthropic(
            api_key=key,
            base_url=BASE_URL,
            # Retried here, where each attempt has a reservation of its own.
            max_retries=0,
            open_telemetry=False,
            http_client=anthropic.DefaultHttpxClient(**options),
        )
        self._spending = spending
        self._wait = wait

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._client.close()

    def ask(
        self, system: str, tools: list[dict[str, Any]], messages: list[dict[str, Any]]
    ) -> tuple[Message, Usage]:
        """One answer of the model. Raises `SpendingLimit` before a request that could pass the
        limit, and `ApiFailure` when there is no answer.

        `messages` is plain JSON. An answer goes back as `block.to_dict(mode="json")` for each of
        its blocks, the thinking ones included.
        """
        _check_countable(tools, messages)
        request = {
            "model": self.model,
            "max_tokens": MAX_OUTPUT_TOKENS,
            # No `fallbacks`: another model would answer after a refusal, and the result would not
            # belong to one model.
            "output_config": {"effort": self.effort},
            # The listed price. A workspace can default to US-only inference, at 1.1 times it.
            "inference_geo": "global",
            # The system prompt and tools are the same in every conversation; the second marker
            # moves along with the conversation. Both last 5 minutes.
            "system": [{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            "cache_control": {"type": "ephemeral"},
            "tools": tools,
            "messages": messages,
        }
        size = len(json.dumps(request, ensure_ascii=False).encode()) + _HIDDEN_INPUT_TOKENS
        most = most_usd(self.model, size, MAX_OUTPUT_TOKENS)
        for wait in (*_RETRY_WAITS, None):
            number = self._spending.reserve(most, self.model)
            try:
                message = self._client.messages.create(**request)
            except anthropic.APIStatusError as exc:
                if _refused(exc.status_code):
                    self._spending.settle(number, Decimal(0))
                again = _worth_retrying(exc)
                failure, asked = _described(exc), exc.response.headers.get("retry-after", "")
            except anthropic.APIConnectionError as exc:
                if isinstance(exc.__cause__, _NEVER_SENT):
                    self._spending.settle(number, Decimal(0))
                again, failure, asked = True, _described(exc), ""
            except (anthropic.APIError, json.JSONDecodeError) as exc:
                again, failure, asked = False, _described(exc), ""
            else:
                return message, self._settle(number, message)
            if not again or wait is None:
                break
            seconds = float(asked) if re.fullmatch(r"\d{1,4}(\.\d+)?", asked) else 0
            self._wait(min(max(wait, seconds), _LONGEST_WAIT))
        # Outside the handler: the SDK's error holds the request and the API's own text.
        raise ApiFailure(failure)

    def _settle(self, number: int, message: Message) -> Usage:
        """Raises before settling when the cost is not known, so the reservation stays."""
        # The SDK hands on whatever came with a status of 200.
        if not isinstance(message, Message):
            raise PaidRunError("what came back is not an answer of the API")
        if message.model != self.model:
            raise PaidRunError(f"asked for {self.model}, and another model answered")
        try:
            usage = Usage(
                input_tokens=message.usage.input_tokens,
                output_tokens=message.usage.output_tokens,
                cache_read_input_tokens=message.usage.cache_read_input_tokens or 0,
                cache_creation_input_tokens=message.usage.cache_creation_input_tokens or 0,
            )
        except (AttributeError, ValueError):
            raise PaidRunError("the answer has no token counts, so its cost is not known") from None
        self._spending.settle(number, cost_usd(self.model, usage))
        return usage


def _refused(status: int) -> bool:
    """Whether the API turned the request down, which it does not bill. After a timeout or a
    failure half way, nobody knows."""
    return status == 529 or (400 <= status < 500 and status not in (408, 499))


def _worth_retrying(error: anthropic.APIStatusError) -> bool:
    if error.response.headers.get("x-should-retry") == "false":
        return False
    return error.status_code in (408, 409, 429) or error.status_code >= 500


def _described(error: Exception) -> str:
    status = getattr(error, "status_code", None)
    request_id = getattr(error, "request_id", None) or ""
    parts = [type(error).__name__, str(status or "")]
    if re.fullmatch(r"req_\w{1,64}", request_id):
        parts.append(request_id)
    return " ".join(part for part in parts if part)


def _check_countable(tools: list[dict[str, Any]], messages: list[dict[str, Any]]) -> None:
    """Refuses what could cost more than the reservation, which counts bytes as tokens."""
    for tool in tools:
        if tool.get("type", "custom") != "custom":
            raise PaidRunError("a server tool costs more than its tokens; use tools of our own")
        _check_no_marker(tool)
    for message in messages:
        _check_blocks(message["content"])


def _check_blocks(content: str | list[dict[str, Any]]) -> None:
    if isinstance(content, str):
        return
    for block in content:
        if block["type"] not in _COUNTED_BLOCKS:
            raise PaidRunError(f"cannot tell the most a block of type {block['type']} could cost")
        _check_no_marker(block)
        if block["type"] == "tool_result":
            _check_blocks(block.get("content", ""))


def _check_no_marker(part: dict[str, Any]) -> None:
    if "cache_control" in part:
        raise PaidRunError("the client sets the cache markers; one that lasts 1 hour costs more")
