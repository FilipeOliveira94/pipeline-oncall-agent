"""The record of one diagnosis: each request with its tokens, each step, and how it ended.

Adapted from `evals/harness/record.py` of governed-metrics-mcp at e1dbbde. Here and not in
`evals/`, because the command line shows a recorded diagnosis too.
"""

import json
import time
import traceback
from collections.abc import Callable, Sequence
from contextlib import suppress
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from anthropic.types import Message
from pydantic import Field, JsonValue, model_validator

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.gate import Refused
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.client import ModelClient
from pipeline_oncall_agent.model.errors import ApiFailure, PaidRunError
from pipeline_oncall_agent.model.prices import Usage
from pipeline_oncall_agent.schema import EvidenceId, FormatError, Name, Strict, Text, parse

# How often a form with an invented evidence id goes back. The next one ends the diagnosis.
MOST_INVENTED_RETURNS = 2


class Ended(StrEnum):
    ANSWERED = "answered"
    # The model stopped without a valid form.
    NO_ANSWER = "no answer"
    # An id was still invented after the last return.
    INVENTED = "invented evidence ids"
    # The limit of requests or of output tokens.
    LIMIT = "limit"
    # The model's own safety system stopped it.
    SAFETY = "safety"
    # The API, the spending limit or a person stopped it. Not a verdict on the model.
    ERROR = "error"


class Request(Strict):
    model: Name
    stop_reason: str | None
    usage: Usage


class Remark(Strict):
    kind: Literal["text"]
    text: str


class Call(Strict):
    """A tool call with its result."""

    kind: Literal["call"]
    tool: Name
    input: JsonValue
    result: str
    is_error: bool


class Form(Strict):
    """An answer form as the model sent it. `refused` says why it went back, and null is accepted.

    `form` is a mistake of shape, so it is never read as a wrong diagnosis.
    """

    kind: Literal["form"]
    input: JsonValue
    refused: Literal["form", "invented_id"] | None
    # What the model was told. Null when the form was accepted.
    problem: Text | None


class Conversation(Strict):
    ended: Ended
    # Why it ended as `error`. For the API its type, status and request id, never its text.
    error: Text | None
    seconds: Annotated[float, Field(ge=0)]
    requests: tuple[Request, ...]
    steps: tuple[Annotated[Remark | Call | Form, Field(discriminator="kind")], ...]
    # Where a person finds the evidence that the accepted answer cites. The model never gets them.
    links: dict[EvidenceId, str] = {}

    @property
    def forms(self) -> list[Form]:
        return [step for step in self.steps if isinstance(step, Form)]

    @property
    def answer(self) -> Answer | None:
        """The accepted answer. Whether its evidence ids exist is for the scorer to check."""
        if self.ended is not Ended.ANSWERED:
            return None
        return parse(Answer, json.dumps(self.forms[-1].input), "the accepted form")

    def refusals(self, reason: Literal["form", "invented_id"]) -> int:
        return sum(form.refused == reason for form in self.forms)

    @model_validator(mode="after")
    def _ending_fits(self) -> Self:
        if (self.ended is Ended.ERROR) != (self.error is not None):
            raise ValueError("error: is there when it ended as an error, and only then")
        if any((form.refused is None) != (form.problem is None) for form in self.forms):
            raise ValueError("steps: a form that went back has a problem, and no other has")
        last = self.steps[-1] if self.steps else None
        accepted = [form for form in self.forms if form.refused is None]
        if accepted != ([last] if self.ended is Ended.ANSWERED else []):
            raise ValueError("steps: only an answered one ends with an accepted form")
        too_many = self.refusals("invented_id") > MOST_INVENTED_RETURNS
        if too_many != (self.ended is Ended.INVENTED):
            raise ValueError("steps: the returns for invented ids do not fit how it ended")
        if self.refusals("invented_id") > MOST_INVENTED_RETURNS + 1:
            raise ValueError("steps: a form went back after the last return for invented ids")
        try:
            _ = self.answer
        except FormatError as error:
            raise ValueError(str(error)) from None
        return self


class Draft:
    """A conversation while it runs. Whoever starts it holds it, so a stop loses no request.

    It is the only way to the model, so every request has the prompt and tools it was made with.
    """

    def __init__(
        self,
        client: ModelClient | None = None,
        system: str = "",
        tools: Sequence[dict[str, Any]] = (),
    ) -> None:
        self._client, self._system, self._tools = client, system, list(tools)
        self._started = time.monotonic()
        self.requests: list[Request] = []
        self.steps: list[Remark | Call | Form] = []
        self.links: dict[str, str] = {}

    def ask(self, messages: list[dict[str, Any]]) -> Message:
        if self._client is None:
            raise PaidRunError("this one has no model to ask")
        message, usage = self._client.ask(self._system, self._tools, messages)
        self.requests.append(
            Request(model=message.model, stop_reason=message.stop_reason, usage=usage)
        )
        return message

    def ended(self, ended: Ended) -> Conversation:
        return self._as(ended, None, self.steps)

    def stopped(self, error: str) -> Conversation:
        """For a stop from outside. A stop that came just after the end changes nothing: with an
        accepted form as its last step, the conversation is answered."""
        for ended in (Ended.ANSWERED, Ended.INVENTED):
            with suppress(ValueError):
                return self._as(ended, None, self.steps)
        with suppress(ValueError):
            return self._as(Ended.ERROR, error, self.steps)
        # The steps contradict each other, which is a bug in the arm. The requests did cost money.
        return self._as(Ended.ERROR, error, [])

    def _as(
        self, ended: Ended, error: str | None, steps: Sequence[Remark | Call | Form]
    ) -> Conversation:
        if self._client and not self.requests and ended is not Ended.ERROR:
            raise ValueError("an arm with a model ended without asking it")
        return Conversation(
            ended=ended,
            error=error,
            seconds=round(time.monotonic() - self._started, 3),
            requests=tuple(self.requests),
            steps=tuple(steps),
            links=self.links if ended is Ended.ANSWERED else {},
        )


def converse(ask: Callable[[], Ended], draft: Draft) -> tuple[Conversation, str | None]:
    """The conversation that `ask` holds on this draft, and what stopped it from outside, if
    anything did."""
    try:
        return draft.ended(ask()), None
    # Ctrl+C too: what was asked so far has a cost.
    except BaseException as error:
        reason = _reason(error)
    return draft.stopped(reason), reason


def _reason(error: BaseException) -> str:
    """For the record, which is public. Only errors of our own are quoted: they name no value."""
    if isinstance(error, KeyboardInterrupt):
        return "stopped by hand"
    if isinstance(error, ApiFailure):
        return f"API: {error}"
    if isinstance(error, PaidRunError | FormatError | Refused):
        # The path of the spending record has the name of a home folder.
        return str(error).replace(f" {spending.record_path()}", "")
    last = traceback.extract_tb(error.__traceback__)[-1]
    return f"{type(error).__name__} at {Path(last.filename).name}:{last.lineno}"
