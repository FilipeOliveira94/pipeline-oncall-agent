"""The agent: asks the model, runs the tools it calls, and checks the form it answers with.

The conversation only grows. Current models refuse one whose earlier part has changed.
"""

import datetime as dt
import json
from typing import Any

from anthropic.types import Message, ToolUseBlock
from pydantic import JsonValue

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.conversation import (
    MOST_INVENTED_RETURNS,
    Call,
    Draft,
    Ended,
    Form,
    Remark,
)
from pipeline_oncall_agent.diagnosis.instructions import ANSWER_INSTRUCTIONS
from pipeline_oncall_agent.diagnosis.tools import EVIDENCE_TOOLS, Toolbox, definition
from pipeline_oncall_agent.gate import Gate
from pipeline_oncall_agent.schema import FormatError, parse

# Filipe, 2026-12-27. POA-21 may change it with measurements.
MAX_REQUESTS = 15
ANSWER = "answer"

SYSTEM = "\n\n".join(
    (
        ANSWER_INSTRUCTIONS,
        "**How to work**: Read the evidence with the tools. They only read. Start with what the "
        "question names and follow the failure back to where it began. Then look for what "
        f"speaks against your cause. You have {MAX_REQUESTS} requests, so call several tools at "
        "once when one does not need the result of the other.",
        "A result is JSON. `id` is the evidence id of a record or a line. Only an id that a tool "
        "has shown you in this conversation counts, so do not work one out. `left_out` says what "
        "is not shown, and `missing` why there is nothing: nothing found is not the same as "
        "nothing wrong. A tool that fails says nothing about the pipeline. `[removed:…]` stands "
        "for a value that was taken out on purpose.",
        f"When you know enough, call `{ANSWER}` alone. It is the form.",
    )
)
_LAST_REQUEST = f"This is your last request. Call `{ANSWER}` now with what you know."
_ONLY_THE_FORM = f"Only the form is read. Go on with the tools, or call `{ANSWER}`."


def _tools() -> tuple[dict[str, Any], ...]:
    form = definition(ANSWER, "The answer form. It ends the diagnosis.", Answer)
    # Until a tool reads runbooks (POA-16).
    form["input_schema"]["properties"]["runbook_section"] = {"type": "null"}
    evidence = [definition(n, t.description, t.arguments) for n, t in EVIDENCE_TOOLS.items()]
    return (*evidence, form)


TOOLS = _tools()


def diagnose(question: str, gate: Gate, draft: Draft) -> Ended:
    """On a recorded incident, which is loaded whole before the first request."""
    return investigate(question, Collectors(Recorded(gate)), draft)


def investigate(question: str, collectors: Collectors, draft: Draft) -> Ended:
    """Errors of the model client go through: the caller has the draft and records them."""
    toolbox = Toolbox(collectors)
    # Not in the prompt, which is the same for every incident. "Is it late?" depends on it.
    now = f"{collectors.now().astimezone(dt.UTC):%Y-%m-%dT%H:%M:%SZ}"
    asked = f"{clean(question)}\n\nThe evidence is from {now}. Take that as now."
    messages: list[dict[str, Any]] = [{"role": "user", "content": asked}]
    reminded = unmatched = False
    while len(draft.requests) < MAX_REQUESTS:
        message = draft.ask(messages)
        if message.stop_reason == "schema_enforcement_failed":
            # Nothing in it can be used. The same request can succeed.
            if unmatched:
                return Ended.NO_ANSWER
            unmatched = True
            continue
        unmatched = False
        for block in message.content:
            if block.type == "text" and block.text.strip():
                draft.steps.append(Remark(kind="text", text=clean(block.text)))
        if message.stop_reason == "refusal":
            return Ended.SAFETY
        if message.stop_reason in ("max_tokens", "model_context_window_exceeded"):
            return Ended.LIMIT

        if message.content:
            turn = [block.to_dict(mode="json") for block in message.content]
            messages.append({"role": "assistant", "content": turn})
        if calls := _calls(message):
            ended, reply = _answer_calls(calls, toolbox, draft)
            if ended:
                return ended
        elif reminded:
            return Ended.NO_ANSWER
        else:
            reminded, reply = True, [{"type": "text", "text": _ONLY_THE_FORM}]
        if len(draft.requests) == MAX_REQUESTS - 1:
            reply.append({"type": "text", "text": _LAST_REQUEST})
        messages.append({"role": "user", "content": reply})
    return Ended.LIMIT


def _calls(message: Message) -> list[ToolUseBlock]:
    """The form first: it can only rest on what the model had seen when it wrote it."""
    if message.stop_reason != "tool_use":
        return []
    calls = [block for block in message.content if block.type == "tool_use"]
    return sorted(calls, key=lambda call: call.name != ANSWER)


def _answer_calls(
    calls: list[ToolUseBlock], toolbox: Toolbox, draft: Draft
) -> tuple[Ended | None, list[dict[str, Any]]]:
    results = []
    for call in calls:
        given = clean(call.input)
        if call.name == ANSWER:
            form = _check(given, toolbox.links)
            if form.problem is None:
                cited = [i for claim in given["claims"] for i in claim["evidence_ids"]]
                draft.links = {id_: toolbox.links[id_] for id_ in cited}
            draft.steps.append(form)
            if form.problem is None:
                return Ended.ANSWERED, []
            forms = [step for step in draft.steps if isinstance(step, Form)]
            if sum(f.refused == "invented_id" for f in forms) > MOST_INVENTED_RETURNS:
                return Ended.INVENTED, []
            text, failed = form.problem, True
        else:
            # Only what is recorded is asked for, so a value that was taken out is not searched.
            text, failed = toolbox.run(call.name, given)
            tool = call.name if call.name in EVIDENCE_TOOLS else "unknown"
            draft.steps.append(
                Call(kind="call", tool=tool, input=given, result=text, is_error=failed)
            )
        results.append(
            {"type": "tool_result", "tool_use_id": call.id, "content": text, "is_error": failed}
        )
    return None, results


def _check(given: JsonValue, shown: dict[str, str]) -> Form:
    refused = problem = None
    try:
        answer = parse(Answer, json.dumps(given), ANSWER)
    except FormatError as error:
        return Form(kind="form", input=given, refused="form", problem=str(error))
    if answer.runbook_section is not None:
        refused, problem = "form", "runbook_section: must be null, because no runbook was read"
    elif unknown := [
        f"claims.{n}.evidence_ids.{m}"
        for n, claim in enumerate(answer.claims)
        for m, id_ in enumerate(claim.evidence_ids)
        if id_ not in shown
    ]:
        refused = "invented_id"
        problem = f"{', '.join(unknown)}: no tool has shown you this id"
    return Form(kind="form", input=given, refused=refused, problem=problem)


def clean(value: Any) -> Any:
    """What the model or a person wrote, as it is checked, used and recorded."""
    match value:
        case str():
            # Without half a letter, which JSON can hold and a file cannot.
            return redact(value.encode("utf-8", "replace").decode())
        case dict():
            return {clean(name): clean(inner) for name, inner in value.items()}
        case list():
            return [clean(inner) for inner in value]
    return value
