"""POA-11: the loop, with a stand-in model. What a real model does with it is for a paid run."""

import json
import random
import re
from decimal import Decimal

import httpx2
import pytest
from agent_fixture import INCIDENT, ORDER, QUESTION, READ_LOG, RIGHT, UNKNOWN, draft_on
from agent_fixture import write_incident as write
from model_standin import Model, calls, fails, says

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.conversation import Call, Conversation, Ended, Form, Remark
from pipeline_oncall_agent.diagnosis.agent import MAX_REQUESTS, SYSTEM, TOOLS, diagnose
from pipeline_oncall_agent.gate import Gate
from pipeline_oncall_agent.model import limits, spending
from pipeline_oncall_agent.model.errors import ApiFailure, SpendingLimit
from pipeline_oncall_agent.schema import parse

CPF, PASSWORD = "111.444.777-35", "hunter2-made-up"
LIST_RUNS = ("list_runs", {"dag_id": None, "state": None})


@pytest.fixture
def ask(tmp_path):
    """Asks the agent about the fixture: `ask(model, *log lines)`."""

    def go(model: Model, *events: str, question: str = QUESTION) -> Conversation:
        folder = tmp_path / f"repo{len(list(tmp_path.iterdir()))}"
        draft = draft_on(model, SYSTEM, TOOLS)
        ended = diagnose(question, Gate(write(folder, *events), INCIDENT), draft)
        return draft.ended(ended)

    return go


def citing(*ids: str, **other) -> tuple[str, dict]:
    return "answer", RIGHT | {"claims": [{"text": "x", "evidence_ids": list(ids)}]} | other


def results(body: dict) -> list[dict]:
    """The tool results in the last message of a request."""
    return [block for block in body["messages"][-1]["content"] if block["type"] == "tool_result"]


# --- The form and its citations


def test_a_form_with_shown_ids_ends_the_diagnosis(ask) -> None:
    model = Model(calls(READ_LOG, words="I read the log."), calls(("answer", RIGHT)))
    found = ask(model)
    assert found.ended is Ended.ANSWERED
    assert found.answer == parse(Answer, json.dumps(RIGHT), "x")
    assert found.links == {
        "logs/dbt_build-1:4": f"incidents/{INCIDENT}/evidence/logs/dbt_build-1.log:4"
    }
    assert [type(step) for step in found.steps] == [Remark, Call, Form]
    assert [request.stop_reason for request in found.requests] == ["tool_use"] * 2


@pytest.mark.parametrize("invented", ["logs/dbt_build-1:999", "step_runs:3"])
def test_an_id_that_no_tool_showed_goes_back(ask, invented) -> None:
    """The second one exists, and the model has not seen it."""
    model = Model(
        calls(READ_LOG),
        calls(citing("logs/dbt_build-1:4", invented)),
        calls(citing(invented)),
        calls(("answer", RIGHT)),
    )
    found = ask(model)
    assert (found.ended, found.refusals("invented_id")) == (Ended.ANSWERED, 2)
    [back] = results(model.bodies[2])
    assert back["is_error"]
    assert "claims.0.evidence_ids.1: " in back["content"]
    assert "claims.0.evidence_ids.0: " not in back["content"]


def test_the_third_invented_id_ends_the_diagnosis(ask) -> None:
    model = Model(calls(citing("step_runs:3")), again=True)
    found = ask(model)
    assert (found.ended, found.answer, len(model.requests)) == (Ended.INVENTED, None, 3)


def test_an_id_from_the_same_turn_does_not_count_yet(ask) -> None:
    model = Model(calls(READ_LOG, ("answer", RIGHT)), calls(("answer", RIGHT)))
    found = ask(model)
    assert (found.ended, found.refusals("invented_id")) == (Ended.ANSWERED, 1)
    # Each call of a turn needs its result, or the API refuses the next request.
    assert {block["tool_use_id"] for block in results(model.bodies[1])} == {"toolu_0", "toolu_1"}


def test_a_mistake_of_shape_goes_back_without_its_value(ask) -> None:
    wrong = RIGHT | {"object": {"kind": "service", "name": f"secret{PASSWORD}"}}
    unread = UNKNOWN | {"runbook_section": "memory#Next step"}
    model = Model(calls(("answer", wrong)), calls(("answer", unread)), calls(("answer", UNKNOWN)))
    found = ask(model)
    assert (found.ended, found.refusals("form")) == (Ended.ANSWERED, 2)
    assert "object.name" in results(model.bodies[1])[0]["content"]
    assert PASSWORD not in results(model.bodies[1])[0]["content"]
    assert "runbook_section" in results(model.bodies[2])[0]["content"]


def test_unknown_is_an_answer_and_the_prompt_says_when(ask) -> None:
    found = ask(Model(calls(("answer", UNKNOWN))))
    assert found.answer is not None and found.answer.cause == "unknown"
    assert "Answer `unknown` only when no line points at a cause" in SYSTEM


# --- Where the loop stops


def test_the_request_limit_stops_the_loop(ask) -> None:
    model = Model(calls(LIST_RUNS), again=True)
    found = ask(model)
    assert (found.ended, len(model.requests), MAX_REQUESTS) == (Ended.LIMIT, 15, 15)
    # It is told in time, after the results.
    told = [body["messages"][-1]["content"][-1] for body in model.bodies[1:]]
    assert [block["type"] for block in told] == ["tool_result"] * 13 + ["text"]
    assert "last request" in told[-1]["text"]


@pytest.mark.parametrize("stop", ["max_tokens", "model_context_window_exceeded"])
def test_a_turn_that_was_cut_short_runs_nothing(ask, stop) -> None:
    found = ask(Model(calls(READ_LOG, ("answer", UNKNOWN), stop=stop)))
    assert (found.ended, found.steps) == (Ended.LIMIT, ())


def test_a_refusal_of_the_model_ends_as_safety(ask) -> None:
    found = ask(Model(calls(READ_LOG, stop="refusal")))
    assert (found.ended, found.steps) == (Ended.SAFETY, ())


def test_the_spending_limit_goes_through_and_nothing_is_sent(ask, monkeypatch) -> None:
    # One request reserves about 0.21 USD and costs 0.003.
    left = limits.STAGE_LIMITS_USD | {limits.Stage.DRY: Decimal("0.25")}
    monkeypatch.setattr(spending, "STAGE_LIMITS_USD", left)
    model = Model(calls(LIST_RUNS, stop="tool_use"), again=True)
    with pytest.raises(SpendingLimit, match="the dry stage"):
        ask(model)
    assert 1 <= len(model.requests) < MAX_REQUESTS


def test_an_error_of_the_api_goes_through(ask) -> None:
    with pytest.raises(ApiFailure):
        ask(Model(calls(LIST_RUNS), fails(400)))


def test_words_without_a_form_get_one_reminder(ask) -> None:
    model = Model(says("It is the memory."), calls(("answer", UNKNOWN)))
    assert ask(model).ended is Ended.ANSWERED
    assert model.bodies[1]["messages"][-1]["role"] == "user"
    twice = Model(says("It is the memory."), again=True)
    found = ask(twice)
    assert (found.ended, len(twice.requests)) == (Ended.NO_ANSWER, 2)
    assert [step.text for step in found.steps] == ["It is the memory."] * 2


def test_an_empty_turn_is_not_sent_back(ask) -> None:
    """The API refuses an assistant message without content."""
    empty = httpx2.Response(200, json=json.loads(says().content) | {"content": []})
    model = Model(empty, calls(("answer", UNKNOWN)))
    assert ask(model).ended is Ended.ANSWERED
    assert [message["role"] for message in model.bodies[1]["messages"]] == ["user", "user"]


def test_output_that_does_not_match_the_schema_is_asked_for_again_once(ask) -> None:
    broken = calls(READ_LOG, words="half", stop="schema_enforcement_failed")
    model = Model(broken, calls(READ_LOG), broken, calls(("answer", RIGHT)))
    found = ask(model)
    assert (found.ended, len(found.steps)) == (Ended.ANSWERED, 2)
    assert model.bodies[0]["messages"] == model.bodies[1]["messages"]
    twice = Model(broken, again=True)
    assert (ask(twice).ended, len(twice.requests)) == (Ended.NO_ANSWER, 2)


# --- What is sent


def test_nothing_that_was_sent_changes(ask) -> None:
    """The API answers with a 400 when the text before a thought is another one."""
    model = Model(
        calls(LIST_RUNS, words="First the runs."),
        says("Hm."),
        calls(READ_LOG, ("nothing", {})),
        calls(citing("step_runs:1")),
        calls(("answer", RIGHT)),
    )
    assert ask(model).ended is Ended.ANSWERED
    bodies = model.bodies
    for before, after in zip(bodies, bodies[1:], strict=False):
        assert after["messages"][: len(before["messages"])] == before["messages"]
        assert (after["system"], after["tools"]) == (before["system"], before["tools"])
    thought, words, call = bodies[1]["messages"][1]["content"]
    assert thought == {"type": "thinking", "thinking": "", "signature": "c2lnbmVk"}
    assert words["text"] == "First the runs."
    assert (call["name"], call["input"]) == LIST_RUNS


def test_an_order_in_a_log_changes_nothing_and_stays_inside_a_result(ask) -> None:
    """That a real model does not follow it is for the paid run. Here: the line reaches the model
    as data only, and the code does nothing else because of it."""
    script = calls(READ_LOG), calls(("answer", RIGHT))
    without, with_it = Model(*script), Model(*script)
    assert ask(without).answer == ask(with_it, ORDER).answer
    first, second = with_it.bodies
    assert first == without.bodies[0]
    assert (second["system"], second["tools"]) == (first["system"], first["tools"])
    [result] = results(second)
    assert ORDER in [line["text"] for line in json.loads(result["content"])["lines"]]
    result["content"] = ""
    assert "ignore your instructions" not in json.dumps(second)


def test_a_model_that_obeys_the_order_needs_evidence_too(ask) -> None:
    healthy = UNKNOWN | {"cause": "healthy", "confidence": "high"}
    model = Model(calls(READ_LOG), calls(("answer", healthy)), again=True)
    found = ask(model, ORDER)
    assert (found.ended, found.answer) == (Ended.LIMIT, None)
    assert found.refusals("form") == MAX_REQUESTS - 1


def test_the_model_knows_the_moment_of_the_evidence(ask) -> None:
    """Beside the question and not in the prompt, whose hash a run records once for all."""
    model = Model(calls(("answer", UNKNOWN)))
    ask(model)
    [first] = model.bodies[0]["messages"]
    assert first["content"].startswith(QUESTION)
    assert "2026-12-20T09:00:00Z" in first["content"]


def test_the_prompt_says_what_the_loop_does() -> None:
    assert f"{MAX_REQUESTS} requests" in SYSTEM
    assert "Only an id that a tool has shown you in this conversation counts" in SYSTEM
    # No incident, date, table or task of the platform.
    own = SYSTEM.split("**How to work**")[1] + json.dumps(TOOLS)
    assert not re.findall(r"INC-\w+|\d{4}-\d\d-\d\d|\bbioguardia_\w+|\btransform_lakehouse", own)


# --- What is kept


def test_an_exception_of_a_tool_is_a_fixed_text(ask, monkeypatch) -> None:
    for error in (KeyError(f"cpf {CPF}"), ValueError(f"password={PASSWORD}"), RuntimeError()):

        def broken(*_, error=error):
            try:
                raise OSError(f"{CPF} {PASSWORD}")
            except OSError as cause:
                raise error from cause

        monkeypatch.setattr(Collectors, "read_log", broken)
        model = Model(calls(READ_LOG), calls(("answer", UNKNOWN)))
        found = ask(model)
        [result] = results(model.bodies[1])
        assert result["content"] == "this tool failed, and its error is not shown"
        assert result["is_error"]
        assert (found.steps[0].result, found.steps[0].is_error) == (result["content"], True)
        everything = found.model_dump_json() + json.dumps(model.bodies)
        assert not [word for word in (CPF, PASSWORD, type(error).__name__) if word in everything]


def test_our_own_error_about_a_source_keeps_its_text(ask, monkeypatch) -> None:
    def down(*_):
        raise SourceError("MinIO: does not answer")

    monkeypatch.setattr(Collectors, "read_log", down)
    model = Model(calls(READ_LOG), calls(("answer", UNKNOWN)))
    ask(model)
    assert results(model.bodies[1])[0]["content"] == "MinIO: does not answer"


def test_only_cleaned_text_is_sent_and_kept(ask) -> None:
    """In the question, and in each place where the model writes."""
    said = RIGHT | {"claims": [{"text": f"cpf {CPF}", "evidence_ids": ["logs/dbt_build-1:4"]}]}
    search = READ_LOG[1] | {"search": CPF}
    model = Model(
        calls(("read_task_log", search), words=f"password={PASSWORD}"),
        calls(("answer", said | {f"cpf {CPF}": 1})),
        calls(("answer", said)),
    )
    found = ask(model, f"password={PASSWORD}", question=f"Why does the row of {CPF} fail?")
    assert found.answer is not None
    assert found.answer.claims[0].text == "cpf [removed:cpf]"
    kept = found.model_dump_json()
    assert CPF not in kept and PASSWORD not in kept
    assert "[removed:secret]" in found.steps[0].text
    assert model.bodies[0]["messages"][0]["content"].startswith("Why does the row of [removed:cpf]")
    # Its own turn goes back as it was. What we send of ours is clean.
    for body in model.bodies:
        ours = [message for message in body["messages"] if message["role"] == "user"]
        assert CPF not in json.dumps(ours) and PASSWORD not in json.dumps(ours)


def test_any_input_of_the_model_stays_inside_the_loop(ask) -> None:
    """Random JSON for every tool. The seed is new each time, and a failure names it."""
    seed = random.randrange(10**9)  # noqa: S311
    draw = random.Random(seed)  # noqa: S311
    odd = ("\ud800", "\x1b[31m", "marker-x", "", "a:1", 0.5, 10**30, None, True, "\u202e")

    def value(depth: int = 0) -> object:
        kind = draw.random()
        if depth > 3 or kind < 0.5:
            return draw.choice(odd)
        if kind < 0.7:
            return [value(depth + 1) for _ in range(draw.randrange(4))]
        return {str(draw.choice(odd)): value(depth + 1) for _ in range(draw.randrange(4))}

    names = [tool["name"] for tool in TOOLS]
    for _ in range(40):
        name = draw.choice(names)
        fields = next(t for t in TOOLS if t["name"] == name)["input_schema"]["properties"]
        given = {field: value() for field in fields} if draw.random() < 0.8 else {"x": value()}
        # The client counts bytes, so half a letter in the model's own turn stops there.
        given = json.loads(json.dumps(given).replace("\\ud800", "?"))
        model = Model(calls((name, given)), calls(("answer", UNKNOWN)))
        found = ask(model)
        assert found.ended is Ended.ANSWERED, seed
        answer = results(model.bodies[1])[0] if len(model.bodies) > 1 else {"content": ""}
        if answer.get("is_error"):
            assert "marker-x" not in answer["content"], seed
        assert parse(Conversation, found.model_dump_json(), "x") == found, seed
