"""The evidence tools: what the API is told about them, and what a call gives."""

import json
from pathlib import Path

import pytest
from agent_fixture import READ_LOG, RUN

from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.diagnosis.agent import TOOLS
from pipeline_oncall_agent.diagnosis.tools import EVIDENCE_TOOLS, Toolbox
from pipeline_oncall_agent.gate import Gate

FIXTURES = Path(__file__).parent / "fixtures"
# "Unsupported features" of the API's schema rules, read on 2026-12-27. Each is a 400.
REFUSED = {"oneOf", "not", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"}
REFUSED |= {"multipleOf", "maxItems", "uniqueItems", "nullable", "example"}


@pytest.fixture
def toolbox() -> Toolbox:
    return Toolbox(Collectors(Recorded(Gate(FIXTURES, "INC-0001"))))


@pytest.fixture
def stream() -> Toolbox:
    return Toolbox(Collectors(Recorded(Gate(FIXTURES, "INC-0002"))))


def parts(schema: object) -> list[dict]:
    if isinstance(schema, dict):
        return [schema, *(part for value in schema.values() for part in parts(value))]
    return [part for item in schema for part in parts(item)] if isinstance(schema, list) else []


@pytest.mark.parametrize("tool", TOOLS, ids=lambda tool: tool["name"])
def test_the_api_takes_the_schema(tool) -> None:
    assert tool["strict"] is True
    assert tool["description"]
    for part in parts(tool["input_schema"]):
        assert not REFUSED & part.keys()
        assert part.get("minItems", 0) in (0, 1)
        assert not ("anyOf" in part and "type" in part)
        if part.get("type") == "object":
            assert part["additionalProperties"] is False
            assert sorted(part["required"]) == sorted(part["properties"])


def test_all_the_tools_together_fit_the_smallest_model() -> None:
    """Haiku 5.5 takes 20 strict tools and 16 parameters with more than one type in a request."""
    assert len(TOOLS) <= 20
    assert len([p for tool in TOOLS for p in parts(tool["input_schema"]) if "anyOf" in p]) <= 16


def test_no_runbook_section_can_be_named_yet() -> None:
    [form] = [tool for tool in TOOLS if tool["name"] == "answer"]
    assert form["input_schema"]["properties"]["runbook_section"]["type"] == "null"


# One good call for each tool, and an id that it has to show.
GOOD = {
    "list_runs": ({"dag_id": None, "state": "failed"}, "airflow_runs:2"),
    "run_states": ({"dag_id": "transform_lakehouse", "run_id": RUN}, "airflow_tasks:3"),
    "read_task_log": (READ_LOG[1], "logs/dbt_build-1:4"),
}


def test_each_tool_shows_its_evidence_with_an_id_and_keeps_the_link(toolbox, stream) -> None:
    for name, (given, id_) in GOOD.items():
        text, failed = toolbox.run(name, given)
        assert not failed, name
        assert id_ in text
        assert toolbox.links[id_].startswith("incidents/INC-0001/evidence/")
        # Links are for people, and cost tokens.
        assert "incidents/" not in text
    text, _ = stream.run("service_logs", {"service": "telemetry-bronze"})
    [start] = json.loads(text)["records"]
    given = {"service": "telemetry-bronze", "started_at": start["started_at"], "search": None}
    text, failed = stream.run("read_service_log", given)
    assert not failed
    assert json.loads(text)["lines"][0]["id"] in stream.links
    assert {*GOOD, "service_logs", "read_service_log"} == EVIDENCE_TOOLS.keys()


def test_nothing_found_is_said_and_is_no_error(toolbox) -> None:
    text, failed = toolbox.run("run_states", {"dag_id": "a", "run_id": "b"})
    assert (json.loads(text)["missing"], failed) == (
        "the recording has no task of such a run",
        False,
    )
    assert toolbox.links == {}


@pytest.mark.parametrize(
    ("name", "given", "said"),
    [
        ("list_runs", {"dag_id": None, "state": "exploded"}, "list_runs: state: "),
        ("list_runs", {}, "dag_id: "),
        ("run_states", {"dag_id": "a b", "run_id": "c"}, "dag_id: "),
        ("read_task_log", READ_LOG[1] | {"try_number": -1}, "try_number: "),
        ("read_service_log", {"service": "x", "started_at": "now", "search": None}, "started_at: "),
        ("list_runs", "exploded", "list_runs: "),
        ("rm", {}, "there is no such tool"),
    ],
)
def test_a_bad_call_says_what_is_wrong_without_the_value(toolbox, name, given, said) -> None:
    text, failed = toolbox.run(name, given)
    assert failed
    assert said in text
    assert "exploded" not in text and "a b" not in text
