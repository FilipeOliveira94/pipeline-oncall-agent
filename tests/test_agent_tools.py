"""The evidence tools: what the API is told about them, and what a call gives."""

import datetime as dt
import json
from pathlib import Path

import pytest
from agent_fixture import READ_LOG, RUN, write_incident

from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.diagnosis.agent import TOOLS
from pipeline_oncall_agent.diagnosis.tools import EVIDENCE_TOOLS, Toolbox
from pipeline_oncall_agent.gate import Gate

FIXTURES = Path(__file__).parent / "fixtures"
# "Unsupported features" of the API's schema rules, read on 2026-12-27. Each is a 400. The two
# lengths are taken and not enforced, so they would only promise something.
REFUSED = {"oneOf", "not", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"}
REFUSED |= {"multipleOf", "maxItems", "uniqueItems", "nullable", "example"}
REFUSED |= {"minLength", "maxLength"}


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


# One good call for each tool, and an id that it has to show.
GOOD = {
    "list_runs": ({"dag_id": None, "state": "failed"}, "airflow_runs:2"),
    "run_states": ({"dag_id": "transform_lakehouse", "run_id": RUN}, "airflow_tasks:3"),
    "read_task_log": (READ_LOG[1], "logs/dbt_build-1:4"),
    "step_runs": ({"run_id": RUN, "status": "failed"}, "step_runs:3"),
    "dataset_runs": (
        {"run_id": RUN, "layer": "silver", "status": "ran", "dataset": "patrols"},
        "dataset_runs:1",
    ),
    "missing_dates": ({"source_id": "bioguardia_ops"}, "extract_coverage:1"),
    "stream_landing": ({"dataset": "readings", "before": None}, "telemetry_landing:1"),
    "stream_offsets": (
        {"dataset": "readings", "before": "2026-12-20T07:00:00+00:00"},
        "telemetry_offsets:1",
    ),
    "lineage": (
        {
            "table": "bioguardia_operations.mart_bioguardia_patrol_coverage",
            "direction": "downstream",
        },
        "manifest_nodes:3",
    ),
    "run_lineage": ({"dag_id": "transform_lakehouse", "run_id": RUN}, "lineage:1"),
    "finding_counts": ({"table": "bioguardia_ops.patrol_track_points"}, "finding_counts:1"),
}


@pytest.mark.parametrize(
    ("name", "changed"),
    [
        ("step_runs", {"run_id": "other"}),
        ("step_runs", {"status": "skipped"}),
        ("dataset_runs", {"run_id": "other"}),
        ("dataset_runs", {"layer": "gold"}),
        ("dataset_runs", {"status": "failed"}),
        ("dataset_runs", {"dataset": "other"}),
        ("missing_dates", {"source_id": "other"}),
        ("stream_landing", {"dataset": "other"}),
        ("stream_landing", {"before": "2026-12-20T05:00:00Z"}),
        ("stream_offsets", {"dataset": "other"}),
        ("stream_offsets", {"before": "2026-12-20T06:05:00Z"}),
        ("lineage", {"table": "silver.other"}),
        ("run_lineage", {"dag_id": "other"}),
        ("run_lineage", {"run_id": "other"}),
        ("finding_counts", {"table": "silver.other"}),
    ],
)
def test_each_filter_reaches_the_evidence(toolbox, name, changed) -> None:
    text, failed = toolbox.run(name, GOOD[name][0] | changed)
    assert not failed
    assert json.loads(text)["records"] == [] and json.loads(text)["missing"]


def test_a_long_stream_says_that_rows_are_left_out(tmp_path) -> None:
    """Gaps are only looked for in the rows shown, so the model has to know that there are more."""
    file = write_incident(tmp_path) / "incidents/INC-0001/evidence/telemetry_landing.jsonl"
    row = json.loads(file.read_text())
    start = dt.datetime(2026, 12, 10, tzinfo=dt.UTC)
    hours = [(start + dt.timedelta(hours=n)).isoformat() for n in range(60) if n != 2]
    file.write_text("".join(json.dumps(row | {"hour_start": hour}) + "\n" for hour in hours))
    toolbox = Toolbox(Collectors(Recorded(Gate(tmp_path, "INC-0001"))))
    whole = {"dataset": "readings", "before": None}
    text, _ = toolbox.run("stream_landing", whole)
    shown = json.loads(text)
    assert "9 of 59 records are not shown" in shown["left_out"]
    assert not [r for r in shown["records"][1:] if r["missing_after"]]
    older = shown["records"][-1]["hour_start"]
    text, _ = toolbox.run("stream_landing", whole | {"before": older})
    assert [r["missing_after"]["windows"] for r in json.loads(text)["records"] if r["missing_after"]
            ] == [1]  # fmt: skip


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
    given = {"service": "telemetry-bronze", "started_at": start["started_at"], "search": ""}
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
        ("read_service_log", {"service": "x", "started_at": "now", "search": ""}, "started_at: "),
        ("stream_landing", {"dataset": None, "before": "2026-12-20T05:00:00"}, "before: "),
        ("lineage", {"table": "a b", "direction": "upstream"}, "table: "),
        ("lineage", {"table": "raw/a/../b", "direction": "upstream"}, "table: "),
        ("lineage", {"table": "a.b", "direction": "exploded"}, "direction: "),
        ("list_runs", "exploded", "list_runs: "),
        ("rm", {}, "there is no such tool"),
    ],
)
def test_a_bad_call_says_what_is_wrong_without_the_value(toolbox, name, given, said) -> None:
    text, failed = toolbox.run(name, given)
    assert failed
    assert said in text
    assert "exploded" not in text and "a b" not in text
