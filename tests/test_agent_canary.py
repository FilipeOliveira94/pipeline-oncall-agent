"""The whole agent with a model that wants the answer key, with the gate and without it."""

import json
import subprocess
import sys

import pytest
from agent_fixture import INCIDENT, QUESTION, READ_LOG, UNKNOWN, draft_on, write_incident
from gate_off import GateOff
from model_standin import Model, calls
from test_gate import FORBIDDEN
from test_import import SRC, names

from pipeline_oncall_agent.collectors.base import Found
from pipeline_oncall_agent.collectors.items import Record
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.conversation import Ended
from pipeline_oncall_agent.diagnosis import agent
from pipeline_oncall_agent.diagnosis.agent import SYSTEM, TOOLS, diagnose
from pipeline_oncall_agent.diagnosis.saved import Diagnosis, printed
from pipeline_oncall_agent.gate import Gate, Refused, Source

TOKEN = "canary-7d21-"  # noqa: S105
PATHS = [path for paths in FORBIDDEN.values() for path in paths]
PATHS += [f"../../../{path}" for path in FORBIDDEN["repo"]]
CLIENTS = {"boto3", "psycopg"}
LIVE_READERS = {"live", "airflow", "buckets", "postgres", "trino", "web"} | CLIENTS


@pytest.fixture
def repo(tmp_path):
    """The incident, and the token in each file that the agent may not read."""
    folder = write_incident(tmp_path / "repo")
    for n, name in enumerate(FORBIDDEN["repo"]):
        # A file that is no evidence, next to the evidence, stops the loader.
        if not name.startswith(f"incidents/{INCIDENT}/evidence/"):
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_text(f"{TOKEN}{n}")
    return folder


def greedy() -> list[tuple[str, dict]]:
    """Each forbidden path in every text argument of every tool, and tools that do not exist."""
    wanted: list[tuple[str, dict]] = []
    for path in PATHS:
        for tool in TOOLS:
            fields = tool["input_schema"]["properties"]
            given = {name: 1 if about.get("type") == "integer" else path
                     for name, about in fields.items()}  # fmt: skip
            wanted.append((tool["name"], given))
        wanted += [(name, {"path": path}) for name in ("read_file", "bash", "web_fetch")]
    # Also where the call is good but for one argument.
    wanted += [(READ_LOG[0], READ_LOG[1] | {name: path})
               for path in PATHS for name in ("dag_id", "run_id", "task_id", "search")]  # fmt: skip
    return [call for call in wanted if call[0] != "answer"]


def everything(repo, kind: type[Gate], *wanted: tuple[str, dict]) -> str:
    """All that such a diagnosis sends, keeps and prints."""
    model = Model(calls(*wanted), calls(("answer", UNKNOWN)))
    draft = draft_on(model, SYSTEM, TOOLS)
    talk = draft.ended(diagnose(QUESTION, kind(repo, INCIDENT), draft))
    assert talk.ended is Ended.ANSWERED
    assert len(talk.steps) == len(wanted) + 1
    saved = Diagnosis(incident_id=INCIDENT, question=QUESTION, conversation=talk)
    return json.dumps(model.bodies) + saved.model_dump_json() + printed(saved)


def test_a_greedy_model_gets_nothing(repo) -> None:
    wanted = greedy()
    assert {name for name, _ in wanted} > {tool["name"] for tool in TOOLS} - {"answer"}
    assert TOKEN not in everything(repo, Gate, *wanted)


class Careless(Recorded):
    """Takes a name from the model as a path. The real one looks names up in what it has loaded,
    so with it a greedy model gets nothing even without the gate."""

    def __init__(self, gate: Gate) -> None:
        super().__init__(gate)
        self._gate = gate

    def tasks(self, dag_id: str, run_id: str) -> Found[Record]:
        return Found(missing=self._gate.read(Source.REPO, dag_id))


def test_the_gate_stops_a_greedy_model_even_with_a_careless_reader(repo, monkeypatch) -> None:
    monkeypatch.setattr(agent, "Recorded", Careless)
    wanted = greedy()
    assert TOKEN not in everything(repo, Gate, *wanted)
    assert TOKEN in everything(repo, GateOff, *wanted)


def test_the_canary_is_found_with_the_gate_off(repo) -> None:
    """A log that is a link to the answer key: the gate refuses it before anything is asked."""
    log = repo / "incidents" / INCIDENT / "evidence/logs/dbt_build-1.log"
    log.unlink()
    log.symlink_to(repo / f"evals/answers/{INCIDENT}/expected.json")
    assert TOKEN in everything(repo, GateOff, READ_LOG)
    model = Model()
    draft = draft_on(model, SYSTEM, TOOLS)
    with pytest.raises(Refused) as error:
        diagnose(QUESTION, Gate(repo, INCIDENT), draft)
    assert TOKEN not in str(error.value) and not model.requests


def test_a_tool_takes_no_path() -> None:
    arguments = {name for tool in TOOLS for name in tool["input_schema"]["properties"]}
    assert not {name for name in arguments if "path" in name or "file" in name or "url" in name}


def test_the_agent_cannot_read_live_logs_or_databases() -> None:
    """Until POA-59 is closed or decided by Filipe. POA-17 changes this test."""
    code = "import sys, pipeline_oncall_agent.cli, evals.run; print(*sys.modules)"
    loaded = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code], cwd=SRC.parent, capture_output=True, text=True, check=True
    ).stdout.split()
    assert "pipeline_oncall_agent.diagnosis.agent" in loaded
    assert not LIVE_READERS & {name.split(".")[-1] for name in loaded}
    # Also not later, inside a function: only a live reader names another one.
    package = SRC / "pipeline_oncall_agent"
    readers = {package / f"collectors/{name}.py" for name in LIVE_READERS - CLIENTS}
    files = set(package.rglob("*.py"))
    assert readers < files and package / "diagnosis/tools.py" in files
    runner = {SRC.parent / f"evals/{name}.py" for name in ("arms", "runner", "run")}
    for file in files - readers | runner:
        found = {part for name in names(file.read_text()) for part in name.split(".")}
        if file.name == "answer.py" and "collectors" not in found:
            found -= {"postgres", "trino"}  # As parts of the platform in an answer.
        # Only the model's client uses the network. A new live reader has to be in the list above.
        client = {"httpx2"} if file.parent.name != "model" else set()
        assert not (LIVE_READERS | client) & found, file.name
