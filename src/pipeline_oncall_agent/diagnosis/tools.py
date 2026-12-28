"""The tools that read evidence: what the model may ask for, and how it gets the answer.

A tool takes names and times, never a path, an address or a query, and every read goes through
the gate. A result is JSON, so text of a log cannot look like anything but a value.
"""

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Annotated, Any

from pydantic import AwareDatetime, Field

from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.collectors.items import LogResult, Record, Result
from pipeline_oncall_agent.evidence import Count, RunState, ServiceSource, TaskSource
from pipeline_oncall_agent.gate import Refused
from pipeline_oncall_agent.schema import FormatError, Name, Strict, Text, parse

# Anything else that goes wrong in a tool: its text could quote a login or a row value.
FAILED = "this tool failed, and its error is not shown"

Search = Annotated[
    Text | None,
    Field(description="Also show the lines with this text. Plain text, not a pattern."),
]


class ListRuns(Strict):
    dag_id: Annotated[Name | None, Field(description="Null for the runs of every DAG.")]
    state: RunState | None


class RunStates(Strict):
    dag_id: Name
    run_id: Name


class ReadTaskLog(Strict):
    dag_id: Name
    run_id: Name
    task_id: Name
    try_number: Count
    search: Search


class ServiceLogs(Strict):
    service: Name


class ReadServiceLog(Strict):
    service: Name
    started_at: Annotated[AwareDatetime, Field(description="As `service_logs` gives it.")]
    search: Search


@dataclass(frozen=True, slots=True)
class Tool:
    description: str
    arguments: type[Strict]
    ask: Callable[[Collectors, Any], Result | LogResult]


_LOG = (
    "The parts of a log that matter: its failure lines taken apart, the first error with the lines "
    "around it, the end, and the lines with `search`."
)
EVIDENCE_TOOLS: Mapping[str, Tool] = {
    "list_runs": Tool(
        "The Airflow runs, newest first: DAG, run id, state and times.",
        ListRuns,
        lambda collectors, a: collectors.list_runs(a.dag_id, a.state),
    ),
    "run_states": Tool(
        "Each attempt of each task of one Airflow run: its state, its times, and whether it has a "
        "log.",
        RunStates,
        lambda collectors, a: collectors.run_states(a.dag_id, a.run_id),
    ),
    "read_task_log": Tool(
        f"{_LOG} For one attempt of a task.",
        ReadTaskLog,
        lambda collectors, a: collectors.read_log(
            TaskSource(kind="task", **a.model_dump(exclude={"search"})), a.search
        ),
    ),
    "service_logs": Tool(
        "The starts of a service of the platform that have a log, newest first.",
        ServiceLogs,
        lambda collectors, a: collectors.service_logs(a.service),
    ),
    "read_service_log": Tool(
        f"{_LOG} For one start of a service.",
        ReadServiceLog,
        lambda collectors, a: collectors.read_log(
            ServiceSource(kind="service", service=a.service, started_at=a.started_at), a.search
        ),
    ),
}


def definition(name: str, description: str, arguments: type[Strict]) -> dict[str, Any]:
    """The tool as the API takes it. `strict`: its arguments always follow the schema."""
    schema = _lean(arguments.model_json_schema())
    return {"name": name, "description": description, "strict": True, "input_schema": schema}


def _lean(schema: Any) -> Any:
    """Without `minimum`, which a strict schema may not have, and without the titles that repeat
    each name. The arguments are checked against the whole model anyway."""
    if isinstance(schema, list):
        return [_lean(part) for part in schema]
    if not isinstance(schema, dict):
        return schema
    return {
        name: {field: _lean(part) for field, part in value.items()}
        if name in ("properties", "$defs")
        else _lean(value)
        for name, value in schema.items()
        if name not in ("title", "minimum")
    }


class Toolbox:
    """Runs the calls of one conversation, and knows which evidence it has shown."""

    def __init__(self, collectors: Collectors) -> None:
        self._collectors = collectors
        self.links: dict[str, str] = {}

    def run(self, name: str, arguments: object) -> tuple[str, bool]:
        """What the model gets, and whether it is an error."""
        tool = EVIDENCE_TOOLS.get(name)
        if tool is None:
            return "there is no such tool", True
        try:
            asked = parse(tool.arguments, json.dumps(arguments), name)
            result = tool.ask(self._collectors, asked)
            shown, text = _shown(result)
        except (FormatError, Refused, SourceError) as error:
            # Our own: they say what is wrong and quote nothing.
            return str(error), True
        except Exception:
            return FAILED, True
        self.links |= {item.id: item.link for item in shown}
        return text, False


def _shown(result: Result | LogResult) -> tuple[Iterable[Any], str]:
    if isinstance(result, Result):
        shown: Iterable[Any] = result.items
        body: dict[str, object] = {"records": [_fields(record) for record in result.items]}
    else:
        shown = (*result.lines, *result.failures)
        body = {
            "lines": [
                {"id": line.id, "time": line.time, "text": line.text}
                | ({"cut": True} if line.cut else {})
                for line in result.lines
            ],
            "failures": [_fields(record) for record in result.failures],
            "first_error": result.first_error,
            "matches": result.matches,
        }
    body |= {"left_out": result.left_out}
    if result.missing:
        body["missing"] = result.missing
    return shown, json.dumps(body, ensure_ascii=False)


def _fields(record: Record) -> dict[str, object]:
    return {"id": record.id} | {k: v for k, v in record.fields.items() if k != "id"}
