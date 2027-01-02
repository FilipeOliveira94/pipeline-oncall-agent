"""The tools that read evidence: what the model may ask for, and how it gets the answer.

A tool takes names and times, never a path, an address or a query, and every read goes through
the gate. A result is JSON, so text of a log cannot look like anything but a value.
"""

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from pydantic import AwareDatetime, Field, StringConstraints

from pipeline_oncall_agent.collectors.base import BadQuestion, Collectors
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.collectors.items import LogResult, Record, Result
from pipeline_oncall_agent.evidence import Count, Layer, RunState, ServiceSource, TaskSource
from pipeline_oncall_agent.gate import Refused
from pipeline_oncall_agent.schema import FormatError, Name, Strict, parse

# Anything else that goes wrong in a tool: its text could quote a login or a row value.
FAILED = "this tool failed, and its error is not shown"

# Null leaves a filter out. A request to Haiku 5.5 may have 16 parameters that can be null, so
# `search` is empty instead.
Search = Annotated[
    str,
    Field(description="Also show the lines with this text, which is no pattern. Empty for none."),
]
RunId = Annotated[Name | None, Field(description="The id of an Airflow run. Null for all runs.")]
Before = Annotated[
    AwareDatetime | None,
    Field(description="Only rows from before this time. Null for the newest."),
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


class StepRuns(Strict):
    run_id: RunId
    status: Literal["ran", "skipped", "failed"] | None


class DatasetRuns(Strict):
    run_id: RunId
    layer: Layer | None
    status: Literal["ran", "failed"] | None
    dataset: Name | None


class MissingDates(Strict):
    source_id: Name | None


class Stream(Strict):
    dataset: Name | None
    before: Before


class Lineage(Strict):
    table: Annotated[
        str,
        StringConstraints(
            pattern=r"^(?:[a-z0-9_]+\.[a-z0-9_]+|(?:raw|quarantine)/[a-z0-9_]+/[a-z0-9_]+)$"
        ),
        Field(description="<schema>.<table> as in Trino, or raw/<source>/<dataset>."),
    ]
    direction: Literal["upstream", "downstream"]


class RunLineage(Strict):
    dag_id: Name
    run_id: Name


class FindingCounts(Strict):
    table: Annotated[Name | None, Field(description="<source>.<dataset>. Null for all.")]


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
            TaskSource(kind="task", **a.model_dump(exclude={"search"})), a.search.strip() or None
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
            ServiceSource(kind="service", **a.model_dump(exclude={"search"})),
            a.search.strip() or None,
        ),
    ),
    "step_runs": Tool(
        "Each attempt of each step (Bronze, Silver, dbt build), newest first, with the error of a "
        "failed one.",
        StepRuns,
        lambda collectors, a: collectors.step_runs(a.run_id, a.status),
    ),
    "dataset_runs": Tool(
        "What each run did to each table, failed ones first: rows read and written, and the rows "
        "the table has. A null count is not known.",
        DatasetRuns,
        lambda collectors, a: collectors.dataset_runs(a.run_id, a.layer, a.status, a.dataset),
    ),
    "missing_dates": Tool(
        "The newest landing of each dataset from the sources, and each landing with a gap after "
        "it. `missing_after` is the gap: windows of time that ended and did not land. When a "
        "landing is due is not known, and a day that a manual run filled can still show as "
        "missing.",
        MissingDates,
        lambda collectors, a: collectors.missing_dates(a.source_id),
    ),
    "stream_landing": Tool(
        "What the telemetry stream wrote in each hour. `missing_after` is a gap: hours without a "
        "row. Gaps are looked for only between the rows of this result and up to its end, so when "
        "`left_out` names more rows, ask again with `before`.",
        Stream,
        lambda collectors, a: collectors.stream_landing(a.dataset, a.before),
    ),
    "stream_offsets": Tool(
        "How far the telemetry consumer was behind Kafka, by dataset and partition. A null lag "
        "was not measured.",
        Stream,
        lambda collectors, a: collectors.stream_offsets(a.dataset, a.before),
    ),
    "lineage": Tool(
        "What a table is made from (`upstream`, back to the delivered files) or what is made from "
        "it (`downstream`), at any distance. Each record is one table: `reads` is what it is made "
        "from, `distance` the number of steps. `from` says who knows: `event`, the newest run that "
        "wrote it or failed to, or `manifest`, what dbt declares.",
        Lineage,
        lambda collectors, a: collectors.lineage(a.table, a.direction),
    ),
    "run_lineage": Tool(
        "What each step of one Airflow run read and wrote, failures first. For a failed step, "
        "`outputs` is what it was to write. A dataset that failed has its own record.",
        RunLineage,
        lambda collectors, a: collectors.run_lineage(a.dag_id, a.run_id),
    ),
    "finding_counts": Tool(
        "How many findings of the data checks the last good Gold build had, by check, reason, "
        "table and date. Never which records.",
        FindingCounts,
        lambda collectors, a: collectors.finding_counts(a.table),
    ),
}


def definition(name: str, description: str, arguments: type[Strict]) -> dict[str, Any]:
    """The tool as the API takes it. `strict`: its arguments always follow the schema."""
    schema = _lean(arguments.model_json_schema())
    return {"name": name, "description": description, "strict": True, "input_schema": schema}


def _lean(schema: Any) -> Any:
    """Without `minimum`, which a strict schema may not have, the lengths, which the API does not
    enforce, and the titles, which repeat each name. The whole model is checked here anyway."""
    if isinstance(schema, list):
        return [_lean(part) for part in schema]
    if not isinstance(schema, dict):
        return schema
    return {
        name: {field: _lean(part) for field, part in value.items()}
        if name in ("properties", "$defs")
        else _lean(value)
        for name, value in schema.items()
        if name not in ("title", "minimum", "minLength", "maxLength")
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
        except (BadQuestion, FormatError, Refused, SourceError) as error:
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
