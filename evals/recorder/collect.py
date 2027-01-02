"""Writes what the collectors see into the files of a recording.

Everything comes through ``Collectors``, so it is clean before it touches the disk, and the
recording holds what the agent would have seen live. Whatever is left out stops the recording:
a file that looks whole and is not would make a wrong benchmark.
"""

import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path

from evals.recorder.outcome import NotRecorded
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.items import Limits, LogLine, Record, Result
from pipeline_oncall_agent.collectors.logs import read_line
from pipeline_oncall_agent.collectors.tables import TABLES
from pipeline_oncall_agent.evidence import (
    NOT_A_CODE,
    NOT_A_NAME,
    RECORDS,
    IncidentInfo,
    LogFile,
    ServiceSource,
    TaskSource,
)
from pipeline_oncall_agent.gate import FINDING_TABLES

# For the collectors: whole records. They still replace a text that is too long to clean.
WHOLE = Limits(records=10**9, characters=10**12, text=10**9)
# The services that write a log to the platform's bucket (ODP-220).
SERVICES = ("telemetry-bronze",)


def write_evidence(
    collectors: Collectors, folder: Path, incident_id: str, platform_version: str
) -> None:
    """Fill ``folder``, which is ``…/incidents/<id>/evidence``. It may not be there yet."""
    (folder / "logs").mkdir(parents=True)
    info = IncidentInfo(
        format_version=1,
        incident_id=incident_id,
        recorded_at=collectors.now(),
        platform_version=platform_version,
        tables_absent=collectors.absent_tables(),
    )
    (folder / "incident.json").write_text(info.model_dump_json(indent=1) + "\n", encoding="utf-8")

    records: dict[str, list[Mapping[str, object]]] = {name: [] for name in RECORDS}
    records["airflow_runs"] = [run.fields for run in _whole(collectors.list_runs())]
    sources: list[TaskSource | ServiceSource] = []
    for run in records["airflow_runs"]:
        for task in _whole(collectors.run_states(str(run["dag_id"]), str(run["run_id"]))):
            fields = dict(task.fields)
            has_log = fields.pop("has_log")
            records["airflow_tasks"].append(fields)
            if has_log:
                names = set(TaskSource.model_fields) - {"kind"}
                sources.append(_source(TaskSource, {name: fields[name] for name in names}))
    for service in SERVICES:
        starts = _whole(collectors.service_logs(service))
        sources += [_source(ServiceSource, start.fields) for start in starts]
    records["logs"] = list(_write_logs(collectors, folder / "logs", sources))
    for kind, table in TABLES.items():
        # It is in `tables_absent`, so its empty file is not taken for a table with no row.
        if table.name not in info.tables_absent:
            records[kind] = [row.fields for row in collectors.records(kind)]
    records["manifest_nodes"] = [row.fields for row in collectors.records("manifest_nodes")]
    if not set(FINDING_TABLES) <= set(info.tables_absent):
        records["finding_counts"] = [row.fields for row in collectors.records("finding_counts")]
    if any(NOT_A_CODE in row.values() for row in records["finding_counts"]):
        raise NotRecorded("evidence not read", "a finding has a text that is not a plain code")
    records["lineage"] = [row.fields for row in collectors.records("lineage")]
    if any(NOT_A_NAME in (*row["inputs"], *row["outputs"]) for row in records["lineage"]):
        raise NotRecorded("evidence not read", "a lineage event has a name of an unknown form")
    for name, rows in records.items():
        text = "".join(f"{json.dumps(row, ensure_ascii=False)}\n" for row in rows)
        (folder / f"{name}.jsonl").write_text(text, encoding="utf-8")


def _whole(result: Result) -> tuple[Record, ...]:
    """Nothing there is an answer too: a run that waits has no task yet."""
    if result.left_out:
        raise NotRecorded("evidence not read", f"left out: {'; '.join(result.left_out)}")
    return result.items


def _source[S: (TaskSource, ServiceSource)](model: type[S], fields: Mapping[str, object]) -> S:
    kind = {TaskSource: "task", ServiceSource: "service"}[model]
    return model.model_validate_json(json.dumps({**fields, "kind": kind}))


def _write_logs(
    collectors: Collectors, folder: Path, sources: Iterable[TaskSource | ServiceSource]
) -> Iterator[Mapping[str, object]]:
    """A file has the name of its task or service and a number, never anything from the data."""
    numbers: Counter[str] = Counter()
    for source in sources:
        name = source.task_id if isinstance(source, TaskSource) else source.service
        name = re.sub(r"[^A-Za-z0-9._-]", "_", name)
        numbers[name] += 1
        name = f"{name}-{numbers[name]}"
        total = 0
        with (folder / f"{name}.log").open("w", encoding="utf-8", newline="\n") as file:
            for line in collectors.log_lines(source):
                file.write(f"{as_written(line)}\n")
                total += 1
        yield LogFile(name=name, source=source, total_lines=total).model_dump(mode="json")


def as_written(line: LogLine) -> str:
    """Plain when that reads back the same, or else a record as Airflow writes it, which keeps
    the time and a text that looks like a record itself."""
    if read_line(line.text) == (line.time, line.text):
        return line.text
    stamp = {} if line.time is None else {"timestamp": line.time}
    return json.dumps({**stamp, "event": line.text}, ensure_ascii=False)
