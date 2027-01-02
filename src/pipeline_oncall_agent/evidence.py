"""The recorded evidence of one incident: ``incidents/<id>/evidence/``.

Column names are the platform's own. ``docs/incident-format.md`` says which of
them are settled in Open Data Platform v0.5.0 and which may still change.
"""

import datetime as dt
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, StringConstraints

from pipeline_oncall_agent.schema import (
    FormatError,
    IncidentId,
    Name,
    Strict,
    TableName,
    Text,
    check_folder,
    check_incident_id,
    lines_of,
    parse,
    read_text,
    shown,
)

Count = Annotated[int, Field(ge=0)]
Seconds = Annotated[float, Field(ge=0)]
Layer = Literal["bronze", "silver", "gold"]
RunState = Literal["queued", "running", "success", "failed"]
# The shape, not the list: the platform still adds values.
ErrorType = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$")]
# A code of the platform. A business key, an e-mail or a sentence does not pass.
Code = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$", max_length=100)]
# Stands for a check, reason or table that is not one, so the finding still counts.
NOT_A_CODE = "not_a_code"
# What a finding about the whole telemetry stream has instead of a table. This one text, no other.
WHOLE_STREAM = "bioguardia_telemetry"
LOG_NAME = r"[A-Za-z0-9][A-Za-z0-9._-]{0,199}"
LogName = Annotated[str, StringConstraints(pattern=rf"^{LOG_NAME}$")]
# The names that lineage may show. A delivery id is the one part that is not a plain code or a date.
_CODE = r"[a-z][a-z0-9_]{0,99}"
_DAY = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
LANDED_FILE = (
    rf"odp-landing/{_CODE}/export_date={_DAY}/export_version=[0-9]{{1,6}}"
    rf"/(?:_manifest\.json|{_CODE}\.[a-z]{{1,10}}\.gz)"
)
RAW_DATASET = rf"(?:raw|quarantine)/{_CODE}/{_CODE}"
DELIVERY = rf"/dt={_DAY}/execution_id=[A-Za-z0-9][A-Za-z0-9._:+-]{{0,199}}"
LINEAGE_TABLE = rf"{_CODE}\.{_CODE}"
# Stands for an input or output with another name, so it still counts.
NOT_A_NAME = "not_a_name"
LineageName = Annotated[
    str,
    StringConstraints(
        pattern=rf"^(?:{LANDED_FILE}|{RAW_DATASET}(?:{DELIVERY})?|{LINEAGE_TABLE}|{NOT_A_NAME})$"
    ),
]
# The name and id of a dbt test hold its arguments. Real ids pass 300 characters.
NodeName = Annotated[str, StringConstraints(pattern=r"^\S+$", max_length=1000)]
Read = Callable[[Path, str], str]


class IncidentInfo(Strict):
    format_version: Literal[1]
    incident_id: IncidentId
    # "Now" for the question: whether a drop is late depends on it.
    recorded_at: AwareDatetime
    platform_version: Name
    # Of those that the agent may read. An absent table is not an empty one.
    tables_absent: tuple[TableName, ...]


class AirflowRun(Strict):
    """Run ids repeat between DAGs, so a run is ``dag_id`` and ``run_id``."""

    dag_id: Name
    run_id: Name
    state: RunState
    logical_date: AwareDatetime | None
    data_interval_start: AwareDatetime | None
    data_interval_end: AwareDatetime | None
    start_date: AwareDatetime | None
    end_date: AwareDatetime | None


class AirflowTask(Strict):
    """One attempt of one task."""

    dag_id: Name
    run_id: Name
    task_id: Name
    try_number: Count
    state: (
        Literal[
            "scheduled",
            "queued",
            "running",
            "success",
            "restarting",
            "failed",
            "up_for_retry",
            "up_for_reschedule",
            "upstream_failed",
            "skipped",
            "deferred",
            "removed",
        ]
        | None
    )
    start_date: AwareDatetime | None
    end_date: AwareDatetime | None


class TaskSource(Strict):
    kind: Literal["task"]
    dag_id: Name
    run_id: Name
    task_id: Name
    try_number: Count


class ServiceSource(Strict):
    kind: Literal["service"]
    service: Name
    started_at: AwareDatetime


class LogFile(Strict):
    """Describes ``logs/<name>.log``."""

    name: LogName
    source: Annotated[TaskSource | ServiceSource, Field(discriminator="kind")]
    # On the platform. The recorded file may be cut, never longer.
    total_lines: Count


class StepRun(Strict):
    """``lakehouse_state.step_runs``. A row does not name its DAG or source."""

    run_label: Name
    step: Name
    started_at: AwareDatetime
    finished_at: AwareDatetime
    seconds: Seconds
    status: Literal["ran", "skipped", "failed"]
    full_rebuild: bool
    error_type: ErrorType | None
    error_message: Text | None


class DatasetRun(Strict):
    """``lakehouse_state.dataset_runs``. In Gold, ``source_id`` is the model's schema."""

    run_label: Name
    layer: Layer
    source_id: Name
    dataset: Name
    status: Literal["ran", "failed"]
    mode: Name
    objects_read: Count | None
    rows_read: Count | None
    rows_written: Count | None
    table_rows: Count | None
    seconds: Seconds
    recorded_at: AwareDatetime


class ExtractCoverage(Strict):
    """``ingestion_state.extract_coverage``: one landed window of one dataset."""

    source_id: Name
    dataset: Name
    execution_id: Name
    frequency: Literal["daily", "weekly", "manual"]
    window_start: AwareDatetime
    window_end: AwareDatetime
    dag_id: Name | None
    airflow_run_id: Name | None
    row_count: Count
    recorded_at: AwareDatetime


class TelemetryLanding(Strict):
    """``lakehouse_state.telemetry_landing``: what the stream wrote in one hour."""

    hour_start: AwareDatetime
    dataset: Name
    snapshots: Count
    rows_added: Count
    files_added: Count
    bytes_added: Count
    last_snapshot_id: int | None
    recorded_at: AwareDatetime


class TelemetryOffsets(Strict):
    """``lakehouse_state.telemetry_offsets``: how far the consumer was behind."""

    observed_at: AwareDatetime
    dataset: Name
    kafka_partition: Count
    committed_end: int | None
    broker_latest: int | None
    lag: int | None
    batch_id: int | None
    progress_at: AwareDatetime | None


class ManifestNode(Strict):
    """A dbt node. Never its SQL, comments or description."""

    unique_id: NodeName
    name: NodeName
    schema_name: Annotated[Name | None, Field(alias="schema")]
    resource_type: Name
    depends_on: tuple[NodeName, ...]
    columns: tuple[Name, ...]


class LineageEvent(Strict):
    """A short form of an OpenLineage event of the platform: a step, or one dataset of it."""

    event_type: Literal["START", "COMPLETE", "FAIL"]
    event_time: AwareDatetime
    dag_id: Name
    run_id: Name
    step: Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]*$", max_length=64)]
    # Two attempts of a step differ only in this.
    attempt_started_at: AwareDatetime
    source_id: Code | None
    # Null for the step itself.
    dataset: Code | None
    status: Literal["ran", "skipped", "failed"] | None
    # Tables as in Trino, deliveries in raw, and files at the start of the chain.
    inputs: tuple[LineageName, ...]
    outputs: tuple[LineageName, ...]
    error_type: ErrorType | None


class FindingCount(Strict):
    """How many findings, never which: a business key is a row value."""

    check: Code
    reason: Code
    # Stricter than a table's name elsewhere: 23.55 is a value.
    table: Annotated[
        str,
        StringConstraints(
            pattern=rf"^(?:[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*|{WHOLE_STREAM}|{NOT_A_CODE})$",
            max_length=200,
        ),
    ]
    # Some finding tables have no date.
    date: dt.date | None
    count: Count


RECORDS: Mapping[str, type[Strict]] = {
    "airflow_runs": AirflowRun,
    "airflow_tasks": AirflowTask,
    "logs": LogFile,
    "step_runs": StepRun,
    "dataset_runs": DatasetRun,
    "extract_coverage": ExtractCoverage,
    "telemetry_landing": TelemetryLanding,
    "telemetry_offsets": TelemetryOffsets,
    "manifest_nodes": ManifestNode,
    "lineage": LineageEvent,
    "finding_counts": FindingCount,
}


@dataclass(frozen=True, slots=True)
class Evidence:
    """A loaded incident. An evidence id is the file and the line, from 1."""

    info: IncidentInfo
    airflow_runs: Sequence[AirflowRun]
    airflow_tasks: Sequence[AirflowTask]
    logs: Sequence[LogFile]
    step_runs: Sequence[StepRun]
    dataset_runs: Sequence[DatasetRun]
    extract_coverage: Sequence[ExtractCoverage]
    telemetry_landing: Sequence[TelemetryLanding]
    telemetry_offsets: Sequence[TelemetryOffsets]
    manifest_nodes: Sequence[ManifestNode]
    lineage: Sequence[LineageEvent]
    finding_counts: Sequence[FindingCount]
    log_lines: Mapping[str, Sequence[str]]

    def has(self, evidence_id: str) -> bool:
        """Whether the id names a line that is in this recording."""
        match = re.fullmatch(
            r"(?:logs/(?P<log>[^:]+)|(?P<file>[a-z_]+)):([1-9][0-9]{0,8})", evidence_id
        )
        if match is None:
            return False
        if log := match["log"]:
            lines: Sequence[object] = self.log_lines.get(log, ())
        else:
            lines = getattr(self, match["file"]) if match["file"] in RECORDS else ()
        return int(match[3]) <= len(lines)


def load_evidence(root: Path, incident_id: str, read: Read = read_text) -> Evidence:
    """Load ``<root>/<incident_id>/evidence/`` and nothing beside it.

    An empty file means "there was nothing"; a missing one is an error.
    Agent code calls ``Gate.evidence()``, which reads each file through the gate.
    """
    check_incident_id(incident_id)
    folder = root / incident_id / "evidence"
    where = f"{incident_id}/evidence"
    check_folder(folder.parent, incident_id)
    check_folder(folder, where)

    allowed = {"incident.json", "logs", *(f"{name}.jsonl" for name in RECORDS)}
    if extra := sorted(p.name for p in folder.iterdir() if p.name not in allowed):
        raise FormatError(f"{where}/{shown(extra[0])}: is not an evidence file")

    info = parse(
        IncidentInfo,
        read(folder / "incident.json", f"{where}/incident.json"),
        f"{where}/incident.json",
    )
    if info.incident_id != incident_id:
        raise FormatError(f"{where}/incident.json: incident_id: is not the name of the folder")

    records = {}
    for name, model in RECORDS.items():
        file = f"{where}/{name}.jsonl"
        lines = lines_of(read(folder / f"{name}.jsonl", file))
        records[name] = tuple(
            parse(model, line, f"{file} line {n}") for n, line in enumerate(lines, start=1)
        )
    return Evidence(
        info=info, log_lines=_load_logs(folder, where, records["logs"], read), **records
    )


def _load_logs(
    folder: Path, where: str, index: Sequence[LogFile], read: Read
) -> dict[str, tuple[str, ...]]:
    logs: dict[str, tuple[str, ...]] = {}
    files: set[str] = set()
    # Git keeps no empty folder, so without logs it may be absent.
    if index or (folder / "logs").is_symlink() or (folder / "logs").exists():
        check_folder(folder / "logs", f"{where}/logs")
        files = {path.name for path in (folder / "logs").iterdir()}
    for n, log in enumerate(index, start=1):
        if log.name in logs:
            raise FormatError(f"{where}/logs.jsonl line {n}: name: is used twice")
        file = f"{log.name}.log"
        logs[log.name] = tuple(lines_of(read(folder / "logs" / file, f"{where}/logs/{file}")))
        if len(logs[log.name]) > log.total_lines:
            raise FormatError(f"{where}/logs.jsonl line {n}: total_lines: the file has more lines")
    if extra := sorted(files - {f"{name}.log" for name in logs}):
        raise FormatError(f"{where}/logs/{shown(extra[0])}: is not in logs.jsonl")
    return logs
