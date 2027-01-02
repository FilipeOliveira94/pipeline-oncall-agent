"""The backend over the live platform: Airflow for the runs, MinIO for the logs and the dbt
manifest, PostgreSQL for the run log and Trino for the findings.

Each client asks the gate before each read.
"""

import datetime as dt
import re
from collections.abc import Callable, Iterator, Sequence
from contextlib import suppress
from urllib.parse import quote, urlencode

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.base import Found, RawLine, Where, found_counts
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.errors import NoBucket, SourceError
from pipeline_oncall_agent.collectors.items import Record, Row
from pipeline_oncall_agent.collectors.lineage import EventKey, run_in_key
from pipeline_oncall_agent.collectors.postgres import Postgres
from pipeline_oncall_agent.collectors.tables import NO_TABLE, TABLES
from pipeline_oncall_agent.collectors.trino import CATALOG, Trino
from pipeline_oncall_agent.evidence import AirflowRun, AirflowTask, ServiceSource, TaskSource
from pipeline_oncall_agent.gate import (
    FINDING_TABLES,
    LINEAGE_EVENT,
    RUN_TABLES,
    lineage_event,
    manifest_nodes,
)
from pipeline_oncall_agent.schema import FormatError

TASK_LOGS = "odp-airflow-logs/task-logs"
SERVICE_LOGS = "odp-service-logs"
MANIFEST = "odp-dbt-artifacts/latest/manifest.json"
LINEAGE = "odp-lineage/runs/"
_NEVER = dt.datetime.max.replace(tzinfo=dt.UTC)


def _clock() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class Live:
    def __init__(
        self,
        airflow: AirflowApi,
        buckets: Buckets,
        postgres: Postgres,
        trino: Trino,
        now: Callable[[], dt.datetime] = _clock,
    ) -> None:
        self._airflow, self._buckets = airflow, buckets
        self._postgres, self._trino = postgres, trino
        self.now = now

    def runs(self, dag_id: str | None, state: str | None) -> Found[Record]:
        total, runs = self._airflow.runs(dag_id, state)
        records = (
            Record(f"airflow_runs:{run.dag_id}/{run.run_id}", self._page(run),
                   run.model_dump(mode="json"))
            for run in runs
        )  # fmt: skip
        return Found(records, total, missing=None if total else "Airflow has no such run")

    def tasks(self, dag_id: str, run_id: str) -> Found[Record]:
        tasks, mapped = self._airflow.tasks(dag_id, run_id)
        tasks.sort(key=lambda task: (task.start_date or _NEVER, task.task_id, task.try_number))
        records = (
            Record(
                f"airflow_tasks:{dag_id}/{run_id}/{task.task_id}/{task.try_number}",
                f"{self._page(task)}/tasks/{quote(task.task_id)}?try_number={task.try_number}",
                {**task.model_dump(mode="json"), "has_log": self._has_log(task)},
            )
            for task in tasks
        )
        notes = (f"{mapped:,} parts of mapped tasks are not shown",) if mapped else ()
        missing = None if tasks else "Airflow has no task of such a run"
        return Found(records, len(tasks), notes, missing)

    def service_logs(self, service: str) -> Found[Record]:
        starts, notes = self._starts(service)
        records = [
            Record(
                f"logs:{service}/{folder}",
                f"s3://{SERVICE_LOGS}/{service}/{folder}/",
                ServiceSource(kind="service", service=service, started_at=started).model_dump(
                    mode="json"
                ),
            )
            for started, folder in sorted(starts, reverse=True)
        ]
        missing = None if records else "MinIO has no log of this service"
        return Found(records, len(records), notes, missing)

    def lines(self, source: TaskSource | ServiceSource) -> Found[RawLine]:
        if isinstance(source, TaskSource):
            name = _task_log(source)
            lines = self._buckets.lines(name)
            if lines is None:
                return Found(missing="MinIO has no such log. Airflow stores it when the task ends")
            log = f"{source.dag_id}/{source.run_id}/{source.task_id}/{source.try_number}"
            return Found(_numbered(log, name, lines))
        starts, notes = self._starts(source.service)
        files = [
            name
            for (started, _), names in sorted(starts.items())
            if started == source.started_at
            for name in names
        ]
        if not files:
            return Found(notes=notes, missing="MinIO has no log of this start")
        return Found(self._joined(files), notes=notes)

    def rows(
        self,
        kind: str,
        where: Where | None = None,
        before: dt.datetime | None = None,
        most: int | None = None,
    ) -> Found[Row]:
        table = TABLES[kind]
        found = self._postgres.rows(table, where or {}, before, most)
        if found is None:
            return Found(missing=NO_TABLE, not_there=True)
        total, rows = found
        address = f"postgresql://{self._postgres.address}/{table.name}"
        items = []
        for row in rows:
            fields = row.model_dump(mode="json")
            key = {name: fields[name] for name in table.key}
            id_ = f"{kind}:{'/'.join(map(str, key.values()))}"
            items.append(Row(id_, f"{address}?{urlencode(key)}", row))
        return Found(items, total, missing=None if rows else "PostgreSQL has no such row")

    def manifest(self) -> Found[Row]:
        text = self._buckets.text(MANIFEST)
        rows = [
            Row(f"manifest_nodes:{node.unique_id}", f"s3://{MANIFEST}#{node.unique_id}", node)
            for node in (() if text is None else manifest_nodes(text))
        ]
        missing = None if rows else "MinIO has no manifest of a Gold build"
        return Found(rows, len(rows), missing=missing, not_there=not rows)

    def findings(self) -> Found[Row]:
        rows, absent = [], []
        for table in FINDING_TABLES:
            counts = self._trino.finding_counts(table)
            if counts is None:
                absent.append(table)
            for one in counts or ():
                key = f"{table}/{one.check}/{one.reason}/{one.table}/{one.date or '-'}"
                link = f"{self._trino.address}/{CATALOG}/{key}"
                rows.append(Row(f"finding_counts:{key}", link, one))
        return found_counts(rows, tuple(absent))

    def lineage_keys(self, dag_id: str | None = None, run_id: str | None = None) -> Found[EventKey]:
        one = "" if dag_id is None else f"{dag_id}/{run_in_key(run_id or '')}/"
        try:
            names, others = self._buckets.names(f"{LINEAGE}{one}")
        except NoBucket:  # The first step that writes an event makes it.
            names, others = [], 0
        keys = [key for name in names if (key := _event_key(name))]
        others += len(names) - len(keys)  # Such as an object with the name of a folder.
        notes = (f"{others:,} other objects beside the lineage events",) if others else ()
        return Found(keys, len(keys), notes, None if keys else "MinIO has no lineage event")

    def lineage_events(self, keys: Sequence[EventKey]) -> list[Row]:
        rows = []
        for key in keys:
            name = f"{LINEAGE}{key.id.removeprefix('lineage:')}.json"
            if (text := self._buckets.text(name)) is not None:
                # One event of another form must not take the others away. It counts as not read.
                with suppress(FormatError):
                    event = lineage_event(text, key.attempt.isoformat())
                    rows.append(Row(key.id, f"s3://{name}", event))
        return rows

    def absent_tables(self) -> tuple[str, ...]:
        kinds = {table.name: kind for kind, table in TABLES.items()}
        absent = [name for name in RUN_TABLES if self.rows(kinds[name], most=1).not_there]
        return (*absent, *self.findings().absent)

    def _joined(self, files: list[str]) -> Iterator[RawLine]:
        for name in files:
            if (lines := self._buckets.lines(name)) is None:
                raise SourceError("MinIO: a part of the log went away while it was read")
            log = name.removeprefix(f"{SERVICE_LOGS}/").removesuffix(".log")
            yield from _numbered(log, name, lines)

    def _starts(
        self, service: str
    ) -> tuple[dict[tuple[dt.datetime, str], list[str]], tuple[str, ...]]:
        """The files of each start, in the order of time."""
        names, others = self._buckets.names(f"{SERVICE_LOGS}/{service}/")
        starts: dict[tuple[dt.datetime, str], list[str]] = {}
        for name in names:
            parts = name.split("/")
            started = _utc(parts[2]) if len(parts) == 4 else None
            if started is None:
                others += 1
            else:
                starts.setdefault((started, parts[2]), []).append(name)
        note = f"{others:,} other objects of the service are not shown"
        return starts, (note,) if others else ()

    def _has_log(self, task: AirflowTask) -> bool:
        source = TaskSource(
            kind="task", **task.model_dump(include=set(TaskSource.model_fields) - {"kind"})
        )
        return task.try_number > 0 and self._buckets.has(_task_log(source))

    def _page(self, run: AirflowRun | AirflowTask) -> str:
        return f"{self._airflow.address}/dags/{quote(run.dag_id)}/runs/{quote(run.run_id)}"


def _event_key(name: str) -> EventKey | None:
    """None for a folder, and for a time that no clock shows."""
    found = re.fullmatch(LINEAGE_EVENT, name)
    if found is None:
        return None
    parts = found.groupdict()
    try:
        attempt = dt.datetime.fromisoformat(parts.pop("attempt"))
    except ValueError:
        return None
    id_ = f"lineage:{name.removeprefix(LINEAGE).removesuffix('.json')}"
    return EventKey(id=id_, attempt=attempt, number=int(parts.pop("number")), **parts)


def _task_log(source: TaskSource) -> str:
    return (
        f"{TASK_LOGS}/dag_id={source.dag_id}/run_id={source.run_id}/task_id={source.task_id}"
        f"/attempt={source.try_number}.log"
    )


def _numbered(log: str, name: str, lines: Iterator[str]) -> Iterator[RawLine]:
    """Counted inside the object, so an id stays the same when older objects are deleted."""
    for n, text in enumerate(lines, start=1):
        yield RawLine(f"logs:{log}:{n}", f"s3://{name}:{n}", text)


def _utc(text: str) -> dt.datetime | None:
    try:
        time = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    return time if time.tzinfo else time.replace(tzinfo=dt.UTC)
