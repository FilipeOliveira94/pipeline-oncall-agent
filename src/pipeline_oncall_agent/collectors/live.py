"""The backend over the live platform: Airflow for the runs, MinIO for the logs.

Both clients ask the gate before each read.
"""

import datetime as dt
from collections.abc import Iterator
from urllib.parse import quote

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.base import Found, RawLine
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.collectors.items import Record
from pipeline_oncall_agent.evidence import AirflowRun, AirflowTask, ServiceSource, TaskSource

TASK_LOGS = "odp-airflow-logs/task-logs"
SERVICE_LOGS = "odp-service-logs"
_NEVER = dt.datetime.max.replace(tzinfo=dt.UTC)


class Live:
    def __init__(self, airflow: AirflowApi, buckets: Buckets) -> None:
        self._airflow, self._buckets = airflow, buckets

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
                {
                    "source": ServiceSource(
                        kind="service", service=service, started_at=started
                    ).model_dump(mode="json"),
                    "files": len(files),
                },
            )
            for (started, folder), files in sorted(starts.items(), reverse=True)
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
        starts, _ = self._starts(source.service)
        files = [
            name
            for (started, _), names in sorted(starts.items())
            if started == source.started_at
            for name in names
        ]
        if not files:
            return Found(missing="MinIO has no log of this start")
        return Found(self._joined(files))

    def _joined(self, files: list[str]) -> Iterator[RawLine]:
        for name in files:
            lines = self._buckets.lines(name)
            if lines is None:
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
        return starts, (f"{others:,} other objects are not shown",) if others else ()

    def _has_log(self, task: AirflowTask) -> bool:
        source = TaskSource(
            kind="task", **task.model_dump(include=set(TaskSource.model_fields) - {"kind"})
        )
        return task.try_number > 0 and self._buckets.has(_task_log(source))

    def _page(self, run: AirflowRun | AirflowTask) -> str:
        return f"{self._airflow.address}/dags/{quote(run.dag_id)}/runs/{quote(run.run_id)}"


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
