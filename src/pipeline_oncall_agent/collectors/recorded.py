"""The backend over one recorded incident. It loads the incident through the gate."""

import datetime as dt
from collections.abc import Iterator

from pipeline_oncall_agent.collectors.base import Found, RawLine, Where
from pipeline_oncall_agent.collectors.items import Record, Row
from pipeline_oncall_agent.collectors.tables import (
    NO_FINDING,
    NO_FINDING_TABLE,
    NO_TABLE,
    TABLES,
    in_order,
    newest_finding_first,
)
from pipeline_oncall_agent.evidence import (
    AirflowRun,
    AirflowTask,
    LogFile,
    ServiceSource,
    TaskSource,
)
from pipeline_oncall_agent.gate import FINDING_TABLES, Gate
from pipeline_oncall_agent.schema import Strict

_NEVER = dt.datetime.max.replace(tzinfo=dt.UTC)


class Recorded:
    def __init__(self, gate: Gate) -> None:
        self._evidence = gate.evidence()
        self._folder = f"incidents/{self._evidence.info.incident_id}/evidence"

    def runs(self, dag_id: str | None, state: str | None) -> Found[Record]:
        def newest(numbered: tuple[int, AirflowRun]) -> dt.datetime:
            # A run that has not started is the newest.
            return numbered[1].start_date or _NEVER

        runs = [
            (n, run)
            for n, run in enumerate(self._evidence.airflow_runs, start=1)
            if dag_id in (None, run.dag_id) and state in (None, run.state)
        ]
        runs.sort(key=newest, reverse=True)
        return self._found("airflow_runs", runs, "the recording has no such run")

    def tasks(self, dag_id: str, run_id: str) -> Found[Record]:
        def has_log(task: AirflowTask) -> dict[str, object]:
            source = TaskSource(
                kind="task",
                **task.model_dump(include={"dag_id", "run_id", "task_id", "try_number"}),
            )
            return {"has_log": bool(self._logs(source))}

        tasks = [
            (n, task)
            for n, task in enumerate(self._evidence.airflow_tasks, start=1)
            if (task.dag_id, task.run_id) == (dag_id, run_id)
        ]
        missing = "the recording has no task of such a run"
        found = self._found("airflow_tasks", tasks, missing)
        records = [
            Record(record.id, record.link, {**record.fields, **has_log(task)})
            for record, (_, task) in zip(found.items, tasks, strict=True)
        ]
        return Found(records, found.total, missing=found.missing)

    def service_logs(self, service: str) -> Found[Record]:
        def started(numbered: tuple[int, ServiceSource]) -> dt.datetime:
            return numbered[1].started_at

        starts = [
            (n, log.source)
            for n, log in enumerate(self._evidence.logs, start=1)
            if isinstance(log.source, ServiceSource)
            and log.source.service == service
            # One item per start, also when its log is in several files.
            and self._logs(log.source)[0] is log
        ]
        starts.sort(key=started, reverse=True)
        return self._found("logs", starts, "the recording has no log of such a service")

    def lines(self, source: TaskSource | ServiceSource) -> Found[RawLine]:
        logs = self._logs(source)
        if not logs:
            return Found(missing="the recording has no such log")
        here = sum(len(self._evidence.log_lines[log.name]) for log in logs)
        total = sum(log.total_lines for log in logs)
        note = f"the recording has {here:,} of the {total:,} lines of this log"
        return Found(self._lines_of(logs), notes=(note,) if here < total else ())

    def now(self) -> dt.datetime:
        return self._evidence.info.recorded_at

    def absent_tables(self) -> tuple[str, ...]:
        return self._evidence.info.tables_absent

    def rows(
        self,
        kind: str,
        where: Where | None = None,
        before: dt.datetime | None = None,
        most: int | None = None,
    ) -> Found[Row]:
        table = TABLES[kind]
        if table.name in self.absent_tables():
            return Found(missing=NO_TABLE, not_there=True)
        rows = [
            row
            for row in self._rows(kind)
            if all(getattr(row.data, name) in values for name, values in (where or {}).items())
            and (before is None or getattr(row.data, table.time) < before)
        ]
        missing = None if rows else "the recording has no such row"
        return Found(in_order(table, rows, lambda row: row.data)[:most], len(rows), (), missing)

    def manifest(self) -> Found[Row]:
        rows = self._rows("manifest_nodes")
        missing = None if rows else "the recording has no manifest"
        return Found(rows, len(rows), (), missing, not_there=not rows)

    def findings(self) -> Found[Row]:
        rows = self._rows("finding_counts")
        rows.sort(key=lambda row: newest_finding_first(row.data))
        absent = self.absent_tables()
        none = set(FINDING_TABLES) <= set(absent)
        missing = None if rows else NO_FINDING_TABLE if none else NO_FINDING
        return Found(rows, len(rows), (), missing, absent, not_there=none)

    def _rows(self, kind: str) -> list[Row]:
        file = f"{self._folder}/{kind}.jsonl"
        records = enumerate(getattr(self._evidence, kind), start=1)
        return [Row(f"{kind}:{n}", f"{file}:{n}", record) for n, record in records]

    def _logs(self, source: TaskSource | ServiceSource) -> list[LogFile]:
        """In the order of the recording, which is the order of time."""
        return [log for log in self._evidence.logs if log.source == source]

    def _lines_of(self, logs: list[LogFile]) -> Iterator[RawLine]:
        for log in logs:
            for n, text in enumerate(self._evidence.log_lines[log.name], start=1):
                link = f"{self._folder}/logs/{log.name}.log:{n}"
                yield RawLine(f"logs/{log.name}:{n}", link, text)

    def _found(self, file: str, rows: list[tuple[int, Strict]], missing: str) -> Found[Record]:
        records = [
            Record(f"{file}:{n}", f"{self._folder}/{file}.jsonl:{n}", row.model_dump(mode="json"))
            for n, row in rows
        ]
        return Found(records, len(records), missing=None if records else missing)
