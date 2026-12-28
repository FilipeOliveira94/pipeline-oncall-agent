"""The interface of the collectors, the same over a recording and the live platform.

A backend only yields raw records and lines. ``Collectors`` is the one place that hands
them out: it cleans, then searches and cuts, and says what it left out. In that order,
because a cut before the cleaning could leave half of a value that is not recognised.
"""

import datetime as dt
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from itertools import islice
from os.path import commonprefix
from typing import Any, Protocol, get_args

from pipeline_oncall_agent.collectors.gaps import Window, gaps
from pipeline_oncall_agent.collectors.graph import TABLE_TYPES, related, table_of
from pipeline_oncall_agent.collectors.items import Limits, LogLine, LogResult, Record, Result, Row
from pipeline_oncall_agent.collectors.logs import pick, read_line
from pipeline_oncall_agent.collectors.redact import before_an_open_quote, redact
from pipeline_oncall_agent.collectors.sql import NOT_SHOWN, without_sql
from pipeline_oncall_agent.collectors.tables import (
    NO_FINDING,
    NO_FINDING_TABLE,
    TABLES,
    newest_finding_first,
)
from pipeline_oncall_agent.evidence import (
    NOT_A_CODE,
    AirflowRun,
    DatasetRun,
    ServiceSource,
    StepRun,
    TaskSource,
)
from pipeline_oncall_agent.gate import FINDING_TABLES
from pipeline_oncall_agent.schema import Strict

# A longer line is cut here, before the cleaning. Its last part is then dropped, because
# the cut can be in the middle of a value.
MAX_LINE = 100_000
_DROPPED_AT_A_CUT = 1_000
# Of a text in a record. The time that the cleaning takes grows faster than the text.
MAX_TEXT = 10_000
_REST = " [the rest is not shown]"
_LOOK_AHEAD = 6_000  # The rules with a limit look less far ahead: 5,000 for a SELECT.
_LONGEST_TIME = 40
_MOST_ROUNDS = 6


class HoldsAValue(LookupError):
    """An id or a link has something in it that may not be shown."""


class BadQuestion(ValueError):
    """A question that no source could answer. Says what is allowed, not what was asked."""


def _choices(model: type[Strict], field: str) -> list[str]:
    return sorted(get_args(model.model_fields[field].annotation))


def _one_of(name: str, value: str | None, choices: Iterable[str]) -> None:
    if value is not None and value not in (allowed := sorted(choices)):
        raise BadQuestion(f"{name}: is one of {', '.join(allowed)}")


def _with_time_zone(name: str, time: dt.datetime | None) -> None:
    if time is not None and time.tzinfo is None:
        raise BadQuestion(f"{name}: needs a time zone")


type Where = Mapping[str, tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class Found[T]:
    """What a backend has for one question. ``missing`` says why it has nothing."""

    items: Iterable[T] = ()
    total: int = 0
    notes: tuple[str, ...] = ()
    missing: str | None = None
    # Whole tables that are not there, and whether that is why there is nothing.
    absent: tuple[str, ...] = ()
    not_there: bool = False


def found_counts(rows: list[Row], absent: tuple[str, ...]) -> Found[Row]:
    """The findings of every table that is there, and ``absent`` ones, in both backends."""
    none = set(FINDING_TABLES) <= set(absent)
    missing = None if rows else NO_FINDING_TABLE if none else NO_FINDING
    rows = sorted(rows, key=lambda row: newest_finding_first(row.data))
    return Found(rows, len(rows), (), missing, absent, not_there=none)


@dataclass(frozen=True, slots=True)
class RawLine:
    id: str
    link: str
    text: str


class Backend(Protocol):
    """Reads through the gate, and gives ids and links. Newest first, except log lines."""

    def runs(self, dag_id: str | None, state: str | None) -> Found[Record]: ...

    def tasks(self, dag_id: str, run_id: str) -> Found[Record]: ...

    def service_logs(self, service: str) -> Found[Record]: ...

    def lines(self, source: TaskSource | ServiceSource) -> Found[RawLine]:
        """The whole log, line by line. The total is not known."""
        ...

    def now(self) -> dt.datetime:
        """The moment that the evidence is from."""
        ...

    def rows(
        self,
        kind: str,
        where: Where | None = None,
        before: dt.datetime | None = None,
        most: int | None = None,
    ) -> Found[Row]:
        """Of a table in ``TABLES``, in its order: each column is one of its values.
        ``most`` cuts after the order, and the total is from before the cut."""
        ...

    def manifest(self) -> Found[Row]:
        """The nodes of the last good Gold build."""
        ...

    def findings(self) -> Found[Row]:
        """Counted by check, reason, table and date, from the last good Gold build."""
        ...

    def absent_tables(self) -> tuple[str, ...]:
        """The tables of the allowlist that the platform does not have."""
        ...


class Collectors:
    """What the agent and the recorder call. A new collector is a method here, and builds
    its result with ``_result``. ``clean`` is only another one in tests.

    An id or a link is checked and never changed, because a changed one leads nowhere."""

    def __init__(
        self,
        backend: Backend,
        limits: Limits | None = None,
        clean: Callable[[str], str] = redact,
    ) -> None:
        self._backend = backend
        self._limits = limits or Limits()
        self._clean = clean

    def list_runs(self, dag_id: str | None = None, state: str | None = None) -> Result:
        """The runs of a DAG or of all of them, newest first."""
        _one_of("state", state, _choices(AirflowRun, "state"))
        return self._result(self._backend.runs(dag_id, state))

    def run_states(self, dag_id: str, run_id: str) -> Result:
        """Each attempt of each task of a run, and whether it has a log."""
        return self._result(self._backend.tasks(dag_id, run_id))

    def service_logs(self, service: str) -> Result:
        """The starts of a service that have a log, newest first."""
        return self._result(self._backend.service_logs(service))

    def read_log(self, source: TaskSource | ServiceSource, search: str | None = None) -> LogResult:
        """The failure lines, the first error, the end, and the lines with ``search``."""
        found = self._backend.lines(source)
        notes = self._clean_notes(found)
        if found.missing:
            return LogResult((), (), None, (), notes, missing=self._clean(found.missing))
        lines = self._clean_lines(found.items)
        try:
            return pick(lines, search, self._limits, notes, self._clean)
        except HoldsAValue as error:
            return LogResult((), (), None, (), notes, missing=str(error))

    def step_runs(self, run_id: str | None = None, status: str | None = None) -> Result:
        """Each attempt of each step, newest first, with the error of a failed one."""
        _one_of("status", status, _choices(StepRun, "status"))
        return self._of_a_run("step_runs", run_id, {"status": status})

    def dataset_runs(
        self,
        run_id: str | None = None,
        layer: str | None = None,
        status: str | None = None,
        dataset: str | None = None,
    ) -> Result:
        """What each run did to each table, failed ones first. A null count is not known."""
        _one_of("layer", layer, _choices(DatasetRun, "layer"))
        _one_of("status", status, _choices(DatasetRun, "status"))
        where = {"layer": layer, "status": status, "dataset": dataset}
        return self._of_a_run("dataset_runs", run_id, where)

    def missing_dates(self, source_id: str | None = None) -> Result:
        """The newest landing of each dataset, and each landing with a gap after it.

        A gap is made of windows that have ended and did not land. When a landing is late is
        not known here.
        """
        found = self._backend.rows("extract_coverage", _where(source_id=source_id))
        rows = list(found.items)
        series: dict[tuple[str, ...], dict[Window, Row]] = defaultdict(dict)
        for row in sorted(rows, key=lambda row: row.data.recorded_at):
            window = row.data.window_start, row.data.window_end
            # Of two versions of a window, the last one.
            series[row.data.source_id, row.data.dataset, row.data.frequency][window] = row
        gap: dict[str, object] = {}
        newest: set[str] = set()
        for (*_, frequency), landed in series.items():
            missing = {} if frequency == "manual" else gaps(landed, self._backend.now())
            newest.add(landed[max(landed)].id)
            gap |= {landed[window].id: missing.get(window) for window in {max(landed), *missing}}
        shown = [row for row in rows if row.id in gap]
        # A limit takes from the end: what stopped, then the older gaps, then what is up to date.
        shown.sort(key=lambda row: (gap[row.id] is None, row.id not in newest))
        records = [row.record(missing_after=gap[row.id]) for row in shown]
        notes = []
        if others := len(rows) - len(records):
            notes.append(f"{others:,} other landings, with no gap after them")
        if manual := sum(row.data.frequency == "manual" for row in rows):
            notes.append(f"gaps after {manual:,} manual landings: no next one is expected")
        return self._result(Found(records, len(records), tuple(notes), found.missing))

    def stream_landing(
        self, dataset: str | None = None, before: dt.datetime | None = None
    ) -> Result:
        """What the stream wrote in each hour, and the hours without a row. The newest row of
        each dataset comes first, then the others, newest first."""
        found = self._stream("telemetry_landing", dataset, before)
        rows = list(found.items)
        now = self._backend.now()
        series: dict[str, dict[Window, Row]] = defaultdict(dict)
        for row in rows:
            hour = row.data.hour_start
            series[row.data.dataset][hour, hour + dt.timedelta(hours=1)] = row
        after = {
            landed[window].id: gap
            for landed in series.values()
            for window, gap in gaps(landed, min(before or now, now)).items()
        }
        records = [row.record(missing_after=after.get(row.id)) for row in rows]
        return self._result(replace(found, items=records))

    def stream_offsets(
        self, dataset: str | None = None, before: dt.datetime | None = None
    ) -> Result:
        """How far the consumer was behind, in the same order. A null lag was not measured."""
        found = self._stream("telemetry_offsets", dataset, before)
        now = self._backend.now()
        records = (
            row.record(minutes_ago=(now - row.data.observed_at) // dt.timedelta(minutes=1))
            for row in found.items
        )
        return self._result(replace(found, items=records))

    def lineage(self, table: str) -> Result:
        """What a table reads and what reads it, at any distance, from the dbt manifest."""
        found = self._backend.manifest()
        rows = {row.data.unique_id: row for row in found.items}
        nodes = [row.data for row in rows.values()]
        tables = {n.unique_id: table_of(n) for n in nodes if n.resource_type in TABLE_TYPES}
        start = {id_ for id_, name in tables.items() if name == table}
        if not start:
            missing = found.missing or "the manifest does not name such a table"
            return self._result(Found(missing=missing))

        def record(id_: str, direction: str, distance: int) -> Record:
            row, node = rows[id_], rows[id_].data
            fields: dict[str, object] = {
                "table": tables[id_], "resource_type": node.resource_type,
                "direction": direction, "distance": distance,
            }  # fmt: skip
            if direction == "itself":
                reads = [tables[parent] for parent in node.depends_on if parent in tables]
                fields |= {"depends_on": reads, "columns": list(node.columns)}
            return Record(row.id, row.link, fields)

        records = [record(id_, "itself", 0) for id_ in sorted(start)]
        built = [node for node in nodes if node.unique_id in tables]
        others = [
            (distance, direction, tables[id_], id_)
            for direction in ("downstream", "upstream")
            for id_, distance in related(built, start, direction).items()
        ]
        # The nearest first in both directions, so a limit does not take one of them whole.
        records += [record(id_, direction, steps) for steps, direction, _, id_ in sorted(others)]
        notes = ["the columns of the other tables, and what each one reads itself"]
        ids = {record.id for record in records}
        shown = {id_ for id_, row in rows.items() if row.id in ids}
        tests = [n for n in nodes if n.resource_type == "test" and shown.intersection(n.depends_on)]
        if tests:
            notes.append(f"{len(tests):,} dbt tests of these tables are not shown")
        return self._result(Found(records, len(records), tuple(notes)))

    def finding_counts(self, table: str | None = None) -> Result:
        """How many findings the last good Gold build had, never which."""
        found = self._backend.findings()
        rows = [row for row in found.items if table in (None, row.data.table)]
        notes = []
        if gone := [name for name in FINDING_TABLES if name in found.absent]:
            notes.append(f"finding tables that are not there: {', '.join(gone)}")
        if odd := sum(
            row.data.count
            for row in found.items
            # One without a table's name can be of the table asked about.
            if row.data.table == NOT_A_CODE
            or (table in (None, row.data.table) and NOT_A_CODE in (row.data.check, row.data.reason))
        ):
            notes.append(f"the text of {odd:,} findings that is not a plain code")
        # Another spelling, such as the table's name in Silver, must not look like no finding.
        other = "no finding names such a table. Its name is as in bioguardia_ops.patrols"
        missing = None if rows else found.missing or other
        records = [row.record() for row in rows]
        return self._result(Found(records, len(records), tuple(notes), missing))

    def records(self, kind: str) -> Iterator[Record]:
        """Every row of one file of a recording, clean, and whole but for a text over ``MAX_TEXT``.
        For the recorder, not for a model.

        What is not there, or may not be shown, is a ``LookupError``, so no row is lost in
        silence. An empty table is not an error.
        """
        _one_of("kind", kind, (*TABLES, "manifest_nodes", "finding_counts"))
        if kind == "manifest_nodes":
            found = self._backend.manifest()
        elif kind == "finding_counts":
            found = self._backend.findings()
        else:
            found = self._backend.rows(kind)
        if found.not_there:
            raise LookupError(self._clean(found.missing or ""))
        for row in found.items:
            if (self._clean(row.id), self._clean(row.link)) != (row.id, row.link):
                raise HoldsAValue("the id of a record holds a value that may not be shown")
            record = row.record()
            yield replace(record, fields=self._clean_fields(record.fields, None)[0])

    def absent_tables(self) -> tuple[str, ...]:
        """For the recorder: what ``incident.json`` says about tables that are not there."""
        return tuple(self._clean(name) for name in self._backend.absent_tables())

    def _of_a_run(self, kind: str, run_id: str | None, where: Mapping[str, str | None]) -> Result:
        labels = None if run_id is None else (run_id, _old_label(run_id))
        found = self._backend.rows(
            kind,
            {**_where(**where), **({"run_label": labels} if labels else {})},
            most=self._limits.records,
        )
        if labels and not found.missing:
            note = "the DAG of a row: run ids repeat between DAGs"
            found = replace(found, notes=(*found.notes, note))
        return self._result(replace(found, items=(row.record() for row in found.items)))

    def _stream(self, kind: str, dataset: str | None, before: dt.datetime | None) -> Found[Row]:
        _with_time_zone("before", before)
        where = _where(dataset=dataset)
        return self._backend.rows(kind, where, before, self._limits.records)

    def log_lines(self, source: TaskSource | ServiceSource) -> Iterator[LogLine]:
        """Every line of a log, clean, and shortened only when it is longer than ``MAX_LINE``.
        For the recorder, not for a model.

        A log that is not there is a ``LookupError``, so nobody takes it for an empty one.
        """
        found = self._backend.lines(source)
        if found.missing:
            raise LookupError(self._clean(found.missing))
        return self._clean_lines(found.items)

    def _clean_notes(self, found: Found[Any]) -> tuple[str, ...]:
        return tuple(self._clean(note) for note in found.notes)

    def _clean_lines(self, raw: Iterable[RawLine]) -> Iterator[LogLine]:
        # The lines of a file differ only in their number, so its name is checked once.
        checked: set[str] = set()
        for line in raw:
            for name in (line.id, line.link):
                file = name.rstrip("0123456789")
                if file.endswith(":") and file in checked:
                    continue
                if self._clean(name) != name:
                    raise HoldsAValue("the name of this log holds a value that may not be shown")
                checked.add(file)
            time, text = read_line(line.text)
            cut = len(text) > MAX_LINE
            text = self._clean(text[:MAX_LINE])
            if cut:
                text = text[:-_DROPPED_AT_A_CUT]
            time = time and self._clean(time)[:_LONGEST_TIME]
            yield LogLine(line.id, line.link, time, text, cut)

    def _result(self, found: Found[Record]) -> Result:
        items: list[Record] = []
        left_out = [*self._clean_notes(found)]
        room, cut, unnamed = self._limits.characters, 0, 0
        for raw in islice(found.items, self._limits.records):
            if (self._clean(raw.id), self._clean(raw.link)) != (raw.id, raw.link):
                unnamed += 1
                continue
            fields, longer = self._clean_fields(raw.fields, self._limits.text)
            size = len(raw.id) + len(str(fields))
            if size > room:
                left_out.append(
                    f"the result reached its limit of {self._limits.characters:,} characters"
                )
                break
            items.append(Record(raw.id, raw.link, fields))
            room -= size
            cut += longer
        if more := found.total - len(items):
            left_out.append(f"{more:,} of {found.total:,} records are not shown")
        if cut:
            left_out.append(f"{cut:,} texts are cut at {self._limits.text:,} characters")
        if unnamed:
            left_out.append(f"{unnamed:,} records have a value in the id that may not be shown")
        missing = found.missing and self._clean(found.missing)
        return Result(tuple(items), tuple(left_out), missing)

    def _clean_text(self, text: str) -> str:
        """Clean, without SQL and not too long. Until nothing changes, because a recording is
        cleaned when it is written and when it is read."""
        for _ in range(_MOST_ROUNDS):
            before, text = text, self._clean_start(text)
            if text == before:
                return text
        return "[removed:value]"

    def _clean_start(self, text: str) -> str:
        if len(text) <= MAX_TEXT:
            return self._without_values_and_sql(text)
        # A value or a statement can go on behind the cut. With more of the text it is found,
        # and what stands before it is in both.
        room = MAX_TEXT - len(_REST)
        # Half an escape at the end would hide from the rules that a quoted text goes on.
        near, far = (text[:end].rstrip("\\") for end in (room, MAX_TEXT + _LOOK_AHEAD))
        both = _in_both(self._without_values_and_sql(near), self._without_values_and_sql(far))
        # Two rules wait for an end however far it is: a quoted text, and `with x (a, b) as (`.
        both = before_an_open_quote(both[:room])
        both = _in_both(both, without_sql(f"{both}) as ("))
        return f"{both.rstrip()}{_REST}".strip()

    def _without_values_and_sql(self, text: str) -> str:
        """Either step can take what the other one needs to find a value or a statement, so
        both see the whole text, and what both would show is kept."""
        clean, cut = self._clean(text), without_sql(text)
        if cut == text:
            return clean
        return self._clean(f"{_in_both(clean, self._clean(cut))}{NOT_SHOWN}")

    def _clean_fields(
        self, fields: Mapping[str, object], longest: int | None
    ) -> tuple[dict[str, object], int]:
        """Every text in the record, also inside lists and records, clean and then cut.
        And how many were cut."""
        cut = 0

        def go(value: object) -> object:
            nonlocal cut
            match value:
                case str():
                    text = self._clean_text(value)
                    cut += longest is not None and len(text) > longest
                    return text[:longest]
                case Mapping():
                    return {name: go(inner) for name, inner in value.items()}
                case list() | tuple():
                    return [go(inner) for inner in value]
            return value

        return {name: go(value) for name, value in fields.items()}, cut


def _in_both(one: str, other: str) -> str:
    """The common start, without a part of a marker at its end."""
    return re.sub(r"\[[a-z:]*\Z", "", commonprefix([one, other]))


def _where(**values: str | None) -> dict[str, tuple[str, ...]]:
    return {name: (value,) for name, value in values.items() if value is not None}


def _old_label(run_id: str) -> str:
    """How the platform wrote a run id into its tables before ODP-54."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id).strip("._")
