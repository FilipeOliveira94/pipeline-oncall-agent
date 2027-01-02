"""The interface of the collectors, the same over a recording and the live platform.

A backend only yields raw records and lines. ``Collectors`` is the one place that hands
them out: it cleans, then searches and cuts, and says what it left out. In that order,
because a cut before the cleaning could leave half of a value that is not recognised.
"""

import datetime as dt
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from os.path import commonprefix
from typing import Any, Protocol, get_args

from pipeline_oncall_agent.collectors.gaps import Window, gaps
from pipeline_oncall_agent.collectors.items import Limits, LogLine, LogResult, Record, Result, Row
from pipeline_oncall_agent.collectors.lineage import (
    DIRECTIONS,
    EventKey,
    Opened,
    Picture,
    next_note,
    of_run,
    told,
    writers,
)
from pipeline_oncall_agent.collectors.logs import pick, read_line, too_long
from pipeline_oncall_agent.collectors.redact import redact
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

# A longer text of a line or a record is not shown at all: the cleaning would take too long,
# and a part of it could hold half of a value.
MAX_TEXT = 100_000
# A longer line is not even read. As it stands in the log, where a text of ``MAX_TEXT`` can
# take six times as much: "ã" is \u00e3 there.
MAX_RAW_LINE = 1 << 20
_LONGEST_TIME = 40
_MOST_ROUNDS = 6
NO_EVENT_OF_RUN = "no lineage event is of such a run"
NO_TABLE = "no lineage event and no node of the manifest names such a table"
SILENT = "The stream and some landings write none, and events are deleted after about 30 days"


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

    def lineage_keys(self, dag_id: str | None = None, run_id: str | None = None) -> Found[EventKey]:
        """The lineage events of all runs or of one, by name. Nothing is opened."""
        ...

    def lineage_events(self, keys: Sequence[EventKey]) -> list[Row]:
        """These events, in this order, without those that are gone."""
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

    def now(self) -> dt.datetime:
        """The moment that the evidence is from."""
        return self._backend.now()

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

    def lineage(self, table: str, direction: str) -> Result:
        """What a table is made from, or what is made from it, at any distance: from the lineage
        events, and from the dbt manifest where no event writes a table."""
        _one_of("direction", direction, DIRECTIONS)
        keys, opened = self._backend.lineage_keys(), Opened(self._events)
        manifest = self._backend.manifest()
        nodes = list(manifest.items)
        picture = Picture(writers(keys.items, opened), nodes)
        notes = _gone(keys, opened)
        if not picture.knows(table):
            missing = ". ".join(filter(None, (NO_TABLE, keys.missing, manifest.missing, SILENT)))
            return self._result(Found(notes=tuple(notes), missing=missing))
        if keys.missing:
            notes.append(f"{keys.missing}: all of this is from the dbt manifest")
        if manifest.missing:
            notes.append(f"{manifest.missing}: a table that no event writes is not known here")
        records, more = picture.records(table, direction)
        names = list(dict.fromkeys(str(record.fields["table"]) for record in records))
        ids = {row.data.unique_id for name in names for row in picture.nodes.get(name, ())}
        if tests := sum(
            row.data.resource_type == "test" and not ids.isdisjoint(row.data.depends_on)
            for row in nodes
        ):
            more.append(f"{tests:,} dbt tests of these tables are not shown")
        missing = None if records else f"nothing says what this table is made from. {SILENT}"
        found = Found(records, len(records), (*notes, *more), missing)
        result = self._result(found)
        shown = dict.fromkeys(str(record.fields["table"]) for record in result.items)
        cut = [name for name in names if name not in shown]
        if further := picture.next_questions(table, shown, cut, direction):
            note = self._clean(next_note(further))
            result = replace(result, left_out=(*result.left_out, note))
        return result

    def run_lineage(self, dag_id: str, run_id: str) -> Result:
        """What each step of a run read and wrote, or was to write when it failed."""
        keys = self._backend.lineage_keys(dag_id, run_id)
        opened = Opened(self._events)
        records, notes = of_run(keys.items, run_id, opened)
        lost = _gone(keys, opened)
        missing = None if records else "; ".join(lost) or f"{NO_EVENT_OF_RUN}. {SILENT}"
        return self._result(Found(records, len(records), (*lost, *notes), missing))

    def _events(self, keys: Sequence[EventKey]) -> list[Row]:
        """A value in a run id is hard to recognise in the name of an event, where other characters
        stand in it. The run id itself as the link keeps such a row out, as in every result."""
        rows = self._backend.lineage_events(keys)
        ids = {row.data.run_id for row in rows}
        told = {id_ for id_ in ids if self._clean(id_) != id_}
        return [replace(r, link=r.data.run_id) if r.data.run_id in told else r for r in rows]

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
        """Every row of one file of a recording, clean, and whole but for texts over ``MAX_TEXT``.
        For the recorder, not for a model.

        What is not there, or may not be shown, is a ``LookupError``, so no row is lost in
        silence. An empty table is not an error.
        """
        _one_of("kind", kind, (*TABLES, "manifest_nodes", "lineage", "finding_counts"))
        if kind == "manifest_nodes":
            found = self._backend.manifest()
        elif kind == "finding_counts":
            found = self._backend.findings()
        elif kind == "lineage":
            keys, opened = self._backend.lineage_keys(), Opened(self._events)
            found = Found(opened.get(told(keys.items)))
            if lost := _gone(keys, opened):
                raise LookupError(self._clean("; ".join(lost)))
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
        """Every line of a log, clean, and whole but for one that is too long to show. For the
        recorder, not for a model.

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
            yield LogLine(line.id, line.link, *self._clean_line(line.text))

    def _clean_line(self, raw: str) -> tuple[str | None, str]:
        """The time and the text. Read and cleaned until nothing changes, because a recording
        is read again: a text can be a record itself, or have an escape in two halves."""
        if len(raw) > MAX_RAW_LINE:
            return None, too_long(f"more than {MAX_RAW_LINE:,}")
        time, text = read_line(raw)
        if time and len(time) <= _LONGEST_TIME:
            time = self._clean(time)
        if time and len(time) > _LONGEST_TIME:  # Also when the markers made it longer.
            time = None
        size = len(text)
        for _ in range(_MOST_ROUNDS):
            clean = text if len(text) > MAX_TEXT else self._clean(text)
            if len(clean) > MAX_TEXT:  # Also when the markers made it longer.
                return time, too_long(f"{size:,}")
            text = read_line(clean)[1]
            if text == clean:
                return time, text
        return time, "[removed:value]"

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
        """Clean and without SQL. Either step can take what the other one needs to find a value
        or a statement, so both see the whole text, and what both would show is kept. Until
        nothing changes, because a recording is cleaned when it is written and when it is read."""
        size = len(text)
        for _ in range(_MOST_ROUNDS):
            if len(text) > MAX_TEXT:  # Also when the markers made it longer.
                return f"[a text of {size:,} characters is not shown]"
            clean, cut = self._clean(text), without_sql(text)
            if cut != text:
                both = re.sub(r"\[[a-z:]*\Z", "", commonprefix([clean, self._clean(cut)]))
                clean = self._clean(f"{both}{NOT_SHOWN}")
            if clean == text:
                return text
            text = clean
        return "[removed:value]"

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


def _gone(keys: Found[EventKey], opened: Opened) -> list[str]:
    """The events that are not in the answer, and have to be."""
    gone = f"{opened.gone:,} lineage events went away while they were read, or have another form"
    return [*keys.notes, *([gone] if opened.gone else [])]


def _where(**values: str | None) -> dict[str, tuple[str, ...]]:
    return {name: (value,) for name, value in values.items() if value is not None}


def _old_label(run_id: str) -> str:
    """How the platform wrote a run id into its tables before ODP-54."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id).strip("._")
