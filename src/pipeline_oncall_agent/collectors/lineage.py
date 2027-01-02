"""Where tables come from: the lineage events of the platform, and the dbt manifest for the rest.

A backend gives the name of every event and opens the ones asked for. Which ones to open, and
what they say together, is decided here, so a recording and the live platform answer the same.
"""

import datetime as dt
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from pipeline_oncall_agent.collectors.graph import TABLE_TYPES, distances, table_of
from pipeline_oncall_agent.collectors.items import Record, Row
from pipeline_oncall_agent.evidence import DELIVERY, NOT_A_NAME, LineageEvent, ManifestNode

DIRECTIONS = ("downstream", "upstream")
# More deliveries of one raw dataset are a number: a full rebuild of Bronze names all there are.
_MOST_DELIVERIES = 3
_MOST_NAMES = 5
_MOST_NEXT = 20
_ALL_WAITING = (
    "which tables of the failed silver-scd2 were already written: its event names every table "
    "that was waiting"
)


@dataclass(frozen=True, slots=True)
class EventKey:
    """What the name of an event says, before it is opened."""

    id: str
    dag_id: str
    run: str
    step: str
    attempt: dt.datetime
    number: int  # Its place in the attempt.
    event_type: str
    source_id: str | None
    dataset: str | None

    @property
    def of(self) -> tuple[str, str, str, dt.datetime]:
        """The attempt of a step."""
        return self.dag_id, self.run, self.step, self.attempt


def run_in_key(run_id: str) -> str:
    """How the platform writes a run id into the name of an event. Two ids can look the same."""
    return re.sub(r"[^A-Za-z0-9._-]+", "_", run_id)


def told(keys: Iterable[EventKey]) -> list[EventKey]:
    """Oldest first, without the start of a dataset: it is written together with the end."""
    some = [key for key in keys if key.dataset is None or key.event_type != "START"]
    return sorted(some, key=lambda k: (k.attempt, k.dag_id, k.run, k.step, k.number))


class Opened:
    """The events opened for one answer, and how many were gone by then."""

    def __init__(self, read: Callable[[Sequence[EventKey]], list[Row]]) -> None:
        self._read = read
        self._asked: set[str] = set()
        self.rows: dict[str, Row] = {}

    @property
    def gone(self) -> int:
        return len(self._asked) - len(self.rows)

    def get(self, keys: Iterable[EventKey]) -> list[Row]:
        keys = list(keys)
        if new := [key for key in keys if key.id not in self._asked]:
            self._asked |= {key.id for key in new}
            self.rows |= {row.id: row for row in self._read(new)}
        return [self.rows[key.id] for key in keys if key.id in self.rows]


def _latest(ends: Sequence[EventKey], opened: Opened) -> list[Row]:
    """The newest end, and the last one that wrote when this one failed or had nothing to write:
    a failure may name fewer inputs."""
    rows: list[Row] = []
    for key in reversed(ends):
        if rows and key.event_type == "FAIL":
            continue
        for row in opened.get([key]):
            wrote = key.event_type != "FAIL" and row.data.outputs
            if wrote or not rows:
                rows.append(row)
            if wrote:
                return rows
    return rows


def _current(ends: Sequence[Row]) -> list[Row]:
    """The same for rows that all name the table."""
    good = [end for end in ends[:-1] if end.data.event_type != "FAIL"]
    return [*(good[-1:] if ends[-1].data.event_type == "FAIL" else []), ends[-1]]


def _in_order(name: str) -> list[object]:
    """Version 10 of a delivery comes after version 9."""
    return [int(part) if part.isdigit() else part for part in re.split(r"([0-9]+)", name)]


def _base(name: str) -> str:
    """A raw dataset without the delivery. Any other name has none."""
    return re.sub(f"{DELIVERY}$", "", name)


def writers(keys: Iterable[EventKey], opened: Opened) -> list[Row]:
    """The events that say what each table is made from, oldest first.

    The current ones of each dataset of each step, the landings of what these have read, and a
    later failure of a whole step: a rejected manifest or a stopped landing has no other event."""
    keys = told(keys)
    of: dict[tuple[str | None, str | None], dict[str, list[EventKey]]] = defaultdict(dict)
    ends = [key for key in keys if key.dataset]
    for key in ends:
        of[key.source_id, key.dataset].setdefault(key.step, []).append(key)
    rows = [row for steps in of.values() for one in steps.values() for row in _latest(one, opened)]
    used = {row.id for row in rows}
    landings = {row.data.step for row in rows if _from_files(row.data)}
    wanted: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        # The newest of each run, or a failed one would hide what the table is made from.
        read = sorted(row.data.inputs if row.data.outputs else (), key=_in_order)
        for dataset in {_base(name) for name in read if name != _base(name)}:
            deliveries = [name for name in read if name.startswith(f"{dataset}/")]
            wanted[dataset].update(deliveries[-_MOST_DELIVERIES:])
    for dataset, newest in wanted.items():
        _, source_id, name = dataset.split("/")
        steps = of.get((source_id, name), {})
        for key in reversed([key for step in landings for key in steps.get(step, ())]):
            if not newest:
                break
            for row in opened.get([key]):
                if newest.intersection(row.data.outputs):
                    used.add(row.id)
                    if row.data.event_type == "COMPLETE":
                        newest -= set(row.data.outputs)
    shown = [(key.attempt, opened.rows[key.id]) for key in keys if key.id in used]
    last = {_base(name): attempt for attempt, row in shown for name in row.data.outputs}
    for key in keys:
        if key.dataset is None and key.event_type == "FAIL":
            for row in opened.get([key]):
                names = {_base(name) for name in row.data.outputs}
                if any(name not in last or last[name] < key.attempt for name in names):
                    used.add(row.id)
    return [opened.rows[key.id] for key in keys if key.id in used]


def _from_files(event: LineageEvent) -> bool:
    return any("/" in name for name in event.outputs)


class Picture:
    """What each table reads. The events say it, and the manifest where no event writes a table."""

    def __init__(self, rows: Sequence[Row], nodes: Sequence[Row]) -> None:
        self.events: dict[str, list[Row]] = defaultdict(list)
        for row in rows:
            for name in dict.fromkeys(map(_base, row.data.outputs)):
                if name != NOT_A_NAME:
                    self.events[name].append(row)
        for name, ends in self.events.items():
            if "/" not in name:  # Two steps or DAGs can write the same table.
                self.events[name] = _current(ends)
            else:  # A whole step may have failed for another dataset since this one landed.
                self.events[name] = [row for row in ends if row.data.dataset or row is ends[-1]]
        by_id = {row.data.unique_id: row.data for row in nodes}
        self.nodes: dict[str, list[Row]] = defaultdict(list)
        for row in nodes:
            if row.data.resource_type in TABLE_TYPES and not _no_table(row.data):
                self.nodes[table_of(row.data)].append(row)
        self.reads: dict[str, list[str]] = {}
        for name, rows_ in self.nodes.items():
            parents = [p for row in rows_ for p in _parents(row.data, by_id)]
            self.reads[name] = list(dict.fromkeys(parents))
        for name, ends in self.events.items():
            inputs = [_base(i) for row in ends for i in row.data.inputs if i != NOT_A_NAME]
            if inputs or name not in self.reads:
                self.reads[name] = list(dict.fromkeys(inputs))

    def knows(self, table: str) -> bool:
        return table in self.reads or any(table in names for names in self.reads.values())

    def records(self, table: str, direction: str) -> tuple[list[Record], list[str]]:
        """Nearest first, and what they leave out."""
        found = {table: 0} | distances(self.reads, {table}, direction)
        near = sorted((steps, name) for name, steps in found.items())
        records: dict[str, Record] = {}
        for steps, name in near:
            rows = self.events.get(name, [])[::-1]
            named = any(name != NOT_A_NAME for row in rows for name in row.data.inputs)
            if not rows or (self.reads[name] and not named):  # The manifest knows more.
                rows = [*rows, *self.nodes.get(name, [])]
            for row in rows:
                about = self._about(name, row, found, direction == "downstream")
                fields = {"table": name, "distance": steps, **about}
                if name == table and (columns := self._columns(name)):
                    fields["columns"] = columns
                records.setdefault(row.id, Record(row.id, row.link, fields))
        return list(records.values()), self._notes(table, direction, [name for _, name in near])

    def next_questions(
        self, table: str, shown: Collection[str], cut: Collection[str], way: str
    ) -> list[str]:
        """The tables whose own answer has what was cut from this one: the ones shown that are
        beside it, and what was cut right beside the table asked about."""
        near = {name: self._beside(name, way) for name in (table, *shown)}
        further = [name for name in shown if name != table and near[name].intersection(cut)]
        return [*further, *(name for name in cut if name in near[table])]

    def _beside(self, name: str, way: str) -> set[str]:
        if way == "upstream":
            return set(self.reads.get(name, ()))
        return {reader for reader, parents in self.reads.items() if name in parents}

    def _about(
        self, name: str, row: Row, found: Collection[str], downstream: bool
    ) -> dict[str, object]:
        only = found if downstream else None
        if isinstance(row.data, ManifestNode):
            return {"from": "manifest", "reads": _among(self.reads[name], only)}
        event: LineageEvent = row.data
        fields = event.model_dump(mode="json", include={"event_type", "event_time", "run_id"})
        if event.event_type == "FAIL":
            fields["error_type"] = event.error_type
        if others := [o for o in map(_base, event.outputs) if o != name and o in found]:
            fields["also_writes"] = others
        return {"from": "event", "reads": short(_among(event.inputs, only)), **fields}

    def _columns(self, name: str) -> list[str]:
        return [column for row in self.nodes.get(name, ())[:1] for column in row.data.columns]

    def _notes(self, table: str, direction: str, names: Sequence[str]) -> list[str]:
        notes = ["the columns of the other tables"]
        if direction == "downstream":
            notes.append("what else these tables read")
        silent = [name for name in names if name not in self.events and _is_written(name)]
        unknown = [
            name
            for name in names
            if _is_written(name) and not self.reads.get(name) and not self._is_built(name)
        ]
        if self.events and (built := [name for name in silent if name not in unknown]):
            notes.append(f"{_some(built)}: no event writes them, so they are from the manifest")
        if unknown and (direction == "upstream" or table in unknown):
            unknown = unknown if direction == "upstream" else [table]
            notes.append(f"{_some(unknown)}: what these are made from is not known")
        once = {row.id: row.data for name in names for row in self.events.get(name, ())}
        return notes + event_notes(once.values())

    def _is_built(self, name: str) -> bool:
        return any(row.data.resource_type != "source" for row in self.nodes.get(name, ()))


def _no_table(node: ManifestNode) -> bool:
    """The platform's ephemeral models have this name. What reads one reads what is behind it."""
    return node.resource_type == "model" and node.name.startswith("int_")


def _parents(node: ManifestNode, by_id: Mapping[str, ManifestNode]) -> list[str]:
    found, seen, waiting = [], set(), list(node.depends_on)
    while waiting:
        id_ = waiting.pop(0)
        other = by_id.get(id_)
        if other is None or id_ in seen or other.resource_type not in TABLE_TYPES:
            continue
        seen.add(id_)
        if _no_table(other):
            waiting += other.depends_on
        else:
            found.append(table_of(other))
    return found


def _is_written(name: str) -> bool:
    """Not a file, which is where the chain starts."""
    return not name.startswith("odp-landing/")


def _among(names: Iterable[str], only: Collection[str] | None) -> list[str]:
    return [name for name in names if only is None or _base(name) in only]


def _some(names: Sequence[str], most: int = _MOST_NAMES) -> str:
    more = len(names) - most
    return ", ".join(names[:most]) + (f" and {more:,} more" if more > 0 else "")


def short(names: Iterable[str]) -> list[str]:
    """Many deliveries of one raw dataset as a number, the first and the last."""
    of: dict[str, list[str]] = defaultdict(list)
    for name in names:
        of[_base(name)].append(name)
    shown: list[str] = []
    for base, all_ in of.items():
        if len(all_) > _MOST_DELIVERIES and "/" in base:
            all_.sort(key=_in_order)
            first, last = (name.removeprefix(f"{base}/") for name in (all_[0], all_[-1]))
            shown.append(f"{base}: {len(all_):,} deliveries, {first} to {last}")
        else:
            shown += all_
    return shown


def event_notes(events: Iterable[LineageEvent]) -> list[str]:
    """What the shown events cannot say."""
    events = list(events)
    notes = []
    if odd := sum((*event.inputs, *event.outputs).count(NOT_A_NAME) for event in events):
        notes.append(f"{odd:,} inputs or outputs whose name has an unknown form")
    if any((event.step, event.event_type) == ("silver-scd2", "FAIL") for event in events):
        notes.append(_ALL_WAITING)
    whole = {e.step for e in events if not e.dataset and min(len(e.inputs), len(e.outputs)) > 1}
    if whole:
        notes.append(
            f"which input is for which output in the failed {', '.join(sorted(whole))}: its event "
            "names them for the whole step"
        )
    return notes


def next_note(names: Sequence[str]) -> str:
    return f"the far end. To go on, ask about one of these: {_some(names, _MOST_NEXT)}"


def of_run(keys: Iterable[EventKey], run_id: str, opened: Opened) -> tuple[list[Record], list[str]]:
    """Each attempt of each step of a run, and its failed datasets. Failures first."""
    attempts: dict[object, list[EventKey]] = defaultdict(list)
    for key in reversed(told(keys)):
        attempts[key.of].append(key)
    found: list[tuple[int, Record]] = []
    events: list[LineageEvent] = []
    for ends in attempts.values():
        own = [key for key in ends if key.dataset is None]
        kinds = Counter(key.event_type for key in ends if key.dataset)
        # The start of a step only where it has no end.
        shown = [key for key in own if key.event_type != "START"] or own
        failed = [key for key in reversed(ends) if key.dataset and key.event_type == "FAIL"]
        for row in opened.get([*shown, *failed]):
            event: LineageEvent = row.data
            if event.run_id != run_id:  # Another run with the same name in the key.
                continue
            fields = event.model_dump(mode="json", exclude={"dag_id", "run_id"})
            fields |= {"inputs": short(event.inputs), "outputs": short(event.outputs)}
            if event.dataset is None:
                fields["datasets_complete"] = kinds["COMPLETE"]
            rank = {"FAIL": 0, "START": 1}.get(event.event_type, 2)
            found.append((rank, Record(row.id, row.link, fields)))
            events.append(event)
    notes = event_notes(events)
    if silent := sorted({e.step for e in events if e.event_type == "FAIL" and _names_none(e)}):
        notes.append(
            f"what {', '.join(silent)} read and had written when it failed: its event names no "
            "table"
        )
    if begun := sorted({event.step for event in events if event.event_type == "START"}):
        notes.append(
            f"how {', '.join(begun)} ended: it still runs, was killed, or its events were lost"
        )
    found.sort(key=lambda one: one[0])
    return [record for _, record in found], notes


def _names_none(event: LineageEvent) -> bool:
    return not event.inputs and not event.outputs
