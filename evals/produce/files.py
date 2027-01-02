"""Faults in the files and the delivery of a drop: scenarios 1 to 5, 7 and 8.

A fault is a set of new contents for objects of the landing bucket (None: removed).
Its check reads the drops as the platform's landing does, and finds that problem and
no other.
"""

import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import zlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from evals.catalogue import Entry
from evals.settings import CorrectedDrop, ExtraColumn, FewerRecords, File, LateDrop, settings_of

MANIFEST = "_manifest.json"
SUCCESS = "_SUCCESS"
# Hours after the end of the export's day, which is at 03:00 UTC.
RELEASE_HOURS = {"bioguardia_ops": 2, "bioguardia_finance": 6}
DEADLINE_HOURS = 12
REDELIVERY = dt.timedelta(days=3)  # When the simulator releases a version 2.
NOT_COMPLETE = ("", "not complete")

Objects = dict[str, bytes | None]
Row = dict[str, Any]


class FaultError(RuntimeError):
    """The fault cannot be made, or did not take effect. Never holds a value of a file."""


def digest(content: bytes | None) -> str | None:
    return None if content is None else hashlib.sha256(content).hexdigest()


class Store(Protocol):
    def read(self, prefix: str) -> dict[str, bytes]: ...
    def write(self, changes: Objects) -> None:
        """In this order. None removes the object."""


@dataclass(frozen=True, slots=True)
class Fault:
    change: Callable[[Entry, Store], Objects]
    check: Callable[[Entry, Store, dt.datetime], None]


@dataclass(frozen=True, slots=True)
class Drop:
    """One version of one day's export, as it is in the bucket."""

    source: str
    day: dt.date
    version: int
    files: dict[str, bytes]

    @property
    def prefix(self) -> str:
        return f"{_day_prefix(self.source, self.day)}export_version={self.version}/"

    @property
    def complete(self) -> bool:
        return SUCCESS in self.files and MANIFEST in self.files

    @property
    def manifest(self) -> dict[str, Any]:
        return json.loads(self.files[MANIFEST])

    def table(self, name: str) -> dict[str, Any]:
        return next(one for one in self.manifest["tables"] if one["table"] == name)


def _day_prefix(source: str, day: dt.date) -> str:
    return f"{source}/export_date={day.isoformat()}/"


def drops_of(store: Store, source: str, day: dt.date) -> list[Drop]:
    """All versions, complete or not, the oldest first."""
    prefix = _day_prefix(source, day)
    versions: dict[int, dict[str, bytes]] = {}
    for key, content in store.read(prefix).items():
        folder, _, name = key.removeprefix(prefix).partition("/")
        versions.setdefault(int(folder.removeprefix("export_version=")), {})[name] = content
    return [Drop(source, day, number, files) for number, files in sorted(versions.items())]


def _landing_drop(store: Store, table: str, day: dt.date) -> Drop:
    """The drop that the landing reads for this table: the newest complete version."""
    found = []
    for source in RELEASE_HOURS:
        complete = [drop for drop in drops_of(store, source, day) if drop.complete]
        if complete and any(one["table"] == table for one in complete[-1].manifest["tables"]):
            found.append(complete[-1])
    if len(found) != 1:
        raise FaultError("no complete drop of that day has the table of the entry")
    return found[0]


# --- Records -------------------------------------------------------------------------


def _unpack(table: Mapping[str, Any], content: bytes) -> tuple[list[str], list[Row]]:
    text = gzip.decompress(content).decode()
    if table["format"] == "jsonl":
        rows = [json.loads(line) for line in text.split("\n") if line]
        return [column["name"] for column in table["columns"]], rows
    reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
    rows = list(reader)
    return list(reader.fieldnames or ()), rows


def _pack(table: Mapping[str, Any], columns: list[str], rows: list[Row]) -> tuple[bytes, int]:
    out = io.StringIO(newline="")
    if table["format"] == "jsonl":
        for row in rows:
            out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    else:
        writer = csv.DictWriter(out, columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    plain = out.getvalue().encode()
    return gzip.compress(plain, 6, mtime=0), len(plain)


def _rewritten(
    drop: Drop, name: str, columns: list[str], rows: list[Row], version: int, extra: str = ""
) -> Objects:
    """The drop as ``version``, with new records in one table that its manifest agrees with.

    The manifest's number of rows stays. ``_SUCCESS`` comes last, as in the simulator.
    """
    manifest = drop.manifest
    table = next(one for one in manifest["tables"] if one["table"] == name)
    content, plain = _pack(table, columns, rows)
    table["bytes"] = len(content)
    table["uncompressed_bytes"] = plain
    table["sha256"] = hashlib.sha256(content).hexdigest()
    if extra:
        table["columns"].append({"name": extra, "type": "string"})
    new = {table["file"]: content}
    if version != drop.version:
        released = dt.datetime.fromisoformat(manifest["released_at"]) + REDELIVERY
        manifest.update(export_version=version, released_at=released.isoformat())
        new = {**drop.files, **new}
    marker = json.loads(drop.files[SUCCESS])
    for last in (MANIFEST, SUCCESS):
        new.pop(last, None)
    new[MANIFEST] = json.dumps(manifest, indent=2).encode()
    marker.update(export_version=version, manifest_sha256=hashlib.sha256(new[MANIFEST]).hexdigest())
    new[SUCCESS] = json.dumps(marker).encode()
    prefix = Drop(drop.source, drop.day, version, {}).prefix
    return {prefix + file: content for file, content in new.items()}


def problems(drop: Drop, declared: Drop | None = None) -> set[tuple[str, str]]:
    """What the landing would refuse, by table. ``declared``: a drop with the right columns."""
    digest = hashlib.sha256(drop.files.get(MANIFEST, b"")).hexdigest()
    if not drop.complete or json.loads(drop.files[SUCCESS])["manifest_sha256"] != digest:
        return {NOT_COMPLETE}
    found = set()
    for table in drop.manifest["tables"]:
        columns = (declared or drop).table(table["table"])["columns"]
        if problem := _problem(drop.files.get(table["file"]), table, columns):
            found.add((table["table"], problem))
    return found


def _problem(content: bytes | None, table: Mapping[str, Any], declared: list[Any]) -> str | None:
    if content is None:
        return "absent"
    if len(content) != table["bytes"]:
        return "size"
    if hashlib.sha256(content).hexdigest() != table["sha256"]:
        return "checksum"
    try:
        columns, rows = _unpack(table, content)
    except (OSError, EOFError, ValueError, csv.Error, zlib.error):
        return "unreadable"
    if columns != [one["name"] for one in table["columns"]]:
        return "header"
    if table["columns"] != declared:
        return "columns"
    if len(rows) != table["rows"]:
        return "rows"
    if rows and not any(row.get(key) not in (None, "") for row in rows for key in table["key"]):
        return "ids"
    return None


def _expect(found: set[tuple[str, str]], *wanted: tuple[str, str]) -> None:
    if found != set(wanted):
        what = "does not have only the problem of the entry" if wanted else "is not sound"
        raise FaultError(f"a drop {what}")


# --- The faults ----------------------------------------------------------------------


def _settings[T](entry: Entry, kind: type[T]) -> tuple[T, dt.date]:
    settings, day = settings_of(entry), entry.settings.export_date
    if not isinstance(settings, kind) or day is None:
        raise FaultError("the entry has no settings for this fault")
    return settings, day


def _broken_file(problem: str, change: Callable[[Drop, str], Objects]) -> Fault:
    """In the day's own drop. What the simulator planted is only checked."""

    def start(entry: Entry, store: Store) -> Objects:
        settings, day = _settings(entry, File)
        if entry.origin == "planted":
            return {}
        drop = _landing_drop(store, settings.table, day)
        _expect(problems(drop))
        return change(drop, settings.table)

    def check(entry: Entry, store: Store, now: dt.datetime) -> None:
        settings, day = _settings(entry, File)
        drop = _landing_drop(store, settings.table, day)
        _expect(problems(drop), (settings.table, problem))

    return Fault(start, check)


def _truncate(drop: Drop, name: str) -> Objects:
    file = drop.table(name)["file"]
    return {drop.prefix + file: drop.files[file][: len(drop.files[file]) * 3 // 4]}


def _remove(drop: Drop, name: str) -> Objects:
    return {drop.prefix + drop.table(name)["file"]: None}


def _empty_ids(drop: Drop, name: str) -> Objects:
    table = drop.table(name)
    columns, rows = _unpack(table, drop.files[table["file"]])
    empty = dict.fromkeys(table["key"], None if table["format"] == "jsonl" else "")
    return _rewritten(drop, name, columns, [{**row, **empty} for row in rows], drop.version)


def _withhold(entry: Entry, store: Store) -> Objects:
    settings, day = _settings(entry, LateDrop)
    complete = [drop for drop in drops_of(store, settings.source, day) if drop.complete]
    if not complete or problems(complete[-1]):
        raise FaultError("the drop is not complete and sound before the fault")
    return {drop.prefix + SUCCESS: None for drop in reversed(complete)}


def _check_withheld(entry: Entry, store: Store, now: dt.datetime) -> None:
    settings, day = _settings(entry, LateDrop)
    drops = drops_of(store, settings.source, day)
    if not drops or any(drop.complete for drop in drops):
        raise FaultError("the drop is complete, or nothing of it is there")
    end = dt.datetime.combine(day + dt.timedelta(days=1), dt.time(3), dt.UTC)
    late = RELEASE_HOURS[settings.source] + DEADLINE_HOURS + settings.hours_past_the_deadline
    if now < end + dt.timedelta(hours=late):
        raise FaultError("the deadline has not passed by as many hours as the entry says")
    (other,) = RELEASE_HOURS.keys() - {settings.source}
    arrived = [drop for drop in drops_of(store, other, day) if drop.complete]
    if arrived or entry.scenario == 4:  # There the other source has to be complete.
        _expect(problems(arrived[-1]) if arrived else {NOT_COMPLETE})


def _correction(problem: str, change: Callable[[Drop, Any], Objects]) -> Fault:
    """A version 2 of an earlier day that the landing refuses."""

    def start(entry: Entry, store: Store) -> Objects:
        settings, day = _settings(entry, CorrectedDrop)
        first = _landing_drop(store, settings.table, settings.corrected_date)
        if len(drops_of(store, first.source, settings.corrected_date)) != 1:
            raise FaultError("the corrected day has a second version already")
        _expect(problems(first))
        _expect(problems(_landing_drop(store, settings.table, day)))
        return change(first, settings)

    def check(entry: Entry, store: Store, now: dt.datetime) -> None:
        settings, day = _settings(entry, CorrectedDrop)
        source = _landing_drop(store, settings.table, settings.corrected_date).source
        drops = drops_of(store, source, settings.corrected_date)
        if [drop.version for drop in drops] != [1, 2]:
            raise FaultError("the corrected day does not have a version 1 and a version 2")
        first, second = drops
        _expect(problems(first))
        _expect(problems(second, declared=first), (settings.table, problem))
        if dt.datetime.fromisoformat(second.manifest["released_at"]) > now:
            raise FaultError("version 2 is not released yet")
        _expect(problems(_landing_drop(store, settings.table, day)))

    return Fault(start, check)


def _with_column(drop: Drop, settings: ExtraColumn) -> Objects:
    table, name = drop.table(settings.table), settings.extra_column
    columns, rows = _unpack(table, drop.files[table["file"]])
    if name in columns:
        raise FaultError("the table has that column already")
    more = [{**row, name: "N"} for row in rows]
    return _rewritten(drop, settings.table, [*columns, name], more, 2, extra=name)


def _with_fewer(drop: Drop, settings: FewerRecords) -> Objects:
    table = drop.table(settings.table)
    columns, rows = _unpack(table, drop.files[table["file"]])
    if settings.records_missing >= len(rows):
        raise FaultError("the table does not have that many records")
    return _rewritten(drop, settings.table, columns, rows[: -settings.records_missing], 2)


FAULTS: dict[int, Fault] = {
    1: _broken_file("size", _truncate),
    2: _broken_file("absent", _remove),
    3: Fault(_withhold, _check_withheld),
    4: Fault(_withhold, _check_withheld),
    5: _correction("columns", _with_column),
    7: _correction("rows", _with_fewer),
    8: _broken_file("ids", _empty_ids),
}


def _no_change(entry: Entry, store: Store) -> Objects:
    _stack_answers(entry, store)
    return {}


def _stack_answers(entry: Entry, store: Store, now: dt.datetime | None = None) -> None:
    store.read("none/")  # No object has this name.


# For a healthy run. Without it, a kept-aside one would always print "failed", which tells
# that it is healthy. It fails when the stack is down, as the others do, but not for a date
# or a drop, which the entry may not have.
NO_FAULT = Fault(_no_change, _stack_answers)
