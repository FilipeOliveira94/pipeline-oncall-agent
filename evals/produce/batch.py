"""Failures in the batch steps: scenarios 6, 9 and 14 to 18.

Most of them happen between two tasks of one run. Airflow gives a paused DAG no new
task, so ``start`` pauses it while the task before the failure runs, makes the change
when that task has ended, and lets the run go on. A note says what to put back.
"""

import datetime as dt
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from evals.catalogue import Entry
from evals.produce.files import FaultError, Objects, digest
from evals.produce.lab import Lab, StatementEnded
from evals.produce.stream_lab import HOURLY, REPORT
from evals.settings import (
    BronzeCheck,
    LandingOutage,
    ModelChange,
    OpenCheck,
    Rotation,
    SilverCheck,
    TypeChange,
    settings_of,
)

REFRESH = "transform_lakehouse"
BEFORE_BUILD = ("silver_checks", "stage_quarantine")  # After these, dbt is the next in Trino.
TRIES = 3  # Of a task that writes. A check has one.
STORE = "minio"
HOLD_SECONDS = 90 * 60  # The longest wait for the step before the failure.
SETTLE_SECONDS = 120  # For a log, a login or a service.
# The types of a contract, as Trino names them.
TRINO = {"integer": "bigint", "number": "double", "string": "varchar", "json": "varchar"}
LIMITS = ("type", "precision", "scale", "minimum", "maximum", "references")

Note = dict[str, Any]
Keep = Callable[[Note], None]
_sleep = time.sleep
_clock = time.monotonic


@dataclass(frozen=True, slots=True)
class StepFault:
    # Whether the run ended the way the scenario says.
    ended: Callable[[Entry, Lab, str, Note], None]
    # Whether the failure is in place, whatever the run did. The files are compared anyway.
    in_place: Callable[[Entry, Lab, Note], None] = lambda entry, lab, note: None
    # The DAG and the task that has to end first. None: the failure is made between two runs.
    after: Callable[[Entry], tuple[str, str]] | None = None
    # New contents for files of the stack's own copy of the platform.
    files: Callable[[Entry, Lab], Objects] = lambda entry, lab: {}
    make: Callable[[Entry, Lab, Note, Keep], None] = lambda entry, lab, note, keep: None
    undo: Callable[[Lab, Note], None] = lambda lab, note: None


# --- The course of every failure -----------------------------------------------------


def prepare(fault: StepFault, entry: Entry, lab: Lab) -> tuple[Note, Objects]:
    """What it will change, and the note for the undo. Changes nothing."""
    note: Note = {"scenario": entry.scenario, "since": dt.datetime.now(dt.UTC).isoformat()}
    if fault.after:
        dag, task = fault.after(entry)
        runs = lab.unfinished(dag)
        if not lab.is_paused(dag) or list(runs.values()) != ["queued"]:
            raise FaultError("the DAG has to be paused, with one run that waits and no other")
        note |= {"dag": dag, "run": next(iter(runs)), "task": task}
    elif lab.unfinished(REFRESH):
        raise FaultError("a refresh has not ended, and it would use the change")
    changes = fault.files(entry, lab)
    note["files"] = {path: digest(content) for path, content in changes.items()}
    note["before"] = {path: lab.files.read(path)[path].decode() for path in changes}
    return note, changes


def carry_out(
    fault: StepFault, entry: Entry, lab: Lab, note: Note, changes: Objects, keep: Keep
) -> None:
    if fault.after:
        _hold(lab, note)
    if changes:
        lab.files.write(changes)
    fault.make(entry, lab, note, keep)
    _in_place(fault, entry, lab, note)
    if fault.after:
        _nothing_followed(lab, note)
        lab.set_paused(note["dag"], False)


def confirm(fault: StepFault, entry: Entry, lab: Lab, note: Note) -> None:
    """The failure is in place, and the run ended the way the scenario says."""
    _in_place(fault, entry, lab, note)
    run = note.get("run") or next(iter(lab.runs_since(REFRESH, note["since"])[-1:]), None)
    if run is None:
        raise FaultError("no build has used the change yet")
    if lab.run_state(note.get("dag", REFRESH), run) not in ("success", "failed"):
        raise FaultError("the failure is in place, and its run has not ended")
    fault.ended(entry, lab, run, note)


def put_back(fault: StepFault, lab: Lab, note: Note) -> None:
    """Can be repeated: an undo that was killed starts again from the same note."""
    fault.undo(lab, note)
    if "dag" in note:
        lab.set_paused(note["dag"], True)


def _in_place(fault: StepFault, entry: Entry, lab: Lab, note: Note) -> None:
    for path, known in note["files"].items():
        if digest(lab.files.read(path).get(path)) != known:
            raise FaultError("a file is not as the start left it")
    fault.in_place(entry, lab, note)


def _hold(lab: Lab, note: Note) -> None:
    """Let the run go on until the task has ended, and no further."""
    dag, run, task = note["dag"], note["run"], note["task"]
    lab.set_paused(dag, False)
    end = _clock() + HOLD_SECONDS
    held, state = lab.pause_during(dag, run, task)
    while not held:
        if state in ("success", "skipped", "failed", "upstream_failed"):
            raise FaultError("the task before the failure has ended already")
        if _clock() > end:
            raise FaultError("the task before the failure did not start in time")
        _sleep(0.3)
        held, state = lab.pause_during(dag, run, task)
    while state in ("queued", "running"):
        if _clock() > end:
            raise FaultError("the task before the failure did not end in time")
        _sleep(0.5)
        state = lab.tasks(dag, run)[task].state
    if state not in ("success", "skipped"):
        raise FaultError("the task before the failure did not end well")
    _nothing_followed(lab, note)


def _nothing_followed(lab: Lab, note: Note) -> None:
    tasks = lab.tasks(note["dag"], note["run"])
    last = tasks[note["task"]].end
    if last is None or any(one.queued and one.queued > last for one in tasks.values()):
        raise FaultError("the next task has started already")


def _wait_until(true: Callable[[], bool], otherwise: str) -> None:
    end = _clock() + SETTLE_SECONDS
    while not true():
        if _clock() > end:
            raise FaultError(otherwise)
        _sleep(1)


def task_of(entry: Entry) -> str | None:
    """The task that fails in this scenario, where the check looks at it."""
    if entry.scenario == 9:
        return f"{_landing(entry)[0]}.land_drop"
    if entry.scenario in (17, 18):
        return f"{REFRESH}.{_settings(entry, OpenCheck).layer}_checks"
    if entry.scenario in (10, 13, 19, 20):
        return f"{HOURLY}.{REPORT}"
    return f"{REFRESH}.dbt_build" if entry.scenario in (6, 14, 16) else None


def names_the_task(entry: Entry) -> bool:
    task = task_of(entry)
    if task is None and entry.scenario != 15:  # In 15 nothing may fail.
        return True
    return entry.failing_task in (None, task)


def _ended_as(entry: Entry, right: bool) -> None:
    if not right:
        raise FaultError("the run did not end the way the entry says")
    if not names_the_task(entry):
        raise FaultError("the entry names another task than the one that failed")


def _failed(entry: Entry, lab: Lab, run: str, error: str, says: str = "") -> None:
    """Only the step of the scenario's task failed, each time with this error."""
    step = (task_of(entry) or "").removeprefix(f"{REFRESH}.").replace("_", "-")
    failed = [one for one in lab.steps(run) if one.status == "failed"]
    right = lab.run_state(REFRESH, run) == "failed" and {one.step for one in failed} == {step}
    right = right and {one.error for one in failed} == {error}
    right = right and all(re.search(says, one.message or "") for one in failed)
    _ended_as(entry, right)


def _settings[T](entry: Entry, kind: type[T]) -> T:
    settings = settings_of(entry)
    if not isinstance(settings, kind):
        raise FaultError("the entry has no settings for this fault")
    return settings


def _after(task: str) -> Callable[[Entry], tuple[str, str]]:
    return lambda entry: (REFRESH, task)


# --- 6: a contract and a mart declare a type that the data does not have ---------------


def _source_of(lab: Lab, table: str) -> str:
    found = [
        path.split("/")[2]
        for path in lab.files.read("config/contracts/bioguardia_")
        if path.endswith(f"/{table}.yaml")
    ]
    if len(found) != 1:
        raise FaultError("the platform has no such table")
    return found[0]


def _in_trino(contract_type: str) -> str:
    return TRINO.get(contract_type, contract_type)


def _other_type(entry: Entry, lab: Lab) -> Objects:
    settings = _settings(entry, TypeChange)
    contract = f"config/contracts/{_source_of(lab, settings.table)}/{settings.table}.yaml"
    mart = f"dbt/models/{settings.schema_}/schema.yml"
    text = lab.files.read(contract)[contract].decode()
    declared = lab.files.read(mart).get(mart, b"").decode()
    new = _in_trino(settings.new_type)
    declared, old = _with_declared(declared, settings, new)
    column = settings.model_column or settings.column
    built = lab.column_type(f"{settings.schema_}.{settings.model}", column)
    # The test passes when the mart's own type begins with the declared one. Without a mart
    # yet, only the old declaration says what that type will be: `decimal` leaves it open.
    if built.startswith(new) if built else (new.startswith(old) or old.startswith(new)):
        raise FaultError("the type test would not fail with that type")
    changed = _with_type(text, settings.column, settings.new_type)
    return {contract: changed.encode(), mart: declared.encode()}


def _with_type(contract: str, column: str, new: str) -> str:
    """The field with the new type, and without the limits of the old one."""
    before, name, rest = contract.partition(f"\n  - name: {column}\n")
    if not name:
        raise FaultError("the platform has no such column")
    own = re.match(r"(?: {4}.*\n?)*", rest)
    field = own[0] if own else ""
    kept = re.sub(rf"(?m)^ {{4}}(?:{'|'.join(LIMITS)}):.*\n(?: {{5,}}.*\n)*", "", field)
    kind, *size = re.findall(r"\w+", new)
    lines = [f"    type: {kind}\n"]
    lines += [
        f"    {key}: {value}\n" for key, value in zip(("precision", "scale"), size, strict=False)
    ]
    return before + name + "".join(lines) + kept + rest[len(field) :]


def _with_declared(schema: str, settings: TypeChange, new: str) -> tuple[str, str]:
    """The schema file with the new type in the mart's type test, and the old type."""
    column = settings.model_column or settings.column
    mart = re.search(rf"(?m)^- name: {settings.model}\n(?:[ #].*\n?|\n)*", schema)
    test = mart and re.search(r"- column_types:\n(?: {6,}.*\n?)*", mart[0])
    line = test and re.search(rf"(?m)^ {{10}}{column}: (.+)$", test[0])
    if not mart or not test or not line:
        raise FaultError("the mart's type test has no such column")
    start = mart.start() + test.start()
    return schema[: start + line.start(1)] + new + schema[start + line.end(1) :], line[1]


def _type_in_place(entry: Entry, lab: Lab, note: Note) -> None:
    settings = _settings(entry, TypeChange)
    source = _source_of(lab, settings.table)
    if lab.contract_type(source, settings.table, settings.column) != settings.new_type:
        raise FaultError("the platform does not read the new type in the contract")
    stored = lab.column_type(f"silver.{source}__{settings.table}", settings.column)
    if stored is None or stored.startswith(_in_trino(settings.new_type)):
        raise FaultError("the Silver column has the new type, or is not there")


def _type_ended(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    settings = _settings(entry, TypeChange)
    _failed(entry, lab, run, "dbt_test_failed")
    if lab.failed_tests(run) != [("column_types", [f"{settings.schema_}.{settings.model}"])]:
        raise FaultError("another test failed than the type test of the mart")


# --- 9: the object store stops before the landing -------------------------------------


def _landing(entry: Entry) -> tuple[str, str]:
    return f"ingest_{_settings(entry, LandingOutage).source}", "wait_for_drop"


def _stop_store(entry: Entry, lab: Lab, note: Note, keep: Keep) -> None:
    # Later it could not be saved, and the evidence would miss a log that a real outage has.
    saved = "the log of the task before the failure was not saved"
    _wait_until(lambda: lab.log_is_saved(note["dag"], note["run"], note["task"]), saved)
    keep(note | {"stops": True})
    lab.stop(STORE)
    note |= {"stops": True, "down": lab.stopped_at(STORE)}
    keep(note)


def _store_is_down(entry: Entry, lab: Lab, note: Note) -> None:
    down = lab.stopped_at(STORE)
    if down is None or down != note.get("down"):
        raise FaultError("the object store did not stay down")


def _start_store(lab: Lab, note: Note) -> None:
    if "stops" in note:
        lab.start(STORE)


def _landing_ended(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    dag, _, task = (task_of(entry) or "").partition(".")
    land = lab.tasks(dag, run)[task]
    right = lab.run_state(dag, run) == "failed" and (land.state, land.tries) == ("failed", TRIES)
    _ended_as(entry, right)


# --- 14: Trino has a new password and its clients have the old one --------------------


def _before_rotation(entry: Entry) -> tuple[str, str]:
    dag, _, task = _settings(entry, Rotation).rotated_after_task.partition(".")
    if dag != REFRESH or task not in BEFORE_BUILD:
        raise FaultError("the password has to change right before the Gold build")
    return dag, task


def _rotate(entry: Entry, lab: Lab, note: Note, keep: Keep) -> None:
    note["rotated"] = True
    keep(note)
    lab.rotate()
    _wait_until(lambda: not lab.logs_in(), "the old password is still accepted")


def _login_refused(entry: Entry, lab: Lab, note: Note) -> None:
    if lab.logs_in():
        raise FaultError("the old password is still accepted")


def _login_ended(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    _failed(entry, lab, run, "trino_login")


def _hand_out(lab: Lab, note: Note) -> None:
    if "rotated" in note:
        lab.hand_out_login()
        _wait_until(lab.logs_in, "the new password is not accepted")


# --- 15 and 16: the SQL of a mart changes ---------------------------------------------


def _sql(entry: Entry) -> str:
    settings = _settings(entry, ModelChange)
    return f"dbt/models/{settings.schema_}/{settings.model}.sql"


def _other_sql(entry: Entry, lab: Lab) -> Objects:
    settings, path = _settings(entry, ModelChange), _sql(entry)
    text = lab.files.read(path).get(path)
    if text is None:
        raise FaultError("the platform has no such model")
    old, new = (part.encode() for part in settings.change.split(" => "))
    if text.count(old) != 1:
        raise FaultError("the model does not have the old text exactly once")
    if lab.good_builds(settings.schema_, settings.model) < settings.good_builds_before:
        raise FaultError("the mart does not have as many good builds as the entry says")
    return {path: text.replace(old, new)}


def _lost_rows(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    """Fewer rows than the old SQL gives now: a new day can add more than the change drops."""
    settings, path = _settings(entry, ModelChange), _sql(entry)
    _ended_as(entry, lab.run_state(REFRESH, run) == "success")
    if not lab.good_builds(settings.schema_, settings.model, run):
        raise FaultError("no build has used the change yet")
    if lab.gold_waits():
        raise FaultError("Gold still has to build newer data, so the rows cannot be compared")
    if lab.ran_since("dbt-reconcile", note["since"]):
        raise FaultError("the weekly comparison ran, and it would show the change")
    before = note["before"][path].encode()
    if lab.count(f"{settings.schema_}.{settings.model}") >= lab.rows_of_sql(path, before):
        raise FaultError("the mart has as many rows as without the change")


def _test_failed(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    settings = _settings(entry, ModelChange)
    _failed(entry, lab, run, "dbt_test_failed")
    tests = lab.failed_tests(run)
    if not tests or any(f"{settings.schema_}.{settings.model}" not in read for _, read in tests):
        raise FaultError("a test failed that does not read the mart")


# --- 17 and 18: rows change between a layer and its check -----------------------------


def _change_rows(entry: Entry, lab: Lab, note: Note, keep: Keep) -> None:
    settings, day = _settings(entry, OpenCheck), entry.settings.export_date
    bronze = isinstance(settings, BronzeCheck)
    number = settings.rows_removed if bronze else settings.rows_repeated
    table = f"{settings.layer}.{_source_of(lab, settings.table)}__{settings.table}"
    execution = lab.newest_execution(table, str(day))
    if execution is None or lab.count(table, execution) < number:
        raise FaultError("the day has fewer rows than the entry says")
    expected, rows = _expected(lab, table), lab.count(table)
    if bronze and rows != expected:
        raise FaultError("the table does not have the expected number of rows before the change")
    note |= {
        "table": table,
        "execution": execution,
        "rows": rows - number if bronze else rows + number,
        "snapshot": lab.snapshot(table)[0],
    }
    keep(note)
    failure = None
    try:
        (lab.remove_last if bronze else lab.repeat_first)(table, execution, number)
    except StatementEnded as error:
        failure = error
    note["changed"] = lab.snapshot(table)[0]
    keep(note)
    if failure:
        raise failure


def _expected(lab: Lab, table: str) -> int | None:
    if (rows := lab.expected_rows(table)) is None:
        raise FaultError("the table's check is not open")
    return rows


def _rows_changed(entry: Entry, lab: Lab, note: Note) -> None:
    settings, table = _settings(entry, OpenCheck), note["table"]
    _expected(lab, table)
    right = lab.count(table) == note["rows"]
    if isinstance(settings, SilverCheck):
        right = right and lab.repeated(table, note["execution"]) == settings.rows_repeated
    if not right:
        raise FaultError("the table does not have the number of rows of the entry")


def _roll_back(lab: Lab, note: Note) -> None:
    if "snapshot" not in note:
        return
    current, parent = lab.snapshot(note["table"])
    if current == note["snapshot"]:
        # A killed start does not stop its statement, which could still end after this undo.
        if "changed" not in note:
            raise FaultError("the change may still arrive; take the stack down instead")
        return
    if parent != note["snapshot"] or current != note.get("changed", current):
        raise FaultError("the table was written since; take the stack down instead")
    lab.roll_back(note["table"], note["snapshot"])
    if lab.snapshot(note["table"])[0] != note["snapshot"]:
        raise FaultError("the table is not as it was before")


def _check_ended(entry: Entry, lab: Lab, run: str, note: Note) -> None:
    settings = _settings(entry, OpenCheck)
    name = rf"{_source_of(lab, settings.table)}\.{settings.table}"
    says = rf"{settings.layer} checks failed for {name}(?![\w,])"
    _failed(entry, lab, run, "check_failed", says)


STEP_FAULTS: dict[int, StepFault] = {
    6: StepFault(_type_ended, _type_in_place, _after("silver_checks"), _other_type),
    9: StepFault(_landing_ended, _store_is_down, _landing, make=_stop_store, undo=_start_store),
    14: StepFault(_login_ended, _login_refused, _before_rotation, make=_rotate, undo=_hand_out),
    15: StepFault(_lost_rows, files=_other_sql),
    16: StepFault(_test_failed, files=_other_sql),
    17: StepFault(
        _check_ended, _rows_changed, _after("bronze"), make=_change_rows, undo=_roll_back
    ),
    18: StepFault(
        _check_ended, _rows_changed, _after("silver_scd2"), make=_change_rows, undo=_roll_back
    ),
}
