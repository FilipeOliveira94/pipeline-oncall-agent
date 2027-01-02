"""The failures of the stream, on a stand-in with its own clock."""

import datetime as dt
import json
from collections.abc import Callable
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from evals.produce import stream
from evals.produce.files import FaultError
from evals.produce.incident import Incidents, outcome
from evals.produce.stream import STREAM_FAULTS
from evals.produce.stream_lab import CLIENTS, KAFKA, STREAM, TOPICS
from evals.split import Places
from tests.produce_standin import ROW, bucket
from tests.stream_standin import KEPT, PRODUCER, FakeStreamLab
from tests.test_settings_contract import entry, write

PARAMETERS: dict[int, dict[str, Any]] = {
    10: {"hours_down": 2},
    13: {"hours_down": 2},
    19: {"stopped_hours": 2, "signal": "SIGTERM"},
    20: {"stopped_hours": 3, "retention_hours": 2},
}
HOUR_MS = 3_600_000
SAYS = "Kafka keeps events for 2 hours in segments of 10 minutes"


@pytest.fixture
def lab(monkeypatch: pytest.MonkeyPatch) -> FakeStreamLab:
    return fresh_lab(monkeypatch)


def fresh_lab(monkeypatch: pytest.MonkeyPatch) -> FakeStreamLab:
    made = FakeStreamLab()
    monkeypatch.setattr(stream, "_now", made.time)
    monkeypatch.setattr(stream, "_sleep", made.sleep)
    return made


@pytest.fixture
def incidents(tmp_path: Path, lab: FakeStreamLab) -> Incidents:
    places = Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")
    write(places.public, *(entry(n, parameters) for n, parameters in PARAMETERS.items()))
    places.kept_aside.write_text(
        json.dumps({"hashes": {f"INC-06{n:02x}": "0" * 64 for n in range(12)}, "corrections": []})
    )
    return Incidents(bucket(), places, saved=tmp_path / "saved", lab=lab)


def say(incidents: Incidents, action: str, number: int) -> str:
    ok, line = outcome(incidents, action, f"INC-05{number:02x}")
    assert ok == line.partition(": ")[2].startswith("ok")
    assert ROW not in line
    return line.partition(": ")[2]


def note_of(incidents: Incidents) -> dict[str, Any]:
    return json.loads(next(incidents.saved.glob("*/note.json")).read_text())


def started(incidents: Incidents, lab: FakeStreamLab, number: int) -> None:
    """And the next hourly check has run."""
    assert say(incidents, "start", number).startswith("ok")
    lab.sleep(3600)


@pytest.mark.parametrize("number", STREAM_FAULTS)
def test_a_failure_is_absent_then_made_then_found_then_gone(
    incidents: Incidents, lab: FakeStreamLab, number: int
) -> None:
    before, began = lab.state(), lab.time()
    assert "not started" in say(incidents, "check", number)
    assert say(incidents, "start", number) == ("ok" if number != 20 else f"ok, {SAYS}")
    hours = 3 if number == 20 else 2
    assert lab.time() - began >= dt.timedelta(hours=hours, minutes=15)  # It waits for 11:05 first.
    assert lab.state() != before
    lab.sleep(3600)
    assert say(incidents, "check", number) == "ok"
    assert "undo it first" in say(incidents, "start", number)
    note = note_of(incidents)
    assert not {"first", "second"} & set(map(str, note.values()))  # No password.

    assert say(incidents, "undo", number) == "ok"
    assert lab.state() == before
    assert lab.last_progress() > note["made"]
    assert not list(incidents.saved.iterdir())
    lab.sleep(3600)
    assert lab.reports[-1].state == "success"
    with pytest.raises(FaultError):  # The same check, now that the failure is gone.
        stream.confirm(STREAM_FAULTS[number], entry(number, PARAMETERS[number]), lab, note)


@pytest.mark.parametrize("number", STREAM_FAULTS)
def test_a_start_or_an_undo_that_is_killed_can_be_undone(
    incidents: Incidents, lab: FakeStreamLab, number: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At each change. The stand-in then answers nothing, so nothing undoes itself."""
    say(incidents, "start", number)
    in_start = len(lab.changes)
    say(incidents, "undo", number)
    counts = {"start": in_start, "undo": len(lab.changes) - in_start}
    assert min(counts.values()) > 0
    for action, count in counts.items():
        for limit in range(count):
            fresh = fresh_lab(monkeypatch)
            object.__setattr__(incidents, "lab", fresh)
            before = fresh.state()
            if action == "undo":
                say(incidents, "start", number)
            fresh.limit = len(fresh.changes) + limit
            assert say(incidents, action, number) == "failed: ConnectionError"
            fresh.revive()
            assert say(incidents, "undo", number) == "ok"
            assert fresh.state() == before


def spoiled(number: int, lab: FakeStreamLab) -> dict[str, Callable[[], Any]]:
    """What the check has to refuse, each after a good start."""
    last = lab.reports[-1]
    restarted = [f"{STREAM}-1", "23:00"]
    common = {
        "the check has not run since": lambda: lab.reports.__delitem__(slice(1, None)),
        "the check passed": lambda: lab.reports.append(replace(last, state="success", error=None)),
        "only an older check failed": lambda: lab.reports.append(
            replace(last, began="2026-12-31T10:00:00+00:00")
        ),
        "another error": lambda: lab.reports.append(replace(last, error="postgres_login")),
        "it did not log in": lambda: lab.reports.append(replace(last, stored=False)),
        "PostgreSQL restarted": lambda: lab.up.update(postgres=["postgres-1", "23:00"]),
        "Airflow is down": lambda: lab.up.pop(CLIENTS[-1]),
        "another producer": lambda: lab.up.update({PRODUCER: ["new", "09:00"]}),
    }
    down = {
        "it runs again": lambda: lab.start(KAFKA if number == 10 else STREAM),
        "it was down twice": lambda: lab.ended.update(
            {KAFKA if number == 10 else STREAM: ("another time", 143)}
        ),
    }
    own: dict[int, dict[str, Callable[[], Any]]] = {
        10: {**down, "the stream says another": lambda: setattr(lab, "failed", ("2028", "other"))},
        13: {
            "a session is open": lambda: setattr(lab, "open_sessions", 1),
            "Airflow has the old one": lambda: lab.password.update(clients="first"),
            "another error of the stream": lambda: setattr(lab, "failed", ("2028", "other")),
        },
        19: {**down, "the other signal": lambda: lab.ended.update({STREAM: (note_time(lab), 137)})},
        20: {
            "nothing was lost": lambda: setattr(lab, "oldest", min(lab.saved.values()) + 1),
            "the old retention": lambda: lab.kept.update({TOPICS[1]: list(KEPT)}),
            "another stream": lambda: lab.up.update({STREAM: ["new", restarted[1]]}),
        },
    }
    return {**common, **own[number]}


def note_time(lab: FakeStreamLab) -> str:
    return lab.ended[STREAM][0]


@pytest.mark.parametrize("number", STREAM_FAULTS)
def test_the_check_refuses_anything_else_than_the_failure(
    incidents: Incidents, lab: FakeStreamLab, number: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    for what in spoiled(number, lab):
        fresh = fresh_lab(monkeypatch)
        object.__setattr__(incidents, "lab", fresh)
        started(incidents, fresh, number)
        assert say(incidents, "check", number) == "ok"
        spoiled(number, fresh)[what]()
        assert say(incidents, "check", number).startswith("failed: "), what
        incidents.forget()


def test_one_partition_with_a_loss_is_enough_and_one_without_events_is_no_loss(
    lab: FakeStreamLab,
) -> None:
    lab.oldest = lab.sent + 1
    assert not stream._lost(lab)  # The next event is there.
    lab.saved[f"{TOPICS[2]}:0"] -= 1
    assert stream._lost(lab)
    del lab.saved[f"{TOPICS[2]}:0"]
    assert not stream._lost(lab)
    lab.first_offsets = lambda: {"new:0": 50}  # Nothing of it was ever saved.
    assert not stream._lost(lab)


def test_kafka_that_keeps_everything_is_no_loss_however_long_the_stop(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    lab.loses, before = False, lab.state()
    assert "every event" in say(incidents, "start", 20)
    assert lab.state() == before


@pytest.mark.parametrize("number", [10, 13, 20])
def test_another_error_of_the_stream_ends_the_start_early(
    incidents: Incidents, lab: FakeStreamLab, number: int
) -> None:
    before, began = lab.state(), lab.time()
    make = STREAM_FAULTS[number].make

    def other(*given: Any) -> None:
        make(*given)
        lab.error = "spark_catalog"

    undo = STREAM_FAULTS[number].undo

    def mend(*given: Any) -> None:
        lab.error = None
        undo(*given)

    fault = replace(STREAM_FAULTS[number], make=other, undo=mend)
    object.__setattr__(incidents, "faults", {number: fault})
    assert "another error" in say(incidents, "start", number)
    hours = 3.6 if number == 20 else 0.6  # In 20 the stream says something only at its start.
    assert lab.time() - began < dt.timedelta(hours=hours)
    assert lab.state() == before


def at(lab: FakeStreamLab, when: str, act: Callable[[], Any], patch: pytest.MonkeyPatch) -> None:
    """Something happens once, at this time of the stand-in's clock."""
    left = [act]

    def sleep(seconds: float) -> None:
        lab.sleep(seconds)
        if left and f"{lab.time():%H:%M:%S}" >= when:
            left.pop()()

    patch.setattr(stream, "_sleep", sleep)


@pytest.mark.parametrize("number", STREAM_FAULTS)
@pytest.mark.parametrize(
    ("when", "minutes"), [("12:30", 20), ("12:30", 240), ("11:05:10", 240)], ids=str
)
def test_a_pc_that_slept_stops_the_start(
    incidents: Incidents,
    lab: FakeStreamLab,
    number: int,
    when: str,
    minutes: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In the middle, past the end of the hours, and while the error is awaited."""
    at(lab, when, partial(lab.sleep, minutes * 60), monkeypatch)
    before = lab.state()
    assert "asleep" in say(incidents, "start", number)
    assert lab.state() == before


@pytest.mark.parametrize("number", STREAM_FAULTS)
def test_a_failure_that_ends_by_itself_stops_the_start(
    incidents: Incidents, lab: FakeStreamLab, number: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    act = partial(lab.start, KAFKA if number == 10 else STREAM)
    if number == 13:
        act = partial(setattr, lab, "open_sessions", 1)
    at(lab, "12:30", act, monkeypatch)
    before = lab.state()
    assert "did not stay" in say(incidents, "start", number)
    assert lab.state() == before


@pytest.mark.parametrize(
    ("what", "says"),
    [
        (lambda lab: lab.waiting.update(a_dag={"a_run": "running"}), "has not ended"),
        (lambda lab: lab.reports.clear(), "hourly check"),
        (lambda lab: lab.reports.append(replace(lab.reports[0], state="failed")), "hourly check"),
        (lambda lab: setattr(lab, "read_at", lab.time() - dt.timedelta(minutes=9)), "not reading"),
        (lambda lab: setattr(lab, "last_progress", lambda: None), "not reading"),
    ],
)
def test_a_start_on_a_stack_that_is_not_well_is_refused_and_changes_nothing(
    incidents: Incidents, lab: FakeStreamLab, what: Callable[[FakeStreamLab], Any], says: str
) -> None:
    what(lab)
    for number in STREAM_FAULTS:
        assert says in say(incidents, "start", number)
    assert lab.changes == []
    assert not incidents.saved.exists() or not list(incidents.saved.iterdir())


def test_an_older_failure_of_the_same_kind_is_not_this_one(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    lab.failed = ("2026-12-31T10:00:00+00:00", "kafka_unavailable")
    make = STREAM_FAULTS[10].make

    def silent(*given: Any) -> None:
        make(*given)
        lab.up.pop(STREAM)  # It says nothing any more.

    undo = STREAM_FAULTS[10].undo
    fault = replace(
        STREAM_FAULTS[10],
        make=silent,
        undo=lambda lab, note: (undo(lab, note), lab.start(STREAM)),
    )
    object.__setattr__(incidents, "faults", {10: fault})
    assert "another error" in say(incidents, "start", 10)


def test_a_postgres_that_was_created_again_with_the_clients_is_noticed(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    rotate = lab.rotate_database

    def too_much() -> None:
        rotate()
        lab.up["postgres"] = ["postgres-2", "11:06"]

    lab.rotate_database = too_much
    assert "postgres was" in say(incidents, "start", 13)


def test_a_start_killed_right_after_the_retention_changed_can_be_undone(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    before, change = lab.state(), lab.set_retention

    def killed(kept: dict[str, list[int]]) -> None:
        change(kept)
        lab.dead = True

    lab.set_retention = killed
    assert say(incidents, "start", 20) == "failed: ConnectionError"
    lab.set_retention = change
    lab.revive()
    assert lab.state() != before
    assert say(incidents, "undo", 20) == "ok"
    assert lab.state() == before


def test_what_the_drain_read_is_not_the_stream_that_reads_again(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    started(incidents, lab, 20)
    lab.error = "spark_catalog"  # The stream fails again, after a good drain.
    assert "does not read again" in say(incidents, "undo", 20)
    lab.error = None
    assert say(incidents, "undo", 20) == "ok"


def test_the_signal_is_the_one_of_the_entry(incidents: Incidents, lab: FakeStreamLab) -> None:
    write(incidents.places.public, entry(19, {"stopped_hours": 2, "signal": "SIGKILL"}))
    started(incidents, lab, 19)
    assert lab.exit_code(STREAM) == 137
    assert say(incidents, "check", 19) == "ok"
    lab.ended[STREAM] = (lab.ended[STREAM][0], 143)
    assert say(incidents, "check", 19).startswith("failed")


def test_the_check_agrees_with_the_task_that_the_entry_names(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    started(incidents, lab, 10)
    made = entry(10, PARAMETERS[10])
    for task, answer in (
        ("telemetry_bronze_hourly.landing_report", "ok"),
        ("transform_lakehouse.dbt_build", "failed"),
    ):
        write(incidents.places.public, made.model_copy(update={"failing_task": task}))
        assert say(incidents, "check", 10).startswith(answer)


def test_the_retention_is_the_one_of_the_entry_in_all_topics(
    incidents: Incidents, lab: FakeStreamLab
) -> None:
    say(incidents, "start", 20)
    assert lab.kept == {topic: [2 * HOUR_MS, HOUR_MS // 6] for topic in TOPICS}
    assert note_of(incidents)["says"] == SAYS
