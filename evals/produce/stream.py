"""Failures of the event stream and its hourly check: scenarios 10, 13, 19 and 20.

They last for hours of real time, and ``start`` returns when those have passed. The
failure has to show in the log of the stream within minutes, so that a start that did
not work ends then and not after hours. A note says what to put back.
"""

import datetime as dt
import time
from collections.abc import Callable
from dataclasses import dataclass

from evals.catalogue import Entry
from evals.produce.batch import Keep, Note, _ended_as, _settings
from evals.produce.files import FaultError, Objects
from evals.produce.stream_lab import CLIENTS, KAFKA, STREAM, StreamLab
from evals.settings import LongStop, Outage, Stop

HOUR = 3600
# A failure of one hour that starts between these minutes has a failed hourly check in it.
MINUTES = range(5, 40)
QUIET_SECONDS = 2 * 3600  # For those minutes, without a run of a DAG.
FRESH_SECONDS = 300  # The stream reads every 2 minutes.
SETTLE_SECONDS = 600  # For its error to reach the log, over a few of its restarts.
RESUME_SECONDS = 1800  # For it to read again. It can have hours to catch up on.
LOOK_SECONDS = 60
ASLEEP_SECONDS = 600
ENDED_WITH = {"SIGTERM": 143, "SIGKILL": 137}
OWN_RESTARTS = (STREAM, "bioguardia-telemetry")  # Docker starts these again when they fail.

_sleep = time.sleep


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _nothing(entry: Entry, lab: StreamLab, note: Note) -> None:
    pass


@dataclass(frozen=True, slots=True)
class StreamFault:
    hours: Callable[[Entry], int]
    make: Callable[[Entry, StreamLab, Note, Keep], None]
    # Cheap, because it is asked every minute while the hours pass.
    stays: Callable[[StreamLab, Note], bool]
    undo: Callable[[StreamLab, Note], None]
    error: str | None = None  # Of the stream. None: it is stopped and says nothing.
    stopped: str | None = None  # The service that is down.
    in_place: Callable[[Entry, StreamLab, Note], None] = _nothing
    # After the hours. The stream's error is then expected from here on.
    then: Callable[[Entry, StreamLab, Note, Keep], None] | None = None


# --- The course of every failure -----------------------------------------------------


def prepare(fault: StreamFault, entry: Entry, lab: StreamLab) -> tuple[Note, Objects]:
    """The note for the undo. Changes nothing."""
    fault.hours(entry)
    _ready(lab)
    return {"scenario": entry.scenario}, {}


def carry_out(
    fault: StreamFault, entry: Entry, lab: StreamLab, note: Note, changes: Objects, keep: Keep
) -> str | None:
    # The full hour can pass first, and its check then starts other runs.
    quiet = lambda: _now().minute in MINUTES and not lab.any_unfinished()  # noqa: E731
    _wait_until(quiet, QUIET_SECONDS, "a run of a DAG has not ended")
    _ready(lab)
    note |= {"made": _now().isoformat(), "running": lab.running()}
    keep(note)
    fault.make(entry, lab, note, keep)
    made = _now()
    note["made"] = made.isoformat()
    keep(note)
    if not fault.then:
        _wait_for_error(fault, lab, note)
    _hold(fault, lab, note, made + dt.timedelta(seconds=fault.hours(entry) * HOUR))
    if fault.then:
        fault.then(entry, lab, note, keep)
        _wait_for_error(fault, lab, note)
    note["passed"] = True
    keep(note)
    _in_place(fault, entry, lab, note)
    return note.get("says")


def confirm(fault: StreamFault, entry: Entry, lab: StreamLab, note: Note) -> None:
    """The failure is in place, and the hourly check failed the way the scenario says."""
    if "passed" not in note:
        raise FaultError("the start did not finish")
    _in_place(fault, entry, lab, note)
    found = lab.report()
    if found is None or _time(found.began) < _time(note["made"]):
        raise FaultError("the hourly check has not run since")
    right = (found.state, found.tries, found.error) == ("failed", 1, "stream_stale")
    # A stored offset proves that the check itself logged in and read.
    _ended_as(entry, right and found.stored)


def put_back(fault: StreamFault, lab: StreamLab, note: Note) -> None:
    """Can be repeated. Ends when the stream has read, not when Docker says healthy:
    that can be true from before.
    """
    if "made" not in note:
        return
    fault.undo(lab, note)
    since = _now()  # Not earlier: a drain writes progress too.
    _wait_until(lambda: _read_since(lab, since), RESUME_SECONDS, "the stream does not read again")


def _read_since(lab: StreamLab, since: dt.datetime) -> bool:
    last = lab.last_progress()
    return last is not None and _time(last) > since


def _ready(lab: StreamLab) -> None:
    if lab.any_unfinished():
        raise FaultError("a run of a DAG has not ended")
    if not _read_since(lab, _now() - dt.timedelta(seconds=FRESH_SECONDS)):
        raise FaultError("the stream is not reading")
    found = lab.report()
    if found is None or found.state != "success":
        raise FaultError("the newest hourly check did not succeed")


def _hold(fault: StreamFault, lab: StreamLab, note: Note, end: dt.datetime) -> None:
    while (now := _now()) < end:
        if not fault.stays(lab, note):
            raise FaultError("the failure did not stay")
        _sleep(min(LOOK_SECONDS, (end - now).total_seconds()))
        _refuse_sleep(now)
    _refuse_sleep(end)  # It can also have slept before this, while the error was awaited.


def _refuse_sleep(since: dt.datetime) -> None:
    if (_now() - since).total_seconds() > ASLEEP_SECONDS:
        raise FaultError("the PC was asleep, so the hours are not the ones of the entry")


def _wait_for_error(fault: StreamFault, lab: StreamLab, note: Note) -> None:
    if fault.error:
        _wait_until(
            lambda: _newest_error(lab, note) == fault.error,
            SETTLE_SECONDS,
            "the stream has another error, or none",
        )


def _newest_error(lab: StreamLab, note: Note) -> str | None:
    found = lab.failure()
    return found[1] if found and _time(found[0]) > _time(note["made"]) else None


def _in_place(fault: StreamFault, entry: Entry, lab: StreamLab, note: Note) -> None:
    if not fault.stays(lab, note):
        raise FaultError("the failure did not stay")
    fault.in_place(entry, lab, note)
    if fault.error and _newest_error(lab, note) != fault.error:
        raise FaultError("the stream has another error, or none")
    _others_untouched(fault, lab, note)


def _others_untouched(fault: StreamFault, lab: StreamLab, note: Note) -> None:
    """Every other service is the same container, and did not stop."""
    running = lab.running()
    for service, (container, start) in note["running"].items():
        if service != fault.stopped:
            now = running.get(service, [None, None])
            if now[0] != container or (service not in OWN_RESTARTS and now[1] != start):
                raise FaultError(f"{service} was stopped or started too")


def _wait_until(true: Callable[[], bool], seconds: int, otherwise: str) -> None:
    end = _now() + dt.timedelta(seconds=seconds)
    while not true():
        if _now() > end:
            raise FaultError(otherwise)
        _sleep(10)


def _time(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text)


# --- 10 and 19: one service is down ----------------------------------------------------


def _stop_kafka(entry: Entry, lab: StreamLab, note: Note, keep: Keep) -> None:
    lab.stop(KAFKA)
    note["down"] = lab.stopped_at(KAFKA)


def _stop_stream(entry: Entry, lab: StreamLab, note: Note, keep: Keep) -> None:
    signal = _settings(entry, Stop).signal
    (lab.stop if signal == "SIGTERM" else lab.kill)(STREAM)
    note["down"] = lab.stopped_at(STREAM)


def _is_down(service: str) -> Callable[[StreamLab, Note], bool]:
    return lambda lab, note: (down := lab.stopped_at(service)) is not None and down == note["down"]


def _by_signal(entry: Entry, lab: StreamLab, note: Note) -> None:
    if lab.exit_code(STREAM) != ENDED_WITH[_settings(entry, Stop).signal]:
        raise FaultError("the stream did not end with the signal of the entry")


# --- 13: the stream has the old password ------------------------------------------------


def _rotate(entry: Entry, lab: StreamLab, note: Note, keep: Keep) -> None:
    lab.rotate_database()
    lab.close_sessions(STREAM)  # An open one goes on after the change.
    # These were created again, and no other.
    now = lab.running()
    note["running"] |= {name: now.get(name) for name in CLIENTS}


def _has_no_session(lab: StreamLab, note: Note) -> bool:
    return lab.sessions(STREAM) == 0


def _others_log_in(entry: Entry, lab: StreamLab, note: Note) -> None:
    if not lab.clients_log_in():
        raise FaultError("Airflow and Trino have the old password too")


# --- 20: Kafka deletes events before the stream reads them -------------------------------


def _shorten(entry: Entry, lab: StreamLab, note: Note, keep: Keep) -> None:
    note["kept"] = lab.retention()
    keep(note)
    # Kafka deletes whole segments. With the platform's segments of an hour, a stop that is
    # one hour longer than the retention could lose nothing.
    kept = [_settings(entry, LongStop).retention_hours * HOUR * 1000, HOUR * 1000 // 6]
    lab.set_retention(dict.fromkeys(note["kept"], kept))
    note["short"] = lab.retention()
    if any(one != kept for one in note["short"].values()):
        raise FaultError("Kafka did not take the retention")
    hours, minutes = kept[0] / 3_600_000, kept[1] / 60_000
    note["says"] = f"Kafka keeps events for {hours:g} hours in segments of {minutes:g} minutes"
    keep(note)
    lab.stop(STREAM)
    note["down"] = lab.stopped_at(STREAM)


def _start_late(entry: Entry, lab: StreamLab, note: Note, keep: Keep) -> None:
    if not _lost(lab):
        raise FaultError("Kafka still has every event that the stream did not read")
    note["down"] = None
    keep(note)
    lab.start_unhealthy(STREAM)


def _lost(lab: StreamLab) -> bool:
    """Whether events are gone that are not in Bronze. Of a partition without any, nobody knows."""
    first, saved = lab.first_offsets(), lab.saved_offsets()
    return any(first[name] > saved[name] + 1 for name in first.keys() & saved.keys())


def _down_or_started(lab: StreamLab, note: Note) -> bool:
    return note["down"] is None or _is_down(STREAM)(lab, note)


def _events_lost(entry: Entry, lab: StreamLab, note: Note) -> None:
    if lab.retention() != note["short"]:
        raise FaultError("Kafka has another retention than the entry")
    if not _lost(lab):
        raise FaultError("Kafka still has every event that the stream did not read")


def _accept_loss(lab: StreamLab, note: Note) -> None:
    """The platform's own steps. The old retention first, so that nothing more is deleted."""
    lab.stop(STREAM)
    if "kept" in note:
        lab.set_retention(note["kept"])
    lab.drain()
    lab.start_unhealthy(STREAM)


STREAM_FAULTS: dict[int, StreamFault] = {
    10: StreamFault(
        hours=lambda entry: _settings(entry, Outage).hours_down,
        make=_stop_kafka,
        stays=_is_down(KAFKA),
        undo=lambda lab, note: lab.start(KAFKA),
        error="kafka_unavailable",
        stopped=KAFKA,
    ),
    13: StreamFault(
        hours=lambda entry: _settings(entry, Outage).hours_down,
        make=_rotate,
        stays=_has_no_session,
        undo=lambda lab, note: lab.hand_out_database(),
        error="postgres_login",
        in_place=_others_log_in,
    ),
    19: StreamFault(
        hours=lambda entry: _settings(entry, Stop).stopped_hours,
        make=_stop_stream,
        stays=_is_down(STREAM),
        undo=lambda lab, note: lab.start_unhealthy(STREAM),
        stopped=STREAM,
        in_place=_by_signal,
    ),
    20: StreamFault(
        hours=lambda entry: _settings(entry, LongStop).stopped_hours,
        make=_shorten,
        stays=_down_or_started,
        undo=_accept_loss,
        error="kafka_data_loss",
        in_place=_events_lost,
        then=_start_late,
    ),
}
