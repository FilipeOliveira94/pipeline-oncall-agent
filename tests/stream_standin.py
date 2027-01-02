"""A stand-in for the stream and its hourly check. Its clock moves only when a script sleeps."""

import copy
import datetime as dt
from typing import Any

from evals.produce.stream_lab import CLIENTS, KAFKA, STREAM, TOPICS, Report
from tests.lab_standin import FakeLab
from tests.produce_standin import ROW

PRODUCER = "bioguardia-telemetry"
MINUTE = dt.timedelta(minutes=1)
KEPT = [72 * 3_600_000, 3_600_000]  # Retention and segment, in ms.


class FakeStreamLab(FakeLab):
    def __init__(self) -> None:
        super().__init__()
        self.waiting = {dag: {} for dag in self.waiting}
        self.now_ = dt.datetime(2027, 1, 1, 10, 50, tzinfo=dt.UTC)
        self.up = {
            name: [f"{name}-1", "09:00"]
            for name in (KAFKA, STREAM, PRODUCER, "postgres", "minio", *CLIENTS)
        }
        self.ended: dict[str, tuple[str, int]] = {}  # When a stopped service ended, and how.
        self.read_at = self.now_
        self.failed: tuple[str, str] | None = None
        self.password = dict.fromkeys(("settings", "database", "clients", "stream"), "first")
        self.open_sessions = 2
        self.kept = {topic: list(KEPT) for topic in TOPICS}
        self.sent, self.oldest = 5000, 0  # Offsets, the same in each partition.
        self.saved = {f"{topic}:0": self.sent for topic in TOPICS}
        self.reports = [self._reported("an_old_run")]
        self.error: str | None = None  # What the stream fails with, whatever the cause.
        self.loses = True  # Whether Kafka deletes what is past its retention.

    def state(self) -> Any:
        """What an undo has to put back. Neither a start time nor an offset."""
        ours = (sorted(self.up), self.kept, len(set(self.password.values())), self.open_sessions)
        return super().state(), copy.deepcopy(ours)

    # --- The time --------------------------------------------------------------------

    def time(self) -> dt.datetime:
        return self.now_

    def sleep(self, seconds: float) -> None:
        end = self.now_ + dt.timedelta(seconds=seconds)
        while self.now_ < end:
            self.now_ = min(end, self.now_ + MINUTE)
            self._tick()

    def _tick(self) -> None:
        self.sent += KAFKA in self.up
        hours = self.kept[TOPICS[0]][0] / 3_600_000
        if KAFKA in self.up and self.loses:
            self.oldest = max(self.oldest, self.sent - int(hours * 60))
        if STREAM in self.up:
            if error := self.error or self._cause():
                self.failed = (self.now_.isoformat(), error)
                self.up[STREAM][1] = self.now_.isoformat()  # Docker starts it again.
                self.open_sessions = 0
            else:
                self.read_at, self.open_sessions = self.now_, 2
                self.saved = dict.fromkeys(self.saved, self.sent)
        if self.now_.minute == 0:
            self.reports.append(self._reported(f"run_{self.now_:%dT%H}"))

    def _cause(self) -> str | None:
        if KAFKA not in self.up:
            return "kafka_unavailable"
        if self.password["stream"] != self.password["database"] and not self.open_sessions:
            return "postgres_login"
        return "kafka_data_loss" if self.oldest > min(self.saved.values()) + 1 else None

    def _reported(self, run: str) -> Report:
        stale = self.now_ - self.read_at > 15 * MINUTE
        state, error = ("failed", "stream_stale") if stale else ("success", None)
        return Report(run, state, self.now_.isoformat(), 1, error, self._logs_in())

    def _logs_in(self) -> bool:
        return self.password["clients"] == self.password["database"]

    def _ask(self) -> None:
        if self.dead:
            raise ConnectionError(ROW)

    # --- Services --------------------------------------------------------------------

    def _end(self, service: str, code: int) -> None:
        self._change(f"ended {service}")
        if self.up.pop(service, None):  # Docker accepts a stop of what has stopped.
            self.ended[service] = (self.now_.isoformat(), code)
            self.open_sessions = 0 if service == STREAM else self.open_sessions

    def stop(self, service: str) -> None:
        self._end(service, 143)

    def kill(self, service: str) -> None:
        self._end(service, 137)

    def start(self, service: str) -> None:
        self._change(f"started {service}")
        self.up.setdefault(service, [f"{service}-1", self.now_.isoformat()])
        self.ended.pop(service, None)

    def start_unhealthy(self, service: str) -> None:
        self.start(service)

    def stopped_at(self, service: str) -> str | None:
        self._ask()
        return self.ended.get(service, (None, 0))[0]

    def exit_code(self, service: str) -> int | None:
        return self.ended.get(service, (None, None))[1]

    def running(self) -> dict[str, list[str]]:
        self._ask()
        return copy.deepcopy(self.up)

    # --- The stream and its hourly check -----------------------------------------------

    def any_unfinished(self) -> bool:
        return any(self.waiting.values())

    def last_progress(self) -> str | None:
        self._ask()
        return self.read_at.isoformat()

    def failure(self) -> tuple[str, str] | None:
        return self.failed

    def report(self) -> Report | None:
        return self.reports[-1] if self.reports else None

    # --- Kafka -----------------------------------------------------------------------

    def first_offsets(self) -> dict[str, int]:
        return dict.fromkeys(self.saved, self.oldest)

    def saved_offsets(self) -> dict[str, int]:
        return dict(self.saved)

    def retention(self) -> dict[str, list[int]]:
        self._ask()
        return copy.deepcopy(self.kept)

    def set_retention(self, kept: dict[str, list[int]]) -> None:
        self._change("retention")
        self.kept = copy.deepcopy(dict(kept))

    def drain(self) -> None:
        self._change("drained")
        assert STREAM not in self.up  # It holds the lock on the checkpoints.
        self.saved = dict.fromkeys(self.saved, self.sent)
        self.now_ += MINUTE
        self.read_at = self.now_  # It writes progress files too.

    # --- The database's password -------------------------------------------------------

    def clients_log_in(self) -> bool:
        return self._logs_in()

    def sessions(self, service: str) -> int:
        self._ask()
        return self.open_sessions

    def close_sessions(self, service: str) -> None:
        self._change("sessions closed")
        self.open_sessions = 0

    def _give(self, *names: str) -> None:
        for name in names:
            self._change(f"password of the {name}")
            self.password[name] = self.password["settings"]
            for service in {"clients": CLIENTS, "stream": (STREAM,)}.get(name, ()):
                self.up[service] = [f"{service}-{len(self.changes)}", self.now_.isoformat()]

    def rotate_database(self) -> None:
        self._change("password of the settings")
        self.password["settings"] = "second"
        self._give("database", "clients")

    def hand_out_database(self) -> None:
        self._give("database", "clients", "stream")
