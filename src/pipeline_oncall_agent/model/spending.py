"""The spending record: one line before and one line after each request to the model.

The line before reserves the most the request can cost; the one after says what it did cost. A
reservation with no second line counts in full, so a crash or a timeout cannot hide a cost.

Adapted from `evals/harness/spending.py` of governed-metrics-mcp at e1dbbde. There the record is
in the repository; here all worktrees share one, and each write takes the lock for itself, so runs
at the same time cannot pass a limit together.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
import pathlib
import pwd
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import IO, Any

from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.errors import PaidRunError, SpendingLimit
from pipeline_oncall_agent.model.limits import STAGE_LIMITS_USD, TOTAL_LIMIT_USD, Stage


def record_path() -> pathlib.Path:
    """From the user database and not from $HOME, so that no variable gives a fresh record."""
    home = pathlib.Path(pwd.getpwuid(os.getuid()).pw_dir)
    return home / ".local/share/pipeline-oncall-agent/spending.jsonl"


@dataclass(frozen=True)
class _Request:
    stage: Stage
    run: str
    usd: Decimal
    settled: bool = False


@dataclass(frozen=True)
class RunSpending:
    settled: Decimal
    # Reservations with no known cost, at the most they can have cost.
    unsettled: Decimal
    unsettled_requests: int
    # 0: the record does not know the run.
    requests: int


@dataclass(frozen=True)
class StageSpending:
    limit: Decimal
    spent: Decimal
    # The part of `spent` that is reservations with no known cost, and how many there are.
    unsettled: Decimal
    unsettled_requests: int

    @property
    def left(self) -> Decimal:
        return self.limit - self.spent


class Spending:
    """What one run may still spend. Its stage sets the limit."""

    def __init__(self, stage: Stage, run: str) -> None:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", run):
            raise PaidRunError("the name of a run is letters, digits, '.', '_' and '-'")
        self.stage, self.run = Stage(stage), run
        self._reserved: dict[int, Decimal] = {}

    def reserve(self, usd: Decimal, model: str) -> int:
        """The number to settle the request with. Raises `SpendingLimit` instead of passing it."""
        if not (usd.is_finite() and usd > 0):
            raise ValueError("a reservation is an amount above 0")
        with _open_record() as file:
            requests = _read(file)
            stage_limit = STAGE_LIMITS_USD[self.stage]
            for name, limit, spent in (
                (f"the {self.stage} stage", stage_limit, _sum(requests, self.stage)),
                ("v0.1", TOTAL_LIMIT_USD, _sum(requests)),
            ):
                if spent + usd > limit:
                    raise SpendingLimit(
                        f"spending limit: the next request could cost {usd:.4f} USD, and {name}"
                        f" has {limit - spent:.4f} left of {limit}. It was not sent"
                    )
            number = max(requests, default=0) + 1
            _append(
                file,
                {"request": number, "event": "reserved", "usd": str(usd)}
                | {"stage": self.stage, "run": self.run, "model": model},
            )
        self._reserved[number] = usd
        return number

    def settle(self, number: int, usd: Decimal) -> None:
        """What the request did cost. Each reservation of this run is settled once at most."""
        if not (usd.is_finite() and usd >= 0):
            raise ValueError("a cost is an amount from 0")
        reserved = self._reserved.pop(number)
        with _open_record() as file:
            _append(file, {"request": number, "event": "settled", "usd": str(usd)})
        if usd > reserved:
            raise PaidRunError(
                f"request {number} cost {usd:.4f} USD and only {reserved:.4f} was reserved: the"
                " limit no longer holds until client.py reserves enough"
            )


def spending_by_stage() -> dict[Stage, StageSpending]:
    requests = _recorded()
    found = {}
    for stage, limit in STAGE_LIMITS_USD.items():
        unsettled = [r.usd for r in requests.values() if r.stage is stage and not r.settled]
        found[stage] = StageSpending(
            limit, _sum(requests, stage), sum(unsettled, Decimal(0)), len(unsettled)
        )
    return found


def spending_of_run(run: str) -> RunSpending:
    mine = [request for request in _recorded().values() if request.run == run]
    unsettled = [request.usd for request in mine if not request.settled]
    return RunSpending(
        settled=sum((request.usd for request in mine if request.settled), Decimal(0)),
        unsettled=sum(unsettled, Decimal(0)),
        unsettled_requests=len(unsettled),
        requests=len(mine),
    )


def _recorded() -> dict[int, _Request]:
    """Read without creating the record. With no record, nothing was spent."""
    if not record_path().exists():
        return {}
    with _open_record() as file:
        return _read(file)


def _sum(requests: dict[int, _Request], stage: Stage | None = None) -> Decimal:
    return sum((r.usd for r in requests.values() if stage in (None, r.stage)), Decimal(0))


@contextmanager
def _open_record() -> Iterator[IO[str]]:
    """The record, locked until it is closed."""
    path = record_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        file = path.open("a+", encoding="utf-8")
    except OSError as exc:
        raise PaidRunError(f"cannot open the spending record {path}: {exc.strerror}") from None
    with file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield file


def _read(file: IO[str]) -> dict[int, _Request]:
    requests: dict[int, _Request] = {}
    file.seek(0)
    try:
        for line in file:
            entry = json.loads(line)
            number, usd = entry["request"], Decimal(entry["usd"])
            earlier = requests.get(number)
            whole = type(number) is int and line.endswith("\n")
            if not (whole and usd.is_finite() and usd >= 0):
                raise ValueError
            if entry["event"] == "reserved" and earlier is None:
                requests[number] = _Request(Stage(entry["stage"]), entry["run"], usd)
            elif entry["event"] == "settled" and earlier and not earlier.settled:
                requests[number] = replace(earlier, usd=usd, settled=True)
            else:
                raise ValueError
    except (ValueError, KeyError, TypeError, ArithmeticError):
        # Reading on would forget a cost.
        raise PaidRunError(
            f"the spending record {file.name} cannot be read, so what was spent is not known"
        ) from None
    return requests


def _append(file: IO[str], entry: dict[str, Any]) -> None:
    """Add a line and wait until it is on the disk."""
    entry["at"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    line = json.dumps(entry)
    if redacted(line) != line:
        raise PaidRunError("the spending record was not written: a line holds an API key")
    file.write(line + "\n")
    file.flush()
    os.fsync(file.fileno())
