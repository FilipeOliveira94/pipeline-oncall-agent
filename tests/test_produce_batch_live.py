"""The batch failures on a real throwaway stack, in the platform's own refresh.

By hand, when no other stack of the platform runs: ``uv run pytest -x -s -m integration
tests/test_produce_batch_live.py``. It takes hours. Each test goes on from the one before,
so ``-x`` matters: the cheap tries that everything else needs come first. The stack is
removed at the end, also when the PC has less than 2 GB of memory left.
"""

import _thread
import datetime as dt
import json
import re
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from evals.produce.batch import REFRESH
from evals.produce.incident import Incidents, outcome
from evals.produce.lab import Lab
from evals.produce.stack import PROJECT, LandingObjects, Stack
from evals.settings import TELLING
from evals.split import Places
from tests.test_settings_contract import entry, write

pytestmark = pytest.mark.integration

SEED = 424205  # As in test_produce_live.py: it breaks no file on these days.
SCHEDULER = "airflow-scheduler"
SURVIVAL = {"schema": "bioguardia_restoration", "model": "mart_bioguardia_planting_survival"}
CHANGE = {**SURVIVAL, "source_table": "planting_lots", "good_builds_before": 1}
POINTS = "patrol_track_points"
PARAMETERS: dict[int, dict[str, Any]] = {
    6: {**SURVIVAL, "table": "planting_lots", "column": "zone_id", "new_type": "integer"},
    9: {"source": "bioguardia_ops"},
    14: {"rotated_after_task": f"{REFRESH}.silver_checks"},
    15: {**CHANGE, "change": "(values 30, 90, 365) => (values 30, 90)"},
    16: {**CHANGE, "change": "(values 30, 90, 365) => (values 30, 90, 366)"},
    17: {"layer": "bronze", "table": POINTS, "rows_removed": 5},
    18: {"layer": "silver", "table": POINTS, "rows_repeated": 5},
}
LEAST_MEMORY_KB = 2 * 1024 * 1024
_started = time.monotonic()


def note(text: str) -> None:
    print(f"\n[{(time.monotonic() - _started) / 60:5.1f} min] {text}", flush=True)


class PatientLab(Lab):
    """Holds the run for a minute more, so that a scheduler that ignores the pause is seen."""

    def stop(self, service: str) -> None:
        time.sleep(60)
        super().stop(service)


def docker(*command: str) -> set[str]:
    done = subprocess.run(["docker", *command], capture_output=True, check=True)  # noqa: S603, S607
    return set(done.stdout.decode().split())


def _watch_memory(done: threading.Event, least: list[int]) -> None:
    while not done.wait(5):
        text = Path("/proc/meminfo").read_text()
        free = int(re.search(r"MemAvailable:\s+(\d+)", text)[1])  # type: ignore[index]
        least[0] = min(least[0], free)
        if free < LEAST_MEMORY_KB:
            note(f"stopping: only {free // 1024} MB of memory is available")
            _thread.interrupt_main()
            return


@contextmanager
def watched_stack() -> Iterator[Stack]:
    # A last look at the platform's other stacks, which have no turn now. Other projects come
    # and go by themselves: for them there is the guard, with tests of its own.
    platform = ("--filter", "name=odp", "--filter", "name=open-data-platform")
    kinds = {
        "container": ("container", "ls", "--all", "--quiet", "--no-trunc", *platform),
        "volume": ("volume", "ls", "--quiet", *platform),
    }
    before = {kind: docker(*command) for kind, command in kinds.items()}
    done, least = threading.Event(), [10**9]
    watch = threading.Thread(target=_watch_memory, args=(done, least), daemon=True)
    made = Stack()
    made.up()  # Refuses when there is a stack already, which then stays.
    try:
        watch.start()
        note("the stack is up")
        yield made
    finally:
        done.set()
        made.down()
        note(f"down. Least memory available: {least[0] // 1024} MB")
    for kind, command in kinds.items():
        assert before[kind] <= docker(*command), f"a {kind} of another project is gone"
        assert not docker(*command, "--filter", f"label=com.docker.compose.project={PROJECT}")


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    with watched_stack() as made:
        made.generate(SEED, "2026-12-01", "2026-12-04")
        note("four days of drops are there")
        yield made


@pytest.fixture
def lab(stack: Stack) -> Lab:
    return PatientLab(stack)


class Case:
    """One incident on the stack: its commands, its run and its log."""

    def __init__(
        self, stack: Stack, lab: Lab, folder: Path, number: int, day: int, **parameters: Any
    ) -> None:
        places = Places(folder / "incidents", folder / "kept_aside.json", folder / "private")
        settings = parameters or PARAMETERS[number]
        subject = entry(number, settings, day=str(dt.date(2026, 12, day)))
        write(places.public, subject)
        hashes = {f"INC-{number:04x}": "0" * 64 for number in range(12)}
        places.kept_aside.write_text(json.dumps({"hashes": hashes, "corrections": []}))
        self.id, self.number, self.lab, self.stack = subject.incident_id, number, lab, stack
        self.incidents = Incidents(LandingObjects(stack), places, saved=folder / "saved", lab=lab)

    def does(self, action: str) -> None:
        began = time.monotonic()
        line = outcome(self.incidents, action, self.id)[1]
        note(f"scenario {self.number}: {action}: {line} ({time.monotonic() - began:.0f} s)")
        assert line.startswith(f"{self.id}: ok")

    def fails_as_it_should(self, dag: str, before: str, after: str) -> None:
        """Start, the end of the run, check, a neutral log, undo. Prints the gap."""
        (run,) = self.lab.unfinished(dag)
        began = dt.datetime.now(dt.UTC).isoformat()
        self.does("start")
        state = wait(self.lab, dag, run)
        # No other run: an ingestion that is resumed would catch up on each day.
        assert (self.lab.unfinished(dag), self.lab.runs_since(dag, began)) == ({}, [run])
        tasks = self.lab.tasks(dag, run)
        note(f"run {state}: { ({name: (one.state, one.tries) for name, one in tasks.items()}) }")
        for step in self.lab.steps(run) if dag == REFRESH else ():
            if step.status == "failed":
                note(f"{step.step}: {step.error}: {step.message}")
        first, last = tasks[before], tasks[after]
        note(f"between {before} and {after}: ended {first.end}, queued {last.queued}")
        self.does("check")
        self.does("undo")
        self.is_neutral(dag, run)  # Now that the store with the saved logs is there.

    def is_neutral(self, dag: str, run: str) -> None:
        text = self.stack.execute(
            SCHEDULER,
            *("sh", "-c", 'cat "/opt/airflow/logs/dag_id=$0/run_id=$1"/*/*', dag, run),
        ).decode()
        # A saved log leaves an empty file behind.
        logs = LandingObjects(self.stack, "ODP_AIRFLOW_LOG_BUCKET")
        text += b"".join(logs.read(f"task-logs/dag_id={dag}/run_id={run}/").values()).decode()
        assert len(text) > 1000
        text = text.replace("odp-174-silver-scd2", "")  # A Spark job's name, in good builds too.
        found = {match[0] for match in TELLING.finditer(text)}
        note(f"telling words in {len(text)} characters of log: {sorted(found) or 'none'}")
        assert not found


def wait(lab: Lab, dag: str, run: str, minutes: int = 60) -> str:
    end = time.monotonic() + minutes * 60
    while (state := lab.run_state(dag, run)) not in ("success", "failed"):
        assert time.monotonic() < end, f"the run is still {state}"
        time.sleep(5)
    return state


def land(stack: Stack, day: int) -> None:
    for source in ("bioguardia_ops", "bioguardia_finance"):
        end = f"2026-12-{day + 1:02d}T03:00:00+00:00"  # The date of a test run is the day's end.
        command = f"airflow dags test ingest_{source} {end} 2>&1 || true"
        log = stack.execute(SCHEDULER, "sh", "-c", command).decode()
        assert "stage=land_finished" in log, log[-3000:]
    note(f"day {day} landed")


def queue_refresh(stack: Stack, lab: Lab) -> str:
    stack.execute(SCHEDULER, "airflow", "dags", "trigger", REFRESH)
    (run,) = lab.unfinished(REFRESH)
    return run


def good_refresh(stack: Stack, lab: Lab, minutes: int = 45) -> str:
    run = queue_refresh(stack, lab)
    lab.set_paused(REFRESH, False)
    state = wait(lab, REFRESH, run, minutes)
    lab.set_paused(REFRESH, True)
    said = [(one.step, one.status, one.error, one.message) for one in lab.steps(run)]
    note(f"refresh {state}: {[one[:2] for one in said]}")
    assert state == "success", said
    return run


def test_9_the_store_stops_before_the_landing(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    dag, day = "ingest_bioguardia_ops", "2026-12-01T03:00:00+00:00"
    options = ("--from-date", day, "--to-date", day, "--reprocess-behavior", "none")
    stack.execute(SCHEDULER, "airflow", "backfill", "create", "--dag-id", dag, *options)
    case = Case(stack, lab, tmp_path, 9, day=1)
    case.fails_as_it_should(dag, "wait_for_drop", "land_drop")


def test_a_good_build_first(stack: Stack, lab: Lab) -> None:
    land(stack, 1)
    good_refresh(stack, lab)


def test_17_rows_go_before_the_bronze_check(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    land(stack, 2)
    queue_refresh(stack, lab)
    Case(stack, lab, tmp_path, 17, day=2).fails_as_it_should(REFRESH, "bronze", "bronze_checks")


def test_18_rows_are_twice_before_the_silver_check(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    queue_refresh(stack, lab)  # The Bronze check has to pass now.
    case = Case(stack, lab, tmp_path, 18, day=2)
    case.fails_as_it_should(REFRESH, "silver_scd2", "silver_checks")


def test_14_the_password_changes_in_the_middle(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    queue_refresh(stack, lab)  # The Silver check has to pass now.
    case = Case(stack, lab, tmp_path, 14, day=2)
    case.fails_as_it_should(REFRESH, "silver_checks", "stage_quarantine")


def test_6_a_type_that_the_data_does_not_have(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    land(stack, 3)
    queue_refresh(stack, lab)
    case = Case(stack, lab, tmp_path, 6, day=3)
    case.fails_as_it_should(REFRESH, "silver_checks", "stage_quarantine")


def test_16_a_dbt_test_catches_the_change(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    case = Case(stack, lab, tmp_path, 16, day=3)
    case.does("start")
    run = queue_refresh(stack, lab)
    lab.set_paused(REFRESH, False)
    note(f"run {wait(lab, REFRESH, run)}")
    lab.set_paused(REFRESH, True)
    tests = lab.failed_tests(run)
    note(f"failed tests: {tests}")
    # The failure of 6 was in this step too: its undo worked.
    assert "column_types" not in dict(tests)
    case.does("check")
    case.is_neutral(REFRESH, run)
    case.does("undo")
    good_refresh(stack, lab)


def test_15_a_change_that_no_test_notices(stack: Stack, lab: Lab, tmp_path: Path) -> None:
    case = Case(stack, lab, tmp_path, 15, day=4)
    case.does("start")
    path = f"dbt/models/{SURVIVAL['schema']}/{SURVIVAL['model']}.sql"
    changed = lab.files.read(path)[path]
    land(stack, 4)
    run = good_refresh(stack, lab)
    case.does("check")
    case.is_neutral(REFRESH, run)
    case.does("undo")
    # The positive control of the row count: the mart has what the changed SQL gives.
    mart = lab.count(".".join(SURVIVAL.values()))
    first = lab.rows_of_sql(path, lab.files.read(path)[path])
    note(f"the mart has {mart} rows, and {first} without the change")
    assert lab.rows_of_sql(path, changed) == mart < first
