"""The file faults on a real throwaway stack, read by the platform's ingestion DAG.

By hand, when no other stack of the platform runs: ``uv run pytest -m integration
tests/test_produce_live.py``. It takes about 25 minutes and removes the stack at the end.
"""

import datetime as dt
import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from evals.produce.incident import Incidents, outcome
from evals.produce.stack import LandingObjects, Stack
from evals.settings import TELLING
from evals.split import Places
from tests.test_settings_contract import entry, write

pytestmark = pytest.mark.integration

SEED = 424205  # Made up. It breaks no file and repeats no drop on these days.
OPS, FINANCE = "bioguardia_ops", "bioguardia_finance"
LOTS = "planting_lots"
# Scenario: day of the run, settings, and what the log of the run has to say.
CASES: dict[int, tuple[int, dict[str, Any], str]] = {
    1: (1, {"table": LOTS}, r"12-01 v1: planting_lots\S+ has \d+ bytes, the manifest says"),
    2: (2, {"table": LOTS}, r"12-02 v1: planting_lots\S+ is listed in the manifest but missing"),
    3: (3, {"source": OPS, "hours_past_the_deadline": 12}, r"status=overdue"),
    4: (4, {"source": FINANCE, "hours_past_the_deadline": 12}, r"status=overdue"),
    5: (
        6,
        {"corrected_date": "2026-12-03", "table": LOTS, "extra_column": "review_flag"},
        r"(?s)12-03 v2: planting_lots schema version \d+ does not.*lookback_rejected=2026-12-03-v2",
    ),
    7: (
        7,
        {"corrected_date": "2026-12-04", "table": LOTS, "records_missing": 3},
        r"(?s)12-04 v2: planting_lots\S+ has \d+ records, the .*lookback_rejected=2026-12-04-v2",
    ),
    8: (5, {"table": "species"}, r"12-05 v1: species\S+ has no ids"),
}


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    made = Stack()
    made.up()  # Refuses when there is a stack already, which then stays.
    try:
        made.generate(SEED, "2026-12-01", "2026-12-07")
        yield made
    finally:
        made.down()


def ingest(stack: Stack, source: str, day: int) -> tuple[bool, str]:
    """One run of the ingestion DAG for that day: whether the drop landed, and its log."""
    end = f"2026-12-{day + 1:02d}T03:00:00+00:00"  # The date of a test run is the day's end.
    command = f"airflow dags test ingest_{source} {end} 2>&1 || true"
    log = stack.execute("airflow-scheduler", "sh", "-c", command).decode()
    return "stage=land_finished" in log, log


@pytest.mark.parametrize("number", CASES)
def test_the_platform_refuses_the_drop_and_then_lands_it(
    stack: Stack, tmp_path: Path, number: int
) -> None:
    day, parameters, said = CASES[number]
    source = parameters.get("source", OPS)
    places = Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")
    subject = entry(number, parameters, day=str(dt.date(2026, 12, day)))
    write(places.public, subject)
    hashes = {f"INC-{number:04x}": "0" * 64 for number in range(12)}
    places.kept_aside.write_text(json.dumps({"hashes": hashes, "corrections": []}))
    store = LandingObjects(stack)
    incidents = Incidents(store, places, saved=tmp_path / "saved")
    before = store.read("bioguardia_")

    assert outcome(incidents, "start", subject.incident_id)[1].endswith(": ok")
    landed, log = ingest(stack, source, day)
    assert outcome(incidents, "check", subject.incident_id)[1].endswith(": ok")
    assert re.search(said, log), log[-3000:]
    assert landed == (number in (5, 7))  # A refused correction does not stop the day's own drop.
    assert not (found := TELLING.search(log)), found

    assert outcome(incidents, "undo", subject.incident_id)[1].endswith(": ok")
    assert store.read("bioguardia_") == before
    landed, log = ingest(stack, source, day)
    assert landed, log[-3000:]
    assert not re.search(said, log)
