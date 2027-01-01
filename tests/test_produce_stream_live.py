"""The stream failures on a real throwaway stack, with an "hour" of 20 minutes.

By hand, when no other stack of the platform runs: ``uv run pytest -x -s -m integration
tests/test_produce_stream_live.py``. It takes about 3 hours. An hour cannot be shorter: the
hourly check fails only after 15 minutes without progress. The test starts that check
itself. Each test goes on from the one before, and the shortest come first.
"""

import datetime as dt
import re
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from evals.produce import stream
from evals.produce.stack import Stack
from evals.produce.stream_lab import HOURLY, KAFKA, REPORT, STREAM, StreamLab
from evals.settings import TELLING
from tests.test_produce_batch_live import SCHEDULER, SEED, Case, note, wait, watched_stack

pytestmark = pytest.mark.integration

HOUR = 20 * 60
# What the stream wrote to its log since a moment.
_SERVICE_LOG = """
import datetime as dt, os, sys
from open_data_platform.streaming.service_log import s3_client
since, s3 = dt.datetime.fromisoformat(sys.stdin.read()), s3_client(os.environ)
pages = s3.get_paginator("list_objects_v2").paginate(Bucket="odp-service-logs")
for one in (one for page in pages for one in page.get("Contents", ())):
    if one["LastModified"] > since:
        print(s3.get_object(Bucket="odp-service-logs", Key=one["Key"])["Body"].read().decode())
"""


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    with watched_stack() as made:
        made.start_stream(SEED)
        note("the stream is started")
        yield made


@pytest.fixture
def lab(stack: Stack, monkeypatch: pytest.MonkeyPatch) -> StreamLab:
    monkeypatch.setattr(stream, "HOUR", HOUR)
    monkeypatch.setattr(stream, "MINUTES", range(60))
    return StreamLab(stack)


def hourly_check(stack: Stack, lab: StreamLab) -> str:
    """One run, and no other: a DAG that drains gets no scheduled one."""
    stack.execute(SCHEDULER, "airflow", "dags", "trigger", HOURLY)
    (run,) = lab.unfinished(HOURLY)
    lab.set_paused(HOURLY, False)
    state = wait(lab, HOURLY, run, minutes=15)
    found = lab.report()
    note(f"hourly check: {found}")
    assert found and found.run == run
    return state


def is_neutral(lab: StreamLab, since: str) -> None:
    logs = lab._logs.read(f"task-logs/dag_id={HOURLY}/run_id={lab.report().run}/task_id={REPORT}/")
    service = lab._program(_SERVICE_LOG, since)
    # No certain line in it: after SIGKILL, the log of the stream says nothing about its end.
    assert len(service) > 1000
    text = b"".join(logs.values()).decode() + service
    assert "stream_stale" in text
    for line in sorted(set(re.findall(r"event=step_failed .*", text)))[:5]:
        note(line[:300])
    text = re.sub(r"odp-\d+-telemetry-[a-z]+", "", text)  # A Spark job's name, in good runs too.
    found = {match[0] for match in TELLING.finditer(text)}
    note(f"telling words in {len(text)} characters of log: {sorted(found) or 'none'}")
    assert not found


def fails_as_it_should(
    stack: Stack, lab: StreamLab, folder: Path, number: int, **settings: Any
) -> None:
    assert hourly_check(stack, lab) == "success"
    case = Case(stack, lab, folder, number, 5, **settings)
    since = dt.datetime.now(dt.UTC).isoformat()
    case.does("start")
    note(f"the stream's newest failure: {lab.failure()}")
    assert hourly_check(stack, lab) == "failed"
    case.does("check")
    case.does("undo")
    time.sleep(70)  # The log is uploaded each minute.
    is_neutral(lab, since)


def test_the_stream_reads(stack: Stack, lab: StreamLab) -> None:
    end = time.monotonic() + 15 * 60
    while lab.last_progress() is None:
        assert time.monotonic() < end, f"no progress; failure: {lab.failure()}"
        time.sleep(10)
    first, saved = lab.first_offsets(), lab.saved_offsets()
    note(f"progress {lab.last_progress()}; {len(first)} partitions, {len(saved)} with events")
    assert len(first) == 13 and 0 < len(saved) <= 13
    assert set(map(tuple, lab.retention().values())) == {(72 * 3_600_000, 3_600_000)}
    assert not stream._lost(lab)
    assert lab.clients_log_in()
    assert lab.sessions(STREAM) > 0
    assert {KAFKA, STREAM} <= lab.running().keys()


@pytest.mark.parametrize("signal", ["SIGTERM", "SIGKILL"])
def test_19_the_stream_is_stopped(
    stack: Stack, lab: StreamLab, tmp_path: Path, signal: str
) -> None:
    fails_as_it_should(stack, lab, tmp_path, 19, stopped_hours=1, signal=signal)


def test_13_the_stream_has_the_old_password(stack: Stack, lab: StreamLab, tmp_path: Path) -> None:
    fails_as_it_should(stack, lab, tmp_path, 13, hours_down=1)
    assert lab.sessions(STREAM) > 0


def test_10_kafka_is_down(stack: Stack, lab: StreamLab, tmp_path: Path) -> None:
    fails_as_it_should(stack, lab, tmp_path, 10, hours_down=1)


def test_20_kafka_deletes_what_was_not_read(stack: Stack, lab: StreamLab, tmp_path: Path) -> None:
    before = lab.retention()
    fails_as_it_should(stack, lab, tmp_path, 20, stopped_hours=2, retention_hours=1)
    assert lab.retention() == before
    assert hourly_check(stack, lab) == "success"
