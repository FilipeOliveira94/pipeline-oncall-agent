"""What the recorder writes: the evidence of the collectors, and the answer key from the rules."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from platform_standin import Platform
from recorder_fixture import (
    DBT,
    ID,
    PATROL,
    an_entry,
    collectors,
    evidence,
    files,
    healthy,
    save,
    with_log,
)
from test_collectors_state import ask_all

from evals.expected import load_answer_key
from evals.incident_set import build_set, load_about
from evals.recorder.collect import WHOLE, as_written
from evals.recorder.outcome import NotRecorded
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.items import LogLine
from pipeline_oncall_agent.collectors.live import MANIFEST
from pipeline_oncall_agent.collectors.logs import read_line
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.collectors.tables import TABLES
from pipeline_oncall_agent.evidence import RECORDS, load_evidence
from pipeline_oncall_agent.gate import FINDING_TABLES, Gate

ANSWERS = "evals/answers"


def refused(root: Path, *args, **more) -> NotRecorded:
    with pytest.raises(NotRecorded) as caught:
        save(root, *args, **more)
    assert files(root) == {}
    return caught.value


@pytest.mark.parametrize("entry", [an_entry(), healthy()], ids=["failure", "healthy"])
def test_a_recording_answers_as_the_live_platform_did(tmp_path: Path, entry) -> None:
    id_ = entry.incident_id
    save(tmp_path, entry)
    live = collectors(evidence(id_))
    replay = Collectors(Recorded(Gate(tmp_path, id_)), WHOLE)

    def shown(source: Collectors) -> list[object]:
        return [[item.fields for item in result.items] for result in ask_all(source).values()]

    assert shown(replay) == shown(live)
    was, now = evidence(id_), load_evidence(tmp_path / "incidents", id_)
    for name in set(RECORDS) - {"logs", "lineage"}:
        assert len(getattr(now, name)) == len(getattr(was, name)), name
    for log in now.logs:
        mine, theirs = replay.log_lines(log.source), live.log_lines(log.source)
        assert [(x.time, x.text) for x in mine] == [(x.time, x.text) for x in theirs]
    assert now.info.recorded_at == was.info.recorded_at
    # Until POA-15 has a reader.
    assert now.lineage == ()
    build_set([id_], tmp_path / "incidents", tmp_path / ANSWERS)


def test_every_attempt_has_its_log_under_the_name_of_its_task(tmp_path: Path) -> None:
    found = evidence()
    (log,) = found.logs
    first = next(task for task in found.airflow_tasks if task.task_id == "dbt_build")
    again = log.model_copy(
        update={"name": "x", "source": log.source.model_copy(update={"try_number": 2})}
    )
    found = replace(
        found,
        airflow_tasks=(*found.airflow_tasks, first.model_copy(update={"try_number": 2})),
        logs=(log, again),
        log_lines={**found.log_lines, "x": ("the second attempt",)},
    )
    save(tmp_path, found=found)
    now = load_evidence(tmp_path / "incidents", ID)
    assert [(one.name, one.source.try_number) for one in now.logs] == [
        ("dbt_build-1", 1),
        ("dbt_build-2", 2),
    ]
    assert now.log_lines["dbt_build-2"] == ("the second attempt",)


@pytest.mark.parametrize(
    "line",
    [
        LogLine("", "", "2026-12-20T05:41:02Z", "dbt build started"),
        LogLine("", "", None, "a plain line"),
        LogLine("", "", None, '{"event": "a record inside a text", "timestamp": "2026-12-20"}'),
        LogLine("", "", None, ""),
        LogLine("", "", "2026-12-20T05:41:02Z", 'event=step_failed message="é \\"quoted\\""'),
    ],
)
def test_a_written_line_reads_back_the_same(line: LogLine) -> None:
    assert read_line(as_written(line)) == (line.time, line.text)
    assert "\n" not in as_written(line)


def test_a_table_that_is_absent_is_not_an_empty_one(tmp_path: Path) -> None:
    platform = Platform(evidence())
    platform.trino.drop(FINDING_TABLES[0])
    platform.postgres.drop(TABLES["telemetry_offsets"].name)
    for found, absent in (
        (evidence(), ()),
        (platform, (TABLES["telemetry_offsets"].name, FINDING_TABLES[0])),
    ):
        save(tmp_path, found=found)
        assert load_evidence(tmp_path / "incidents", ID).info.tables_absent == absent


def test_a_platform_without_a_gold_build_stops_it(tmp_path: Path) -> None:
    platform = Platform(evidence())
    del platform.objects[MANIFEST]
    assert refused(tmp_path, found=platform).why == ("MinIO has no manifest of a Gold build",)


def test_what_may_not_be_shown_stops_it(tmp_path: Path) -> None:
    found = evidence()
    run = found.airflow_runs[0]
    named = run.model_copy(update={"run_id": "manual__ana@example.org"})
    error = refused(tmp_path, found=replace(found, airflow_runs=(named, *found.airflow_runs[1:])))
    assert error.result == "evidence not read"
    assert "ana@" not in str(error.why)
    odd = found.finding_counts[0].model_copy(update={"reason": "not_a_code"})
    error = refused(tmp_path, found=replace(found, finding_counts=(odd,)))
    assert error.why == ("a finding has a text that is not a plain code",)


def test_a_source_that_does_not_answer_stops_it(tmp_path: Path) -> None:
    for name, fault in {"minio_fails": (503, "SlowDown"), "airflow_fails": 500}.items():
        platform = Platform(evidence())
        setattr(platform, name, fault)
        assert refused(tmp_path, found=platform).result == "evidence not read"


def test_an_object_that_the_gate_refused_stops_it(tmp_path: Path) -> None:
    platform = Platform(evidence("INC-0002"))
    platform.objects["odp-service-logs/telemetry-bronze/other/object.log"] = b"x\n"
    error = refused(tmp_path, healthy(), platform)
    assert error.why == ("left out: 1 other objects of the service are not shown",)


# --- The answer key ------------------------------------------------------------------


def test_each_fact_gets_every_line_that_its_searches_find(tmp_path: Path) -> None:
    save(tmp_path)
    now = load_evidence(tmp_path / "incidents", ID)
    key = load_answer_key(tmp_path / ANSWERS, now)
    step = next(n for n, s in enumerate(now.step_runs, 1) if s.error_type)
    assert [fact.evidence_ids for fact in key.supporting.facts] == [
        ("logs/dbt_build-1:4", f"step_runs:{step}"),
        ("logs/dbt_build-1:3",),
    ]
    about = load_about(tmp_path / ANSWERS, ID)
    assert (about.question, about.origin) == ("Why is patrol coverage old?", "injected")


@pytest.mark.parametrize(
    "search",
    [
        {"log": DBT, "pattern": "timestamp"},  # Only in the record around the text.
        {"log": "transform_lakehouse.silver", "pattern": "."},  # A log that is not there.
        {"log": "telemetry-bronze", "pattern": "."},
        {"file": "step_runs", "where": {"error_type": "trino_login"}},
        {"file": "step_runs", "where": {"full_rebuild": 0}},  # Not the same as false.
        {"file": "lineage", "where": {"event_type": "FAIL"}},
    ],
)
def test_a_fact_that_nothing_proves_is_named_by_its_number(tmp_path: Path, search: dict) -> None:
    facts = [one.model_dump(mode="json") for one in an_entry().facts]
    facts[1] |= {"searches": [search], "fact": PATROL}
    error = refused(tmp_path, an_entry(facts=facts))
    assert (error.result, error.why) == ("fact 2 found nothing", ())


def test_a_search_takes_any_value_of_a_list(tmp_path: Path) -> None:
    search = {"file": "step_runs", "where": {"status": ["failed", "skipped"]}}
    facts = [one.model_dump(mode="json") for one in an_entry().facts]
    facts[0]["searches"] = [search]
    save(tmp_path, an_entry(facts=facts))
    first = json.loads((tmp_path / ANSWERS / ID / "supporting.json").read_text())["facts"][0]
    steps = load_evidence(tmp_path / "incidents", ID).step_runs
    wanted = [n for n, step in enumerate(steps, 1) if step.status in ("failed", "skipped")]
    assert wanted and first["evidence_ids"] == [f"step_runs:{n}" for n in wanted]


LIMIT = "Trino EXCEEDED_LOCAL_MEMORY_LIMIT"


@pytest.mark.parametrize(
    ("after", "difficulty"),
    # The fixture's own two lines: the failure is at line 4 of 5.
    [(198, "direct"), (199, "indirect")],
)
def test_the_last_200_lines_decide_the_difficulty(
    tmp_path: Path, after: int, difficulty: str
) -> None:
    only_in_log = [one.model_dump(mode="json") for one in an_entry().facts]
    found = with_log(evidence(), *(f"line {n}" for n in range(after)))
    save(tmp_path, an_entry(facts=only_in_log), found)
    assert load_about(tmp_path / ANSWERS, ID).difficulty == difficulty


def test_only_the_failing_task_and_facts_that_name_the_cause_make_it_direct(
    tmp_path: Path,
) -> None:
    other = an_entry(failing_task="transform_lakehouse.silver")
    nobody = an_entry(failing_task=None, expected_difficulty="indirect")
    facts = [one.model_dump(mode="json") for one in an_entry().facts]
    facts[0]["searches"] = facts[0]["searches"][1:]  # The record alone.
    for entry in (other, nobody, an_entry(facts=facts)):
        save(tmp_path, entry)
        assert load_about(tmp_path / ANSWERS, ID).difficulty == "indirect"
    save(tmp_path, healthy())
    assert load_about(tmp_path / ANSWERS, "INC-0002").difficulty is None


def test_the_log_of_an_attempt_that_succeeded_counts_too(tmp_path: Path) -> None:
    found = evidence()
    good = tuple(task.model_copy(update={"state": "success"}) for task in found.airflow_tasks)
    save(tmp_path, an_entry(), replace(found, airflow_tasks=good))
    assert load_about(tmp_path / ANSWERS, ID).difficulty == "direct"
