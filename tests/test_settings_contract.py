"""The settings contract, and what ``ready`` says about each half."""

import json
import warnings
from pathlib import Path
from typing import Any

import pytest

from evals.catalogue import FAILURE_KINDS, HEALTHY, Entry, load_entry
from evals.produce.__main__ import main
from evals.settings import CONTRACT, follows, settings_of
from evals.split import MISSING, PUBLIC, Places
from pipeline_oncall_agent.schema import FormatError

MARKER = "leakword"  # In the settings of a hidden entry: no output may repeat it.
MODEL = {"schema": "some_schema", "model": "some_mart"}
CHANGE = {**MODEL, "source_table": "a_table", "good_builds_before": 1}
CORRECTED = {"corrected_date": "2026-12-03", "table": "a_table"}
# Invented settings that follow the contract, for each of the 20 failures.
SOUND: dict[int, dict[str, Any]] = {
    1: {"table": "a_table"},
    2: {"table": "a_table"},
    3: {"source": "bioguardia_ops", "hours_past_the_deadline": 5},
    4: {"source": "bioguardia_finance", "hours_past_the_deadline": 5},
    5: {**CORRECTED, "extra_column": "a_column"},
    6: {**MODEL, "table": "a_table", "column": "a_column", "new_type": "decimal(12,2)"},
    7: {**CORRECTED, "records_missing": 4},
    8: {"table": "zones"},
    9: {"source": "bioguardia_ops"},
    10: {"hours_down": 5},
    11: {"hours_down": 5, "heap_mb": 300},
    12: {"task": "a_dag.a_task", "full": "work volume"},
    13: {"hours_down": 5},
    14: {"rotated_after_task": "a_dag.a_task"},
    15: {**CHANGE, "change": "left join a => join a"},
    16: {**CHANGE, "change": "a > 1 => a > 2"},
    17: {"layer": "bronze", "table": "a_table", "rows_removed": 4},
    18: {"layer": "silver", "table": "a_table", "rows_repeated": 4},
    19: {"stopped_hours": 5, "signal": "SIGKILL"},
    20: {"stopped_hours": 6, "retention_hours": 5},
}


def entry(number: int, parameters: dict[str, Any], seed: int = 5, day: str = "2026-12-05") -> Entry:
    fails = number <= 20
    raw = {
        "incident_id": f"INC-{seed:02x}{number:02x}",
        "scenario": number,
        "kind": FAILURE_KINDS[(number - 1) // 2] if fails else HEALTHY,
        "question": "Why?",
        "cause": "file_corrupt" if fails else "healthy",
        "object": {"kind": "table", "name": "bronze.a_table"} if fails else None,
        "origin": "injected" if fails else "normal",
        "facts": [
            {"fact": "A.", "names_cause": fails, "searches": [{"log": "a.b", "pattern": "c"}]}
        ],
        "failing_task": None,
        "expected_difficulty": "indirect" if fails else None,
        "affected_from": ["bronze.a_table"] if fails else [],
        "needs": [],
        "settings": {"seed": seed, "export_date": day, "parameters": parameters},
    }
    return Entry.model_validate_json(json.dumps(raw))


def write(folder: Path, *entries: Entry) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for one in entries:
        (folder / f"{one.incident_id}.json").write_text(one.model_dump_json())


@pytest.fixture
def places(tmp_path: Path) -> Places:
    """Two made-up halves: the first of each pair of failures, and the second."""
    made = Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")
    halves = [
        [entry(n, SOUND.get(n, {}), seed) for n in range(first, 25, 2)]
        for first, seed in ((1, 5), (2, 6))
    ]
    write(made.public, *halves[0])
    write(made.hidden, *halves[1])
    hashes = {one.incident_id: "0" * 64 for one in halves[1]}
    made.kept_aside.write_text(json.dumps({"hashes": hashes, "corrections": []}))
    return made


def ready(places: Places, capfd: pytest.CaptureFixture[str]) -> tuple[int, str, list[str]]:
    code = main(["ready"], places)
    output = "".join(capfd.readouterr())
    assert MARKER not in output
    *public, half = output.splitlines()
    hidden = [path.stem for path in places.hidden.iterdir()] if places.hidden.exists() else []
    assert not any(id_ in output for id_ in hidden)
    return code, half, public


def test_the_contract_covers_the_20_failures_and_no_healthy_run() -> None:
    assert set(CONTRACT) == set(SOUND) == set(range(1, 21))
    for number, parameters in SOUND.items():
        assert settings_of(entry(number, parameters)) is not None
    assert settings_of(entry(21, {"anything": 1})) is None


@pytest.mark.parametrize("number", SOUND)
def test_a_missing_an_unknown_and_a_mistyped_setting_are_refused(number: int) -> None:
    sound = SOUND[number]
    for name in sound:
        assert not follows(entry(number, {k: v for k, v in sound.items() if k != name}))
        assert not follows(entry(number, {**sound, name: ""}))
    assert not follows(entry(number, {**sound, "another": 1}))


@pytest.mark.parametrize(
    ("number", "change", "field"),
    [
        (5, {"corrected_date": "2026-12-05"}, "corrected_date"),
        (7, {"corrected_date": "2026-11-27"}, "corrected_date"),
        (5, {"extra_column": "Not One Word"}, "extra_column"),
        (5, {"extra_column": "injected_flag"}, "extra_column"),
        (6, {"new_type": "varchar"}, "new_type"),
        (8, {"table": "planting_lots"}, "table"),
        (15, {"change": f"{MARKER} in place of a left join"}, "change"),
        (16, {"change": f"{MARKER} => {MARKER}"}, "change"),
        (16, {"change": "a => b => c"}, "change"),
        (17, {"other_source": "a_source"}, "other_mart"),
        (18, {"other_mart": "a_schema.a_mart"}, "other_source"),
        (20, {"retention_hours": 6}, "stopped_hours"),
    ],
)
def test_an_error_names_the_setting_and_not_its_value(
    number: int, change: dict[str, Any], field: str
) -> None:
    with pytest.raises(FormatError) as caught:
        settings_of(entry(number, {**SOUND[number], **change}))
    message = str(caught.value)
    assert field in message
    assert not any(str(value) in message for value in change.values() if value != 6)
    assert MARKER not in message


@pytest.mark.parametrize(
    "name", ["planted_on", "planted_month", "lots_planted", "seedlings_planted", "default_flag"]
)
def test_a_name_of_the_platform_is_not_a_telling_word(name: str) -> None:
    assert follows(entry(5, {**SOUND[5], "extra_column": name}))


@pytest.mark.parametrize(
    "word",
    [
        "planted",
        "planted_one",
        "plots_planted",
        "defect_flag",
        "inc_c7aa",
        "x_poa36",
        "odp_217",
        "a_fault",
    ],
)
def test_a_telling_word_is_refused(word: str) -> None:
    assert not follows(entry(5, {**SOUND[5], "extra_column": word}))
    assert not follows(entry(16, {**SOUND[16], "change": f"a => a -- {word.upper()}"}))


def test_both_names_of_another_source_are_accepted() -> None:
    other = {"other_source": "a_source", "other_mart": "a_schema.a_mart"}
    assert follows(entry(17, {**SOUND[17], **other}))


def test_ready_answers_per_public_id_and_once_for_the_kept_aside_half(
    places: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    code, half, public = ready(places, capfd)
    assert code == 0
    assert half == "the kept-aside half is ready: yes"
    assert len(public) == 12
    assert all(line.endswith(": ready") for line in public)


def test_ready_says_the_same_no_whatever_is_wrong_in_the_kept_aside_half(
    places: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    first = min(places.hidden.iterdir())
    sound = first.read_text()
    number = load_entry(first).scenario
    wrong = [
        entry(number, {MARKER: 1}, 6).model_dump_json(),
        entry(number, {**SOUND[number], "table": f"{MARKER} x"}, 6).model_dump_json(),
        entry(number, SOUND[number], 6, "2026-12-05").model_dump_json().replace("Why?", ""),
        f"{{{MARKER}",
        None,
    ]
    for text in wrong:
        first.unlink() if text is None else first.write_text(text)
        code, half, public = ready(places, capfd)
        assert (code, half) == (1, "the kept-aside half is ready: no")
        assert len(public) == 12
    # Python warns about this pattern, and the warning would show where it is odd.
    first.write_text(sound.replace('"pattern":"c"', '"pattern":"abc[[a]"'))
    assert first.read_text() != sound
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        assert ready(places, capfd)[0] == 0
    assert not seen
    for path in places.hidden.iterdir():
        path.unlink()
    places.hidden.rmdir()
    assert ready(places, capfd)[:2] == (1, half)
    places.private.rmdir()
    code, last, public = ready(places, capfd)
    assert (code, last, len(public)) == (1, f"failed: {MISSING}", 12)


BUILD, HOURLY = "transform_lakehouse.dbt_build", "telemetry_bronze_hourly.landing_report"
# What ``check`` accepts as the failing task, beside none. The others do not look at it.
TASKS = {
    **{6: BUILD, 9: "ingest_bioguardia_ops.land_drop", 14: BUILD, 15: None, 16: BUILD},
    **{17: "transform_lakehouse.bronze_checks", 18: "transform_lakehouse.silver_checks"},
    **dict.fromkeys((10, 13, 19, 20), HOURLY),
}


@pytest.mark.parametrize("number", range(1, 21))
def test_ready_wants_the_failing_task_that_the_check_accepts(
    places: Places, capfd: pytest.CaptureFixture[str], number: int
) -> None:
    sound = entry(number, SOUND.get(number, {}), 5 if number % 2 else 6)
    folder = places.public if number % 2 else places.hidden
    others = {*TASKS.values(), None, f"{MARKER}.a_task"}
    for task in others:
        write(folder, sound.model_copy(update={"failing_task": task}))
        fits = number not in TASKS or task in (None, TASKS[number])
        code, half, public = ready(places, capfd)
        assert code == (0 if fits else 1)
        assert half.endswith("yes" if fits or number % 2 else "no")
        wrong = f"failed: {sound.incident_id}: failing_task: is not the one that the check wants"
        assert (wrong in public) == (not fits and number % 2 == 1)
        assert len(public) == 12


def test_ready_names_what_is_wrong_in_a_public_entry(
    places: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    write(places.public, entry(1, {}, 5))
    (places.public / "INC-0503.json").rename(places.public / "INC-0502.json")
    code, half, public = ready(places, capfd)
    assert code == 1
    assert half.endswith("yes")
    assert public[:2] == [
        "failed: INC-0501: settings: table: Field required",
        "failed: INC-0502.json: incident_id: is not the name of the file",
    ]


def test_the_public_entries_follow_the_contract() -> None:
    entries = [load_entry(path) for path in sorted(PUBLIC.iterdir())]
    assert entries
    assert [one.incident_id for one in entries if not follows(one)] == []
