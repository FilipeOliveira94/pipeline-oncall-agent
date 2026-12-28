"""The failures of the batch steps, on a stand-in for the stack."""

import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from evals.produce import batch
from evals.produce.batch import STEP_FAULTS
from evals.produce.files import FaultError
from evals.produce.incident import FAULTS, NOT_YET, Incidents, outcome
from evals.produce.lab import StatementEnded, Step
from evals.settings import CONTRACT as SETTINGS
from evals.split import Places
from tests.lab_standin import CONTRACT, FILES, LOTS, MART, REFRESH, SQL, FakeLab
from tests.produce_standin import ROW, bucket
from tests.test_settings_contract import SOUND, entry, write

GOLD = {"schema": "some_schema", "model": "some_mart"}
LOST = {**GOLD, "source_table": "planting_lots", "good_builds_before": 1}
PARAMETERS: dict[int, dict[str, Any]] = {
    6: {**GOLD, "table": "planting_lots", "column": "area_ha", "new_type": "string"},
    9: {"source": "bioguardia_ops"},
    14: {"rotated_after_task": f"{REFRESH}.silver_checks"},
    15: {**LOST, "change": "left join b => join b"},
    16: {**LOST, "change": "select * => select distinct *"},
    17: {"layer": "bronze", "table": "planting_lots", "rows_removed": 3},
    18: {"layer": "silver", "table": "planting_lots", "rows_repeated": 3},
}
BUILD, OTHER = "dbt-build", "bioguardia_finance.fine_payments"
OWN_TESTS = {
    6: [("column_types", ["some_schema.some_mart"])],
    16: [("unique", ["some_schema.some_mart"]), ("test", ["a.b", "some_schema.some_mart"])],
}


def failed(step: str, error: str, message: str = "") -> Step:
    return Step(step, "failed", error, message)


GOOD_BUILD = Step(BUILD, "ran", None, None)
BRONZE = "bronze checks failed for bioguardia_ops.planting_lots"
SILVER = BRONZE.replace("bronze", "silver")
# How the run ends, and other ends that the check has to refuse.
ENDS: dict[int, tuple[str, list[Step], list[list[Step]]]] = {
    6: ("failed", [failed(BUILD, "dbt_test_failed")] * 3, [[failed(BUILD, "trino_unavailable")]]),
    9: ("failed", [], []),
    14: (
        "failed",
        [failed(BUILD, "trino_login")] * 3,
        [
            [failed(BUILD, "trino_login"), failed(BUILD, "trino_unavailable")],
            [failed("dbt-reconcile", "trino_login")],
        ],
    ),
    15: ("success", [GOOD_BUILD], []),
    16: ("failed", [failed(BUILD, "dbt_test_failed", "a")] * 3, [[failed(BUILD, "dbt_error")]]),
    17: (
        "failed",
        [failed("bronze-checks", "check_failed", BRONZE)],
        [
            [failed("bronze-checks", "check_failed", f"{BRONZE}, {OTHER}")],
            [failed("bronze-checks", "check_failed", f"bronze checks failed for {OTHER}")],
            [failed("silver", "check_failed", BRONZE)],
        ],
    ),
    18: (
        "failed",
        [failed("silver-checks", "check_failed", SILVER)],
        [[failed("silver-checks", "check_failed", f"{SILVER}_2")]],
    ),
}


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    now = iter(range(10**9))
    monkeypatch.setattr(batch, "_sleep", lambda seconds: None)
    monkeypatch.setattr(batch, "_clock", lambda: next(now))


def lab_for(number: int | None = None) -> FakeLab:
    lab = FakeLab()
    if number in (15, 16):  # Made between two runs.
        lab.waiting[REFRESH] = {}
    return lab


@pytest.fixture
def lab(request: pytest.FixtureRequest) -> FakeLab:
    case = getattr(request.node, "callspec", None)
    return lab_for(case and case.params.get("number"))


@pytest.fixture
def incidents(tmp_path: Path, lab: FakeLab) -> Incidents:
    places = Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")
    write(places.public, *(entry(n, parameters) for n, parameters in PARAMETERS.items()))
    write(places.hidden, *(entry(n, parameters, 6) for n, parameters in PARAMETERS.items()))
    hashes = {f"INC-06{n:02x}": "0" * 64 for n in (*PARAMETERS, 1, 2, 3, 4, 5)}  # 12 ids.
    places.kept_aside.write_text(json.dumps({"hashes": hashes, "corrections": []}))
    return Incidents(bucket(), places, saved=tmp_path / "saved", lab=lab)


def say(incidents: Incidents, action: str, number: int, seed: int = 5) -> str:
    ok, line = outcome(incidents, action, f"INC-{seed:02x}{number:02x}")
    assert ok == line.endswith(": ok")
    assert ROW not in line
    return line.partition(": ")[2]


def finish(lab: FakeLab, number: int, steps: list[Step] | None = None) -> None:
    """The run ends, as the platform's own records would say it."""
    state, right, _ = ENDS[number]
    lab.broken = list(OWN_TESTS.get(number, []))
    if number in (15, 16):
        lab.later_runs = ["the_next_run"]
        lab.builds.append("the_next_run")
        lab.mart_rows = 7
    if number == 9:
        lab.at["ingest_bioguardia_ops"] = (1, "failed")
    lab.end(state, *(right if steps is None else steps), run=(*lab.later_runs, "a_run")[0])


def change(incidents: Incidents, number: int, **parameters: Any) -> None:
    write(incidents.places.public, entry(number, {**PARAMETERS[number], **parameters}))


@pytest.mark.parametrize("number", STEP_FAULTS)
def test_a_failure_is_absent_then_made_then_found_then_gone(
    incidents: Incidents, lab: FakeLab, number: int
) -> None:
    before = lab.state()
    assert "not started" in say(incidents, "check", number)
    assert say(incidents, "start", number) == "ok"
    note = json.loads(next(incidents.saved.glob("*/note.json")).read_text())
    assert lab.state() != before
    held = number not in (15, 16)
    assert ("held" in lab.changes, lab.changes[-1] == "resumed") == (held, held)
    assert "not ended" in say(incidents, "check", number) or number in (15, 16)
    finish(lab, number)
    assert say(incidents, "check", number) == "ok"
    assert "undo it first" in say(incidents, "start", number)

    assert say(incidents, "undo", number) == "ok"
    assert lab.state() == before
    assert not list(incidents.saved.iterdir())
    assert "not started" in say(incidents, "undo", number)
    with pytest.raises(FaultError):  # The same check, now that the failure is gone.
        batch.confirm(STEP_FAULTS[number], entry(number, PARAMETERS[number]), lab, note)


@pytest.mark.parametrize("number", STEP_FAULTS)
def test_a_start_or_an_undo_that_is_killed_can_be_undone(
    incidents: Incidents, lab: FakeLab, number: int
) -> None:
    """At each change. The stand-in then answers nothing, so nothing undoes itself."""
    assert say(incidents, "start", number) == "ok"
    in_start = list(lab.changes)
    say(incidents, "undo", number)
    for action, changes in (("start", in_start), ("undo", lab.changes[len(in_start) :])):
        for limit, name in enumerate(changes):
            fresh = lab_for(number)
            object.__setattr__(incidents, "lab", fresh)
            before = fresh.state()
            if action == "undo":
                assert say(incidents, "start", number) == "ok"
            fresh.limit = len(fresh.changes) + limit
            assert say(incidents, action, number) == "failed: ConnectionError"
            fresh.revive()
            if name.startswith("wrote"):  # The statement was sent, and could still arrive.
                assert "may still arrive" in say(incidents, "undo", number)
                shutil.rmtree(incidents.saved)
                continue
            assert say(incidents, "undo", number) == "ok", (action, limit)
            assert fresh.state() == before, (action, limit)


@pytest.mark.parametrize("number", [17, 18])
def test_a_statement_that_trino_refuses_leaves_nothing(
    incidents: Incidents, lab: FakeLab, number: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = lab.state()

    def refuse(table: str, rows: list[Any]) -> None:
        raise StatementEnded("a Trino statement failed")

    monkeypatch.setattr(lab, "_write", refuse)
    assert say(incidents, "start", number) == "failed: a Trino statement failed"
    assert lab.state() == before
    assert not list(incidents.saved.iterdir())


@pytest.mark.parametrize("number", [17, 18])
def test_a_change_that_arrived_after_the_start_was_killed_is_undone(
    incidents: Incidents, lab: FakeLab, number: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    before, write_rows = lab.state(), lab._write

    def write_and_die(table: str, rows: list[Any]) -> None:
        write_rows(table, rows)
        lab.limit = len(lab.changes)
        lab._change("next")

    monkeypatch.setattr(lab, "_write", write_and_die)
    assert say(incidents, "start", number) == "failed: ConnectionError"
    lab.revive()
    assert lab.state() != before
    assert say(incidents, "undo", number) == "ok"
    assert lab.state() == before


@pytest.mark.parametrize("number", STEP_FAULTS)
def test_a_run_that_ended_in_another_way_does_not_pass(
    incidents: Incidents, lab: FakeLab, number: int
) -> None:
    state, right, others = ENDS[number]
    assert say(incidents, "start", number) == "ok"
    for steps in others:
        finish(lab, number, steps)
        assert "did not end the way" in say(incidents, "check", number)
    finish(lab, number)
    lab.end({"failed": "success", "success": "failed"}[state], *right, run=[*lab.states][0])
    assert "did not end the way" in say(incidents, "check", number)
    finish(lab, number)
    assert say(incidents, "check", number) == "ok"
    # The entry names the task that fails: the run has to agree with it.
    other = entry(number, PARAMETERS[number]).model_copy(update={"failing_task": "a_dag.a_task"})
    write(incidents.places.public, other)
    assert "another task" in say(incidents, "check", number)


SPOILED: list[tuple[int, str, Callable[[FakeLab], Any]]] = [
    (6, "not as the start", lambda lab: lab.files.pop(SQL) and lab.files.update({CONTRACT: b""})),
    (9, "did not stay down", lambda lab: lab.start("minio")),
    (9, "did not stay down", lambda lab: lab.down_since.update(minio="11:00")),
    (14, "still accepted", lambda lab: lab.hand_out_login()),
    (15, "not as the start", lambda lab: lab.files.update({SQL: b"select 1"})),
    (15, "no build has used", lambda lab: lab.builds.pop()),
    (15, "as many rows", lambda lab: setattr(lab, "mart_rows", 10)),
    (15, "still has to build", lambda lab: setattr(lab, "waits", True)),
    (15, "weekly", lambda lab: setattr(lab, "reconciled", True)),
    (6, "another test", lambda lab: lab.broken.append(("not_null", ["some_schema.some_mart"]))),
    (6, "another test", lambda lab: lab.broken.append(("column_types", ["some_schema.other"]))),
    (16, "no build has used", lambda lab: lab.later_runs.clear()),
    (16, "does not read", lambda lab: lab.broken.append(("unique", ["some_schema.other"]))),
    (16, "does not read", lambda lab: lab.broken.clear()),
    (17, "number of rows", lambda lab: lab.rows[f"bronze.{LOTS}"].pop()),
    (17, "check is not open", lambda lab: lab.open.clear()),
    (18, "number of rows", lambda lab: lab.rows[f"silver.{LOTS}"].pop()),
    (18, "check is not open", lambda lab: lab.open.clear()),
]


@pytest.mark.parametrize(("number", "says", "spoil"), SPOILED)
def test_a_failure_that_is_no_longer_in_place_is_noticed(
    incidents: Incidents, lab: FakeLab, number: int, says: str, spoil: Callable[[FakeLab], Any]
) -> None:
    assert say(incidents, "start", number) == "ok"
    finish(lab, number)
    assert say(incidents, "check", number) == "ok"
    spoil(lab)
    assert says in say(incidents, "check", number)


# The stack is not as the failure needs it, or the settings name what the platform lacks.
REFUSED: list[tuple[int, str, Callable[[FakeLab], Any] | dict[str, Any]]] = [
    *(
        (n, "has to be paused", lambda lab: [one.clear() for one in lab.waiting.values()])
        for n in (6, 9, 14, 17, 18)
    ),
    (17, "has to be paused", lambda lab: lab.paused.update({REFRESH: False})),
    (17, "has to be paused", lambda lab: lab.waiting[REFRESH].update(a_run="running")),
    (17, "has to be paused", lambda lab: lab.waiting[REFRESH].update(other="queued")),
    (15, "has not ended", lambda lab: lab.waiting[REFRESH].update(other="queued")),
    (14, "ended already", lambda lab: lab.at.update({REFRESH: (5, "queued")})),
    (17, "did not end well", lambda lab: lab.outcomes.update(bronze="up_for_retry")),
    (9, "log", lambda lab: setattr(lab, "logs_saved", False)),
    (15, "good builds", lambda lab: lab.builds.clear()),
    (15, "exactly once", lambda lab: lab.files.update({SQL: b"select 1"})),
    (16, "exactly once", lambda lab: lab.files.update({SQL: b"select * from (select * from a)"})),
    (15, "no such model", lambda lab: lab.files.pop(SQL)),
    (17, "fewer rows", lambda lab: lab.rows[f"bronze.{LOTS}"].clear()),
    (17, "check is not open", lambda lab: lab.open.clear()),
    (17, "number of rows", lambda lab: lab.open.update({f"bronze.{LOTS}": 99})),
    (18, "check is not open", lambda lab: lab.open.clear()),
    (6, "would not fail", {"new_type": "decimal(8,2)"}),
    (6, "no such column", {"column": "no_such"}),
    (6, "no such column", {"model": "no_such"}),
    (6, "no such column", {"model_column": "no_such"}),
    (6, "no such table", {"table": "no_such"}),
    (14, "right before", {"rotated_after_task": "other_dag.silver_checks"}),
    (14, "right before", {"rotated_after_task": f"{REFRESH}.silver"}),
    (15, "good builds", {"good_builds_before": 2}),
    (17, "fewer rows", {"rows_removed": 10}),
    (18, "fewer rows", {"rows_repeated": 10}),
]


@pytest.mark.parametrize(("number", "says", "wrong"), REFUSED)
def test_a_start_that_cannot_work_is_refused_and_leaves_nothing(
    incidents: Incidents, lab: FakeLab, number: int, says: str, wrong: Any
) -> None:
    if isinstance(wrong, dict):
        change(incidents, number, **wrong)
    else:
        wrong(lab)
    before = lab.state()
    assert says in say(incidents, "start", number)
    assert lab.state() == before
    assert not incidents.saved.exists() or not list(incidents.saved.iterdir())


@pytest.mark.parametrize(
    ("column", "new_type", "contract", "declared"),
    [
        ("area_ha", "string", "    type: string\n    nullable", "area_ha: varchar\n"),
        (
            "area_ha",
            "decimal(12,3)",
            "    type: decimal\n    precision: 12\n    scale: 3\n    nullable",
            "area_ha: decimal(12,3)\n",
        ),
        ("lot_id", "integer", "    type: integer\n    nullable", "lot_id: bigint\n"),
    ],
)
def test_only_the_type_of_that_column_changes(
    incidents: Incidents, lab: FakeLab, column: str, new_type: str, contract: str, declared: str
) -> None:
    change(incidents, 6, column=column, new_type=new_type)
    assert say(incidents, "start", 6) == "ok"
    text, mart = lab.files[CONTRACT].decode(), lab.files[MART].decode()
    assert f"  - name: {column}\n{contract}" in text
    # The limits of the old type are gone, and every other line is as it was.
    limits = ("type", "precision", "scale", "minimum", "references", "dataset", "field")
    old, new = FILES[CONTRACT].splitlines(), text.splitlines()
    assert all(line.strip().split(":")[0] in limits for line in old if line not in new)
    first, second = mart.split("- name: some_mart")
    assert first == FILES[MART].split("- name: some_mart")[0]
    assert declared in second
    assert len(second.splitlines()) == len(FILES[MART].split("- name: some_mart")[1].splitlines())


@pytest.mark.parametrize("built", [True, False])
def test_a_type_is_compared_with_the_mart_or_with_its_declaration(
    incidents: Incidents, lab: FakeLab, built: bool
) -> None:
    """`decimal` alone is declared: only the mart itself says which decimal it has."""
    first, second = FILES[MART].split("- name: some_mart")
    lab.files[MART] = f"{first}- name: some_mart{second.replace('(8,2)', '')}".encode()
    if not built:
        lab.not_built.add("some_schema.some_mart")
    change(incidents, 6, new_type="decimal(8,2)")
    assert "would not fail" in say(incidents, "start", 6)
    change(incidents, 6, new_type="decimal(12,2)")
    assert (say(incidents, "start", 6) == "ok") == built


def test_the_rows_are_of_the_newest_export_of_the_day(incidents: Incidents, lab: FakeLab) -> None:
    before = {table: list(rows) for table, rows in lab.rows.items()}
    say(incidents, "start", 17)
    bronze, silver = f"bronze.{LOTS}", f"silver.{LOTS}"
    assert set(before[bronze]) - set(lab.rows[bronze]) == {("2026-12-05-v2", n) for n in (6, 7, 8)}
    note = next(incidents.saved.glob("*/note.json")).read_text()
    assert set(json.loads(note)) == {
        *("scenario", "since", "files", "before", "dag", "run", "task"),
        *("table", "execution", "rows", "snapshot", "changed"),
    }
    say(incidents, "undo", 17)
    say(incidents, "start", 18)
    twice = [row for row in set(lab.rows[silver]) if lab.rows[silver].count(row) == 2]
    assert sorted(twice) == [("2026-12-05-v2", n) for n in (0, 1, 2)]


@pytest.mark.parametrize("number", [17, 18])
def test_an_undo_does_not_drop_what_others_wrote_since(
    incidents: Incidents, lab: FakeLab, number: int
) -> None:
    table = f"{PARAMETERS[number]['layer']}.{LOTS}"
    assert say(incidents, "start", number) == "ok"
    lab._write(table, [*lab.rows[table], ("2026-12-06-v1", 0)])
    before = lab.state()
    assert "take the stack down" in say(incidents, "undo", number)
    assert lab.state()[2] == before[2]
    assert list(incidents.saved.iterdir())


def test_a_kept_aside_failure_shows_only_its_id_and_the_result(
    incidents: Incidents, capfd: pytest.CaptureFixture[str]
) -> None:
    for number in PARAMETERS:
        assert say(incidents, "start", number, seed=6) == NOT_YET
    missing = dict.fromkeys(set(SETTINGS) - set(FAULTS), FAULTS[1])
    whole = Incidents(
        incidents.store, incidents.places, {**FAULTS, **missing}, incidents.saved, FakeLab()
    )
    for number in PARAMETERS:
        lab = lab_for(number)
        object.__setattr__(whole, "lab", lab)
        assert say(whole, "check", number, seed=6) == "failed"
        assert say(whole, "start", number, seed=6) == "ok"
        assert say(whole, "check", number, seed=6) == "failed"
        finish(lab, number)
        assert say(whole, "check", number, seed=6) == "ok"
        assert not whole.saved.exists()  # The note names a table or a task.
        assert say(whole, "undo", number, seed=6) == "ok"
    assert "".join(capfd.readouterr()) == ""


def test_the_missing_scripts_are_the_ones_of_other_issues() -> None:
    assert set(FAULTS) == {1, 2, 3, 4, 5, 6, 7, 8, 9, 14, 15, 16, 17, 18}
    assert set(PARAMETERS) == set(STEP_FAULTS) <= set(SOUND)
