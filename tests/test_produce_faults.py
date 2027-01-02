"""The file faults on a bucket in memory, and what is printed about them."""

import datetime as dt
import json
import shutil
import warnings
from pathlib import Path
from typing import Any

import pytest

from evals.catalogue import RETIRED
from evals.produce.__main__ import main
from evals.produce.files import FAULTS, Fault, FaultError
from evals.produce.incident import NOT_YET, Incidents, outcome
from evals.produce.stack import StackError
from evals.settings import TELLING
from evals.split import MISSING, Places
from tests.produce_standin import DAY, add_drop, bucket
from tests.test_settings_contract import MARKER, SOUND, entry, write

PUBLIC, HIDDEN = "INC-05", "INC-06"  # Followed by the scenario: see entry().
CORRECTED = {"corrected_date": "2026-12-03", "table": "planting_lots"}
PARAMETERS: dict[int, dict[str, Any]] = {
    1: {"table": "planting_lots"},
    2: {"table": "fine_payments"},
    3: {"source": "bioguardia_ops", "hours_past_the_deadline": 12},
    4: {"source": "bioguardia_finance", "hours_past_the_deadline": 12},
    5: {**CORRECTED, "extra_column": "review_flag"},
    7: {**CORRECTED, "records_missing": 3},
    8: {"table": "species"},
}
# The objects that each fault changes, adds or removes, and no other.
OPS, OPS_BEFORE = f"bioguardia_ops/export_date={DAY}", "bioguardia_ops/export_date=2026-12-03"
FINANCE = f"bioguardia_finance/export_date={DAY}"
WHOLE = ("_SUCCESS", "_manifest.json", "planting_lots.csv.gz", "species.csv.gz")
TOUCHED = {
    1: {f"{OPS}/export_version=1/planting_lots.csv.gz"},
    2: {f"{FINANCE}/export_version=1/fine_payments.csv.gz"},
    3: {f"{OPS}/export_version=1/_SUCCESS"},
    4: {f"{FINANCE}/export_version=1/_SUCCESS"},
    5: {f"{OPS_BEFORE}/export_version=2/{name}" for name in WHOLE},
    7: {f"{OPS_BEFORE}/export_version=2/{name}" for name in WHOLE},
    8: {f"{OPS}/export_version=1/{name}" for name in WHOLE if "lots" not in name},
}


@pytest.fixture
def incidents(tmp_path: Path) -> Incidents:
    places = Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")
    write(places.public, *(entry(n, PARAMETERS.get(n, SOUND.get(n, {}))) for n in range(1, 25)))
    hidden = [entry(n, PARAMETERS.get(n, SOUND[n]), 6) for n in range(1, 13)]
    write(places.hidden, *hidden)
    hashes = {one.incident_id: "0" * 64 for one in hidden}
    places.kept_aside.write_text(json.dumps({"hashes": hashes, "corrections": []}))
    return Incidents(bucket(), places, saved=tmp_path / "saved")


def complete(incidents: Incidents) -> Incidents:
    """With a made-up script for each one that needs the whole stack."""
    empty = Fault(lambda entry, store: {}, lambda entry, store, now: None)
    faults = {**dict.fromkeys(set(range(1, 25)) - RETIRED, empty), **FAULTS}
    return Incidents(incidents.store, incidents.places, faults, incidents.saved)


@pytest.mark.parametrize("number", FAULTS)
def test_a_fault_is_absent_then_made_then_gone(incidents: Incidents, number: int) -> None:
    store, incident_id = incidents.store, f"{PUBLIC}{number:02x}"
    before = dict(store)
    subject = entry(number, PARAMETERS[number])
    with pytest.raises(FaultError):  # The check can fail: nothing is wrong yet.
        FAULTS[number].check(subject, store, dt.datetime.now(dt.UTC))

    assert outcome(incidents, "start", incident_id) == (True, f"{incident_id}: ok")
    assert {k for k in {*store, *before} if store.get(k) != before.get(k)} == TOUCHED[number]
    assert outcome(incidents, "check", incident_id) == (True, f"{incident_id}: ok")
    # Neutral names, columns and manifests. The search does find a telling word.
    seen = " ".join(
        k + (v.decode() if k.endswith(("json", "SS")) else "") for k, v in store.items()
    )
    assert not TELLING.search(seen)
    assert TELLING.search(f"{seen} injected_flag")

    for other in (incident_id, f"{PUBLIC}0{1 if number != 1 else 2}"):
        ok, line = outcome(incidents, "start", other)
        assert (ok, "undo it first" in line) == (False, True)
    assert outcome(incidents, "undo", incident_id) == (True, f"{incident_id}: ok")
    assert dict(store) == before
    assert not list(incidents.saved.iterdir())
    assert outcome(incidents, "undo", incident_id)[0] is False


@pytest.mark.parametrize("number", FAULTS)
def test_a_start_that_stops_halfway_undoes_itself(incidents: Incidents, number: int) -> None:
    before = dict(incidents.store)
    incidents.store.limit = len(TOUCHED[number]) - 1
    line = outcome(incidents, "start", f"{PUBLIC}{number:02x}")[1]
    assert line == f"{PUBLIC}{number:02x}: failed: ConnectionError"  # Its text has a row value.
    assert dict(incidents.store) == before
    assert not list(incidents.saved.iterdir())


def test_what_was_started_is_undone_without_its_entry(incidents: Incidents) -> None:
    before = dict(incidents.store)
    assert outcome(incidents, "start", f"{PUBLIC}01")[0] is True
    (incidents.places.public / f"{PUBLIC}01.json").write_text("{")
    assert outcome(incidents, "undo", f"{PUBLIC}01") == (True, f"{PUBLIC}01: ok")
    assert dict(incidents.store) == before


def test_a_planted_defect_is_checked_and_not_made(incidents: Incidents) -> None:
    planted = entry(2, PARAMETERS[2]).model_copy(update={"origin": "planted"})
    write(incidents.places.public, planted)
    before = dict(incidents.store)
    assert outcome(incidents, "start", f"{PUBLIC}02")[0] is False
    assert dict(incidents.store) == before
    del incidents.store[f"{FINANCE}/export_version=1/fine_payments.csv.gz"]
    before = dict(incidents.store)
    assert outcome(incidents, "start", f"{PUBLIC}02")[0] is True
    assert outcome(incidents, "undo", f"{PUBLIC}02")[0] is True
    assert dict(incidents.store) == before


def test_a_fault_needs_a_sound_drop_and_a_first_version(incidents: Incidents) -> None:
    store = incidents.store
    add_drop(store, "bioguardia_ops", dt.date(2026, 12, 3), version=2)
    before = dict(store)
    assert "second version" in outcome(incidents, "start", f"{PUBLIC}05")[1]
    del store[f"{OPS}/export_version=1/species.csv.gz"]
    assert all("sound" in outcome(incidents, "start", f"{PUBLIC}0{n}")[1] for n in (1, 3))
    del store[f"{OPS}/export_version=1/_SUCCESS"]
    # The finance drop can be held back, but the operations one did not arrive.
    assert "not sound" in outcome(incidents, "start", f"{PUBLIC}04")[1]
    assert set(before) - set(store) == {
        f"{OPS}/export_version=1/species.csv.gz",
        f"{OPS}/export_version=1/_SUCCESS",
    }


def test_the_deadline_must_have_passed_by_the_hours_of_the_entry(incidents: Incidents) -> None:
    del incidents.store[f"{OPS}/export_version=1/_SUCCESS"]
    # The day ends at 03:00 UTC. Then 2 hours to the release, 12 to the deadline, 12 more.
    late = dt.datetime(2026, 12, 7, 5, tzinfo=dt.UTC)
    check = FAULTS[3].check
    check(entry(3, PARAMETERS[3]), incidents.store, late)
    with pytest.raises(FaultError, match="deadline"):
        check(entry(3, PARAMETERS[3]), incidents.store, late - dt.timedelta(seconds=1))


def test_an_incident_without_a_script_or_an_id_is_refused(incidents: Incidents) -> None:
    incomplete = complete(incidents)
    del incomplete.faults[20]
    assert "no script" in outcome(incomplete, "start", f"{PUBLIC}14")[1]
    assert outcome(incidents, "start", "INC-ffff")[1] == "refused: there is no such incident"
    assert MARKER not in outcome(incidents, "start", f"../{MARKER}")[1]


@pytest.mark.parametrize("action", ["start", "check", "undo"])
def test_a_kept_aside_id_is_refused_unread_until_all_scripts_exist(
    incidents: Incidents, action: str
) -> None:
    for path in incidents.places.hidden.iterdir():
        path.unlink()  # The answer cannot depend on what is not there.
    for missing in (20, 21):  # A healthy run without one would always print "failed".
        incomplete = complete(incidents)
        del incomplete.faults[missing]
        for number in range(1, 13):
            answer = outcome(incomplete, action, f"{HIDDEN}{number:02x}")
            assert answer == (False, f"refused: {NOT_YET}")
    # With all of them it is accepted, and then its missing file is what fails.
    assert outcome(complete(incidents), action, f"{HIDDEN}01") == (False, f"{HIDDEN}01: failed")
    # Without the folder, only a public one works.
    shutil.rmtree(incidents.places.private)
    assert outcome(complete(incidents), action, f"{HIDDEN}01") == (False, f"refused: {MISSING}")
    assert outcome(complete(incidents), "start", f"{PUBLIC}01") == (True, f"{PUBLIC}01: ok")
    assert not incidents.places.private.exists()


def contents(folder: Path) -> dict[Path, bytes]:
    return {path: path.read_bytes() for path in folder.rglob("*") if path.is_file()}


@pytest.mark.parametrize("action", ["start", "check", "undo"])
@pytest.mark.parametrize("half", [PUBLIC, HIDDEN], ids=["public", "hidden"])
@pytest.mark.parametrize("number", sorted(RETIRED))
def test_a_retired_incident_is_named_and_changes_nothing(
    incidents: Incidents, capfd: pytest.CaptureFixture[str], number: int, half: str, action: str
) -> None:
    whole, incident_id = complete(incidents), f"{half}{number:02x}"
    store, files = dict(whole.store), contents(whole.places.public.parent)
    assert main([action, incident_id], whole.places, incidents=whole) == 1
    assert "".join(capfd.readouterr()) == f"{incident_id}: retired\n"
    assert dict(whole.store) == store
    assert contents(whole.places.public.parent) == files


def test_of_a_kept_aside_incident_only_the_id_and_the_result_are_shown(
    incidents: Incidents, capfd: pytest.CaptureFixture[str]
) -> None:
    whole = complete(incidents)
    before = dict(whole.store)
    for number in range(1, 11):
        incident_id = f"{HIDDEN}{number:02x}"
        for action in ("start", "check", "undo"):
            assert outcome(whole, action, incident_id) == (True, f"{incident_id}: ok")
            assert not whole.saved.exists()  # The saved copy names the table.
    assert dict(whole.store) == before

    def failing(error: BaseException) -> Fault:
        def fail(*_: object) -> Any:
            raise error

        return Fault(fail, fail)

    path, incident_id = whole.places.hidden / f"{HIDDEN}01.json", f"{HIDDEN}01"
    sound = path.read_text()
    wrong = [f"{{{MARKER}", entry(1, {MARKER: 1}, 6).model_dump_json(), None]
    errors = [RuntimeError(MARKER), StackError(MARKER), FaultError(MARKER), KeyboardInterrupt()]
    for text, error in [*((t, None) for t in wrong), *((sound, e) for e in errors)]:
        path.unlink(missing_ok=True)
        if text is not None:
            path.write_text(text)
        if error is not None:
            whole.faults[1] = failing(error)
        assert outcome(whole, "start", incident_id) == (False, f"{incident_id}: failed")
    assert "".join(capfd.readouterr()) == ""
    assert MARKER in (whole.places.private / "failures.log").read_text()
    # Python warns about this pattern, and the warning would show where it is odd.
    path.write_text(sound.replace('"pattern":"c"', '"pattern":"abc[[a]"'))
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        outcome(whole, "check", incident_id)
    assert not seen
