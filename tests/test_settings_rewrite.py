"""``evals.split rewrite``, on invented entries. Nothing of an entry may reach the output.

The command runs as its own process, with a temporary folder as home and as working
directory. So no test can reach the real private folder, or the entries of this repo.
"""

import json
import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from evals.catalogue import HEALTHY, Entry, load_entry
from evals.produce.__main__ import main as produce
from evals.rules import Rules, follows_and_is_the_same, rewritten
from evals.split import MISSING, KeptAside, Places, main
from pipeline_oncall_agent.schema import parse
from tests.test_incident_split import MARKER, files, scenario
from tests.test_settings_contract import SOUND, TASKS

REPO = Path(__file__).parents[1]
REASON = "The settings follow the public contract"
DONE = (0, "rewritten, all hashes are new\n", "")
FAILED = (1, "failed: nothing was changed\n", "")
OLD_SQL = f"{MARKER} instead of a left join"
ODD_PATTERN = f"{MARKER}[[a]"  # Python warns about it: "Possible nested set".

Raw = dict[str, Any]


def old_name(name: str) -> str:
    return f"{MARKER}_{name}"


def old_settings(number: int) -> Raw:
    """The contract's settings under other names, with other values, and one too many."""
    old = {old_name(name): f"{MARKER} {value}" for name, value in SOUND[number].items()}
    if "change" in SOUND[number]:
        old[old_name("change")] = OLD_SQL
    return {**old, old_name("extra"): MARKER}


def rules() -> Raw:
    translated = {
        str(number): {
            "settings": {
                name: [{"own": old_name(name), "values": {f"{MARKER} {value}": value}}]
                for name, value in sound.items()
            },
            "drop": [old_name("extra")],
        }
        for number, sound in SOUND.items()
    }
    changes: Raw = {}
    for number in (15, 16):
        translated[str(number)]["settings"]["change"] = [{"own": old_name("change")}]
        # Another model for each, as both changes start from the same words.
        settings = translated[str(number)]["settings"]
        settings["model"][0]["values"] = {f"{MARKER} some_mart": f"mart_{number}"}
        changes[f"mart_{number}"] = {OLD_SQL: SOUND[number]["change"]}
    return {"scenarios": translated, "changes": changes}


def expected(number: int) -> Raw:
    return SOUND[number] | ({"model": f"mart_{number}"} if number in (15, 16) else {})


@pytest.fixture
def places(tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> Places:
    """Drawn in the places that the command uses when the folder is its home."""
    places = Places(
        tmp_path / "evals/incidents",
        tmp_path / "evals/kept_aside.json",
        tmp_path / ".local/share/pipeline-oncall-agent/heldout",
    )
    halves = {
        half: [scenario(number, half) for number in range(1, 25)]
        for half in ("development", "kept_aside")
    }
    for half in halves.values():
        for raw in half:
            number = raw["scenario"]
            day = "2026-12-05"  # The contract's corrected dates are just before it.
            raw["settings"] |= {
                "export_date": day,
                "parameters": old_settings(number) if number <= 20 else {MARKER: MARKER},
            }
            raw["facts"][0]["searches"][0]["pattern"] = ODD_PATTERN
            if raw["failing_task"]:
                raw["failing_task"] = TASKS.get(number, raw["failing_task"])
    prepared = tmp_path / "scenarios.json"
    prepared.write_text(json.dumps(halves))
    (tmp_path / "evals").mkdir()
    assert main(["draw", str(prepared)], places) == 0
    # The odd pattern is in every entry, and draw is silent about it too.
    assert "".join(capfd.readouterr()) == "drawn: 12 development and 12 kept-aside incidents\n"
    return places


def home(places: Places) -> Path:
    return places.public.parents[1]


def process(places: Places, *argv: str, patch: str = "") -> tuple[int, str, str]:
    run = "sys.exit(split.main(None, split.real_places()))"
    return python(places, "-c", f"import sys\nimport evals.split as split\n{patch}\n{run}", *argv)


def python(places: Places, *argv: str) -> tuple[int, str, str]:
    done = subprocess.run(  # noqa: S603 - our own code
        [sys.executable, "-W", "always", *argv],
        cwd=home(places),
        env={"HOME": str(home(places)), "PYTHONPATH": str(REPO), "PATH": os.environ["PATH"]},
        capture_output=True,
        text=True,
        check=False,
    )
    return done.returncode, done.stdout, done.stderr


def rewrite(places: Places, given: Raw | str | None, patch: str = "") -> tuple[int, str, str]:
    file = home(places) / "rules.json"
    if given is None:
        file.unlink(missing_ok=True)
    else:
        file.write_text(given if isinstance(given, str) else json.dumps(given))
    argv = ("rewrite", "--rules", "rules.json", "--reason", REASON)
    return process(places, *argv, patch=patch)


def entries(folder: Path) -> list[Entry]:
    return [load_entry(path) for path in sorted(folder.iterdir())]


def state(places: Places) -> dict[Path, bytes]:
    return files(places.private) | files(places.public.parent)


def kept_aside(places: Places) -> KeptAside:
    return parse(KeptAside, places.kept_aside.read_text(), "kept_aside.json")


def rehash(places: Places) -> None:
    """So that the command gets past the hashes, to what is wrong in the entry."""
    from evals.split import _hashes, _write

    committed = kept_aside(places)
    _write(places.kept_aside, committed.model_copy(update={"hashes": _hashes(places)}))


def without_settings(entry: Entry) -> Raw:
    raw = entry.model_dump(mode="json")
    del raw["settings"]["parameters"]
    return raw


@pytest.mark.filterwarnings("ignore:Possible nested set")
def test_a_good_run_is_complete(places: Places, capfd: pytest.CaptureFixture[str]) -> None:
    before = {
        entry.incident_id: entry for f in (places.public, places.hidden) for entry in entries(f)
    }
    old_hidden, old_secret = files(places.hidden), places.secret.read_text()
    old = kept_aside(places)
    given = rules()
    assert rewrite(places, given) == DONE

    after = {
        entry.incident_id: entry for f in (places.public, places.hidden) for entry in entries(f)
    }
    assert after.keys() == before.keys()
    for incident_id, entry in after.items():
        assert without_settings(entry) == without_settings(before[incident_id])
        if entry.kind == HEALTHY:
            assert entry == before[incident_id]
        else:
            assert entry.settings.parameters == expected(entry.scenario)

    now = kept_aside(places)
    assert not set(old.hashes.values()) & set(now.hashes.values())
    assert [(c.reason, c.hashes_before) for c in now.corrections] == [(REASON, old.hashes)]
    assert json.loads(old_secret)["salt"] != json.loads(places.secret.read_text())["salt"]
    saved = places.private / "before-1"
    assert {path.name for path in saved.iterdir()} == {"incidents", "secret.json", "rules.json"}
    assert {path.name: data for path, data in files(saved / "incidents").items()} == {
        path.name: data for path, data in old_hidden.items()
    }
    assert (saved / "secret.json").read_text() == old_secret
    assert json.loads((saved / "rules.json").read_text()) == given
    for path in saved.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0

    assert produce(["ready"], places) == 0
    assert "the kept-aside half is ready: yes" in capfd.readouterr().out
    # As somebody types them: each gives the folder of the home, and says when it is missing.
    typed = [("-m", "evals.split", "check"), ("-m", "evals.produce", "ready")]
    assert [python(places, *command)[0] for command in typed] == [0, 0]
    places.private.rename(places.private.with_name("elsewhere"))
    for command in typed:
        code, out, _ = python(places, *command)
        assert (code, out.splitlines()[-1]) == (1, f"failed: {MISSING}")


def first_failure(folder: Path) -> Entry:
    return next(entry for entry in entries(folder) if entry.kind != HEALTHY)


def amended(places: Places, which: int, **changes: object) -> None:
    file = home(places) / "changes.json"
    file.write_text(json.dumps({name.replace("__", "."): v for name, v in changes.items()}))
    argv = ("--scenario", str(which), "--set", "changes.json", "--reason", "The log changed.")
    assert process(places, "amend", *argv)[0] == 0


def _one_too_many(places: Places, given: Raw, number: int) -> None:
    given["scenarios"][str(number)]["drop"] = []


def _missing_setting(places: Places, given: Raw, number: int) -> None:
    rule = given["scenarios"][str(number)]
    name = next(iter(rule["settings"]))
    rule["drop"].append(old_name(name))
    rule["settings"][name] = [{"own": "not_there"}]


def _missing_rule(places: Places, given: Raw, number: int) -> None:
    del given["scenarios"][str(number)]


def _value_not_in_the_list(places: Places, given: Raw, number: int) -> None:
    rule = given["scenarios"][str(number)]
    rule["settings"][next(iter(rule["settings"]))][0]["values"] = {MARKER: MARKER}


def _sql_not_in_the_list(places: Places, given: Raw, number: int) -> None:
    given["changes"]["mart_15"] = {MARKER: SOUND[15]["change"]}


def _sql_in_the_right_form_but_not_in_the_list(places: Places, given: Raw, number: int) -> None:
    amended(places, 15, **{f"settings__parameters__{old_name('change')}": f"a => {MARKER}"})


def _sql_of_another_model(places: Places, given: Raw, number: int) -> None:
    change = SOUND[16]["change"]
    amended(places, 15, **{f"settings__parameters__{old_name('change')}": change})


def _wrong_type(places: Places, given: Raw, number: int) -> None:
    rule = given["scenarios"][str(number)]
    for sources in rule["settings"].values():
        sources[0]["values"] = dict.fromkeys(sources[0].get("values", {}), -1)


def _refused_by_the_contract(places: Places, given: Raw, number: int) -> None:
    rule = given["scenarios"][str(number)]
    for sources in rule["settings"].values():
        sources[0]["values"] = dict.fromkeys(sources[0].get("values", {}), f"a_defect_{MARKER}")


def _another_field(places: Places, given: Raw, number: int) -> None:
    rule = given["scenarios"][str(number)]
    rule["settings"]["question"] = [{"own": old_name("extra")}]
    rule["drop"] = []


def _no_export_date(places: Places, given: Raw, number: int) -> None:
    amended(places, number, settings__export_date=None)


def _broken_entry(places: Places, given: Raw, number: int) -> None:
    path = max(places.hidden.iterdir())
    path.write_text(json.dumps({"question": MARKER, MARKER: MARKER}))
    rehash(places)


def _changed_hash(places: Places, given: Raw, number: int) -> None:
    path = max(places.hidden.iterdir())
    path.write_text(path.read_text().replace(f"{MARKER}_kept", f"{MARKER}x_kept"))


Case = Callable[[Places, Raw, int], None]


@pytest.mark.filterwarnings("ignore:Possible nested set")
@pytest.mark.parametrize("half", ["public", "hidden"])
@pytest.mark.parametrize(
    "damage",
    [
        _one_too_many,
        _missing_setting,
        _missing_rule,
        _value_not_in_the_list,
        _sql_not_in_the_list,
        _sql_in_the_right_form_but_not_in_the_list,
        _sql_of_another_model,
        _wrong_type,
        _refused_by_the_contract,
        _another_field,
        _no_export_date,
        _broken_entry,
        _changed_hash,
    ],
)
def test_every_failure_looks_the_same_and_changes_nothing(
    places: Places, damage: Case, half: str
) -> None:
    given = rules()
    damage(places, given, first_failure(getattr(places, half)).scenario)
    before = state(places)
    assert rewrite(places, given) == FAILED
    assert state(places) == before


BREAKS_WHILE_WRITING = """
write, calls = split._write, []
def breaks(path, content):
    calls.append(path)
    if len(calls) == 20:
        path.write_text("half of it")
        raise OSError(content)
    write(path, content)
split._write = breaks
"""


@pytest.mark.parametrize(
    ("given", "patch"),
    [
        (None, ""),
        (f"{{{MARKER}", ""),
        ({MARKER: MARKER}, ""),
        (rules(), BREAKS_WHILE_WRITING),
    ],
    ids=["no rules", "broken rules", "other rules", "an error in the middle of writing"],
)
def test_a_failure_outside_the_entries_looks_the_same(
    places: Places, given: Raw | str | None, patch: str
) -> None:
    before = state(places)
    assert rewrite(places, given, patch) == FAILED
    assert state(places) == before


def test_these_tests_would_see_a_leak(places: Places) -> None:
    leaks = """
load = split.load_entry
def leaky(path):
    found = load(path)
    print(found)
    return found
split.load_entry = leaky
"""
    code, out, _ = rewrite(places, rules(), leaks)
    assert code == 0
    assert MARKER in out


@pytest.mark.filterwarnings("ignore:Possible nested set")
def test_no_command_prints_a_warning(places: Places) -> None:
    """Every entry has the odd pattern, and the process shows all warnings."""
    amended(places, 1, question="New?")
    code, _, err = process(places, "check")
    assert (code, err) == (0, "")
    changes = home(places) / "changes.json"
    argv = ("--scenario", "1", "--set", str(changes), "--reason", "The log changed.")
    assert process(places, "amend", *argv)[2] == ""
    assert rewrite(places, rules()) == DONE
    unprotected = "split._entries(split.real_places().hidden)"
    assert "Possible nested set" in process(places, "check", patch=unprotected)[2]


def test_draw_prints_no_warning(places: Places, tmp_path: Path) -> None:
    other = tmp_path / "other_home"
    other.mkdir()
    undrawn = Places(other / "evals/incidents", other / "evals/kept_aside.json", other / "private")
    drawn = "drawn: 12 development and 12 kept-aside incidents\n"
    assert process(undrawn, "draw", str(tmp_path / "scenarios.json")) == (0, drawn, "")


@pytest.mark.filterwarnings("ignore:Possible nested set")
def test_the_way_back_works_more_than_once(places: Places) -> None:
    before = files(places.hidden), places.secret.read_bytes()
    public = files(places.public.parent)
    doc = (REPO / "docs/incident-format.md").read_text()
    commands = doc.split("<!-- way back -->\n\n```bash\n")[1].split("```")[0]
    for _ in range(2):
        assert rewrite(places, rules()) == DONE
        subprocess.run(  # noqa: S603 - our own documentation
            ["/bin/bash", "-c", commands.replace("<n>", "1")],
            env={"HOME": str(home(places)), "PATH": os.environ["PATH"]},
            check=True,
        )
        for path, content in public.items():  # In the repo, git does this.
            path.write_bytes(content)
        assert (files(places.hidden), places.secret.read_bytes()) == before
        assert process(places, "check")[0] == 0
    assert len(list(places.private.glob("refused-*/before-1/rules.json"))) == 2


@pytest.mark.filterwarnings("ignore:Possible nested set")
def test_more_than_settings_is_noticed(places: Places) -> None:
    given = parse(Rules, json.dumps(rules()), "rules")
    before = first_failure(places.public)
    after = rewritten(before, given)
    assert follows_and_is_the_same(before, after)
    assert not follows_and_is_the_same(before, before)  # Does not follow the contract yet.
    seed = after.settings.model_copy(update={"seed": 9})
    for change in ({"question": "New?"}, {"facts": before.facts[:1]}, {"settings": seed}):
        assert not follows_and_is_the_same(before, after.model_copy(update=change))


def one(number: int, own: Raw, settings: Raw, drop: tuple[str, ...] = ()) -> Raw:
    """What the rules make of an entry's own settings."""
    raw = scenario(number, "development") | {"incident_id": "INC-00aa"}
    raw["settings"]["parameters"] = own
    entry = Entry.model_validate_json(json.dumps(raw))
    given = {"scenarios": {str(number): {"settings": settings, "drop": drop}}, "changes": {}}
    return rewritten(entry, parse(Rules, json.dumps(given), "rules")).settings.parameters


def test_a_setting_can_be_a_part_of_another() -> None:
    settings = {
        "schema": [{"own": "schema"}, {"own": "mart", "part": 0}],
        "model": [{"own": "model"}, {"own": "mart", "part": 1}],
    }
    split = {"schema": "gold", "model": "sales"}
    assert one(6, {"mart": "gold.sales"}, settings) == split
    assert one(6, split, settings) == split
    with pytest.raises(ValueError, match="unpack"):
        one(6, {"mart": "gold"}, settings)
    with pytest.raises(ValueError, match="no rule expects"):  # "sales" would be lost.
        one(6, {"mart": "gold.sales", "model": "other"}, settings)


def test_the_hours_of_a_long_stop_are_drawn_in_the_right_order() -> None:
    def hours(stopped: tuple[int, int], retention: tuple[int, int]) -> Raw:
        return {
            "stopped_hours": [{"own": "stopped_hours"}, {"between": stopped}],
            "retention_hours": [{"own": "retention_hours"}, {"between": retention}],
        }

    for _ in range(50):
        drawn = one(20, {}, hours((6, 9), (2, 5)))
        assert drawn["stopped_hours"] > drawn["retention_hours"]
    with pytest.raises(ValueError, match="overlap"):
        one(20, {}, hours((5, 9), (2, 5)))


def test_a_missing_number_is_drawn_from_its_range() -> None:
    settings = {"hours_down": [{"own": "hours_down"}, {"between": [2, 5]}]}
    assert one(10, {"hours_down": 9}, settings) == {"hours_down": 9}
    assert {one(10, {}, settings)["hours_down"] for _ in range(200)} == {2, 3, 4, 5}


def test_a_missing_optional_setting_is_left_out() -> None:
    settings = {"table": [{"own": "table"}], "other_mart": [{"own": "other_mart"}]}
    assert one(17, {"table": "a"}, settings) == {"table": "a"}


def test_an_unexpected_setting_is_never_lost_or_drawn_again() -> None:
    settings = {"hours_down": [{"own": "hours_down"}, {"own": "hours"}, {"between": [2, 5]}]}
    for own in ({"hour": 9}, {"hours_down": 9, "hours": 8}):
        with pytest.raises(ValueError, match="no rule expects"):
            one(10, own, settings)
    assert one(10, {"hour": 9, "hours": 8}, settings, ("hour",)) == {"hours_down": 8}


@pytest.mark.parametrize(
    ("name", "sources"),
    [
        ("table", [{"own": "table"}, {"between": [1, 2]}]),
        ("rows_removed", [{"own": "rows_removed"}, {"between": [1, 2]}]),
        ("rows_removed", [{"own": "rows_removed"}, {"fixed": 1}]),
        ("corrected_date", [{"own": "corrected_date"}, {"fixed": "2026-12-01"}]),
        ("other_mart", [{"own": "other_mart"}, {"fixed": "a.b"}]),
        ("change", [{"own": "change"}, {"fixed": "a => b"}]),
        ("hours_down", [{"between": [1, 2]}]),
        ("hours_down", [{"own": "hours_down"}, {"between": [3, 2]}]),
        ("hours_down", []),
    ],
)
def test_rules_refuse_a_source_that_the_plan_does_not_allow(name: str, sources: list[Raw]) -> None:
    given = {"scenarios": {"1": {"settings": {name: sources}}}, "changes": {}}
    with pytest.raises(ValueError, match="rules: "):
        parse(Rules, json.dumps(given), "rules")
