"""The catalogue and the kept-aside split, on invented scenarios in a temporary folder."""

import copy
import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from evals.catalogue import FAILURE_KINDS, HEALTHY, RETIRED, Entry, hard, is_a_half, load_entry
from evals.split import KEPT_ASIDE, PUBLIC, KeptAside, Places, main, split
from pipeline_oncall_agent.schema import parse

# In every field that can hold it: no output or error may repeat it.
MARKER = "leakword"
HARD = (5, 7, 10, 11, 13, 15, 20)
SEEDS = {"development": 101, "kept_aside": 202}


def scenario(number: int, half: str) -> dict[str, Any]:
    failure = number <= 20
    is_hard = number in HARD
    word = f"{MARKER}_{half}_{number}"
    return {
        "scenario": number,
        "kind": FAILURE_KINDS[(number - 1) // 2] if failure else HEALTHY,
        "question": f"{word}?",
        "cause": "file_corrupt" if failure else "healthy",
        "object": {"kind": "table", "name": f"bronze.{word}"} if failure else None,
        "origin": "injected" if failure else "normal",
        "facts": [
            {
                "fact": word,
                "names_cause": failure,
                "searches": [
                    {"log": word, "pattern": word},
                    {"file": "step_runs", "where": {"step": word, "status": ["failed", word]}},
                ],
            },
            {
                "fact": f"{word} second",
                "names_cause": False,
                "searches": [{"file": "dataset_runs", "where": {"dataset": word}}],
            },
        ],
        "failing_task": f"{word}.task" if failure and not is_hard else None,
        "expected_difficulty": ("indirect" if is_hard else "direct") if failure else None,
        "affected_from": [f"gold.{word}*"] if failure else [],
        "needs": ["ODP-1"],
        "settings": {
            "seed": SEEDS[half],
            "export_date": "2026-12-01",
            "parameters": {"table": word, "hours": number},
        },
    }


def scenarios() -> dict[str, list[dict[str, Any]]]:
    return {half: [scenario(number, half) for number in range(1, 25)] for half in SEEDS}


@pytest.fixture
def places(tmp_path: Path) -> Places:
    return Places(tmp_path / "incidents", tmp_path / "kept_aside.json", tmp_path / "private")


@pytest.fixture
def prepared(tmp_path: Path) -> Path:
    path = tmp_path / "scenarios.json"
    path.write_text(json.dumps(scenarios()))
    return path


@pytest.fixture
def drawn(places: Places, prepared: Path, capfd: pytest.CaptureFixture[str]) -> Places:
    assert main(["draw", str(prepared), "--keep", __file__], places) == 0
    out = "".join(capfd.readouterr())
    assert out == "drawn: 12 development and 12 kept-aside incidents\n"
    return places


def run(places: Places, capfd: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str]:
    code = main(argv, places)
    output = "".join(capfd.readouterr())
    assert MARKER not in output
    return code, output


def amend(
    places: Places, capfd: pytest.CaptureFixture[str], entry: Entry, **changes: object
) -> tuple[int, str]:
    file = places.public.parent / "changes.json"
    file.write_text(json.dumps({name.replace("__", "."): v for name, v in changes.items()}))
    which = ("--scenario", str(entry.scenario), "--set", str(file), "--reason", "The log changed.")
    return run(places, capfd, "amend", *which)


def entries(folder: Path) -> list[Entry]:
    return [load_entry(path) for path in sorted(folder.iterdir())]


def files(folder: Path) -> dict[Path, bytes]:
    return {path: path.read_bytes() for path in folder.rglob("*") if path.is_file()}


def kept_aside(places: Places) -> KeptAside:
    return parse(KeptAside, places.kept_aside.read_text(), "kept_aside.json")


def test_split_properties_hold_for_many_seeds() -> None:
    both = scenarios()
    seen = set()
    for number in range(60):
        halves = split(both["development"], both["kept_aside"], f"seed {number}")
        assert halves == split(both["development"], both["kept_aside"], f"seed {number}")
        public, hidden = halves
        assert is_a_half(public)
        assert is_a_half(hidden)
        assert (hard(public), hard(hidden)) == (3, 4)
        assert {entry.settings.seed for entry in public} == {SEEDS["development"]}
        assert {entry.settings.seed for entry in hidden} == {SEEDS["kept_aside"]}
        assert {entry.scenario for entry in (*public, *hidden)} == set(range(1, 25))
        assert len({entry.incident_id for entry in (*public, *hidden)}) == 24
        seen.add(tuple(entry.scenario for entry in hidden))
    assert len(seen) > 50


def test_draw_publishes_only_ids_and_hashes_of_the_kept_aside(drawn: Places) -> None:
    hidden = entries(drawn.hidden)
    committed = drawn.kept_aside.read_text()
    assert set(kept_aside(drawn).hashes) == {entry.incident_id for entry in hidden}
    assert set(json.loads(committed)) == {"hashes", "corrections"}
    public = committed + "".join(path.read_text() for path in drawn.public.iterdir())
    assert "kept_aside_" not in public
    secret = json.loads(drawn.secret.read_text())
    assert secret["salt"] not in public
    assert secret["split_seed"] not in public
    assert {path.name for path in drawn.private.iterdir()} == {
        "incidents",
        "scenarios.json",
        "secret.json",
        Path(__file__).name,
    }
    for path in (drawn.private, *drawn.private.rglob("*")):
        assert path.stat().st_mode & 0o077 == 0


def test_second_draw_changes_nothing(
    drawn: Places, prepared: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    before = files(prepared.parent)
    code, output = run(drawn, capfd, "draw", str(prepared))
    assert code == 1
    assert "nothing was changed" in output
    assert files(prepared.parent) == before


def test_failed_draw_leaves_nothing_and_can_be_repeated(
    places: Places, prepared: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    before = files(prepared.parent)
    code, _ = run(places, capfd, "draw", str(prepared), "--keep", "not-there.py")
    assert code == 1
    assert files(prepared.parent) == before
    assert not places.private.exists()
    assert run(places, capfd, "draw", str(prepared))[0] == 0


def test_failed_correction_is_undone(
    drawn: Places, capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    before = files(drawn.private), files(drawn.public), drawn.kept_aside.read_bytes()
    target = entries(drawn.hidden)[0]
    monkeypatch.setattr("evals.split.KeptAside", None)
    monkeypatch.setattr("evals.split._kept_aside", lambda _: committed)
    committed = parse(KeptAside, drawn.kept_aside.read_text(), "kept_aside.json")
    assert amend(drawn, capfd, target, question="New?") == (1, "failed: TypeError\n")
    assert before == (files(drawn.private), files(drawn.public), drawn.kept_aside.read_bytes())


def test_correction_can_use_values_that_nobody_knows(
    drawn: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    target = next(entry for entry in entries(drawn.hidden) if entry.kind != HEALTHY)
    pattern = r"{export_date} {table} \d{4}"
    changes = {
        "facts__1": {
            "fact": "new",
            "names_cause": True,
            "searches": [{"log": "a.b", "pattern": pattern}],
        },
        "settings__export_date": "2026-12-09",
        "settings__parameters__hours": 99,
    }
    assert amend(drawn, capfd, target, **changes)[0] == 0
    corrected = load_entry(drawn.hidden / f"{target.incident_id}.json")
    table = target.settings.parameters["table"]
    assert corrected.facts[0].searches[0].pattern == rf"2026-12-01 {table} \d{{4}}"
    assert corrected.settings.export_date.isoformat() == "2026-12-09"
    assert corrected.settings.parameters == {"table": table, "hours": 99}
    assert corrected.settings.seed == target.settings.seed


def test_check_passes_after_a_draw(drawn: Places, capfd: pytest.CaptureFixture[str]) -> None:
    code, output = run(drawn, capfd, "check")
    assert code == 0
    assert output.count("hash ok") == 12
    assert output.count("yes") == 6
    assert "NO" not in output


@pytest.mark.parametrize("damage", ["changed", "broken", "missing", "extra"])
def test_check_names_only_the_id_of_a_damaged_file(
    drawn: Places, capfd: pytest.CaptureFixture[str], damage: str
) -> None:
    path = sorted(drawn.hidden.iterdir())[3]
    if damage == "changed":
        path.write_text(path.read_text().replace(MARKER, f"{MARKER}x"))
    elif damage == "broken":
        path.write_text(json.dumps({"question": MARKER, MARKER: MARKER}))
    elif damage == "missing":
        path.unlink()
    else:
        (drawn.hidden / f"{MARKER}.json").write_text(MARKER)
    code, output = run(drawn, capfd, "check")
    assert code == 1
    changed = [line for line in output.splitlines() if "CHANGED OR MISSING" in line]
    assert changed == ([] if damage == "extra" else [f"{path.stem}: CHANGED OR MISSING"])


def test_no_command_shows_anything_when_the_folder_is_lost_or_unreadable(
    drawn: Places, capfd: pytest.CaptureFixture[str], prepared: Path
) -> None:
    drawn.secret.write_text(json.dumps({"salt": MARKER, "split_seed": MARKER, MARKER: 1}))
    assert run(drawn, capfd, "check") == (1, "failed: FormatError\n")
    drawn.secret.unlink()
    assert run(drawn, capfd, "check") == (1, "failed: FormatError\n")
    broken = scenarios()
    for half in broken.values():
        half[0]["cause"] = MARKER
    prepared.write_text(json.dumps(broken))
    empty = Places(*(prepared.parent / name for name in ("a", "b.json", "c")))
    code, output = run(empty, capfd, "draw", str(prepared))
    assert (code, output) == (1, "failed: ValidationError\n")
    assert not empty.private.exists()


def test_correction_shows_nothing_and_changes_every_hash(
    drawn: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    outputs = set()
    for number, folder in enumerate((drawn.public, drawn.hidden), start=1):
        target = next(entry for entry in entries(folder) if entry.kind != HEALTHY)
        old_files, before = files(drawn.hidden), kept_aside(drawn)
        fact = {
            "fact": "new",
            "names_cause": False,
            "searches": [{"log": "a.b", "pattern": "x"}],
        }
        code, output = amend(
            drawn,
            capfd,
            target,
            cause="stream_stopped",
            object={"kind": "service", "name": "telemetry-bronze"},
            facts__2=fact,
        )
        assert code == 0
        outputs.add(output)
        corrected = load_entry(folder / f"{target.incident_id}.json")
        assert corrected.cause == "stream_stopped"
        assert corrected.object.name == "telemetry-bronze"
        assert corrected.facts[0] == target.facts[0]
        assert corrected.facts[1].fact == "new"
        after = kept_aside(drawn)
        assert not set(before.hashes.values()) & set(after.hashes.values())
        assert after.corrections[-1].hashes_before == before.hashes
        assert after.corrections[-1].reason == "The log changed."
        kept = drawn.private / f"before-{number}" / "incidents"
        assert {path.name: data for path, data in files(kept).items()} == {
            path.name: data for path, data in old_files.items()
        }
        assert run(drawn, capfd, "check")[0] == 0
    assert len(outputs) == 1


def test_refused_correction_changes_nothing(
    drawn: Places, capfd: pytest.CaptureFixture[str]
) -> None:
    before = files(drawn.private), files(drawn.public), drawn.kept_aside.read_bytes()
    for folder in (drawn.public, drawn.hidden):
        target = next(e for e in entries(folder) if e.expected_difficulty == "indirect")
        easy = {"expected_difficulty": "direct", "failing_task": "a.b"}
        assert "rules of the split" in amend(drawn, capfd, target, **easy)[1]
        for seed in SEEDS.values():
            _, refusal = amend(drawn, capfd, target, settings__seed=seed)
            assert refusal == "failed: id, scenario, kind and seed cannot be corrected\n"
        assert amend(drawn, capfd, target, settings__parameters__tabel="x")[0] == 1
        assert amend(drawn, capfd, target, settings__parameters={"tabel": "x"})[0] == 1
        assert amend(drawn, capfd, target, question="{unknown}?")[0] == 1
        assert amend(drawn, capfd, target, cause=MARKER)[0] == 1
        assert amend(drawn, capfd, target, facts__3={})[0] == 1
        assert amend(drawn, capfd, target, scenario=1)[0] == 1
        changes = str(drawn.public.parent / "changes.json")
        which = ("amend", "--incident", target.incident_id, "--set", changes)
        assert run(drawn, capfd, *which, "--reason", " ")[0] == 1
        with pytest.raises(SystemExit):
            main(which, drawn)
        assert MARKER not in "".join(capfd.readouterr())
    assert before == (files(drawn.private), files(drawn.public), drawn.kept_aside.read_bytes())


@pytest.mark.parametrize(
    ("number", "changes", "field"),
    [
        (1, {"settings": {"seed": 7, "export_date": None, "parameters": {}}}, "seed"),
        (1, {"object": {"kind": "service", "name": "minio"}}, "object"),
        (1, {"object": None}, "object"),
        (21, {"object": {"kind": "table", "name": "bronze.a"}}, "object"),
        (1, {"facts": []}, "facts"),
        (1, {"kind": HEALTHY}, "kind"),
        (1, {"failing_task": None}, "expected_difficulty"),
        (1, {"expected_difficulty": None}, "expected_difficulty"),
        (21, {"affected_from": ["gold.a"]}, "affected_from"),
        (21, {"failing_task": "a.b"}, "failing_task"),
    ],
)
def test_entry_refuses(number: int, changes: dict[str, Any], field: str) -> None:
    data = scenario(number, "development") | {"incident_id": "INC-00aa"}
    Entry.model_validate_json(json.dumps(data))
    with pytest.raises(ValueError, match=field) as error:
        Entry.model_validate_json(json.dumps(data | changes))
    assert MARKER not in str(error.value)


@pytest.mark.parametrize(
    "search",
    [
        {"file": MARKER, "where": {"step": "a"}},
        {"file": "logs", "where": {"name": "a"}},
        {"file": "step_runs", "where": {MARKER: "a"}},
        {"file": "step_runs", "where": {}},
        {"log": "a.b", "pattern": f"({MARKER}"},
    ],
)
def test_fact_refuses_a_search_that_cannot_work(search: dict[str, Any]) -> None:
    data = scenario(1, "development") | {"incident_id": "INC-00aa"}
    data = copy.deepcopy(data)
    data["facts"][0]["searches"] = [search]
    with pytest.raises(ValueError, match="searches") as error:
        Entry.model_validate_json(json.dumps(data))
    assert MARKER not in str(error.value)
    data["facts"][0] |= {"searches": [{"log": "a.b", "pattern": "x"}], "names_cause": False}
    with pytest.raises(ValueError, match="none names the cause"):
        Entry.model_validate_json(json.dumps(data))


def test_committed_files(tmp_path: Path) -> None:
    """In CI, without the private folder."""
    places = Places(PUBLIC, KEPT_ASIDE, tmp_path / "private")
    development = entries(places.public)
    assert Counter(entry.kind for entry in development) == {
        **dict.fromkeys(FAILURE_KINDS, 1),
        HEALTHY: 2,
    }
    assert is_a_half(development)
    assert len(development) == 12
    assert sum(entry.scenario not in RETIRED for entry in development) == 11
    assert not {entry.incident_id for entry in development} & set(kept_aside(places).hashes)
