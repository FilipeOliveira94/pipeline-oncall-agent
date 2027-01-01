"""Where a recording goes, a kill at each step, and what the command says about the questions."""

import json
from contextlib import suppress
from pathlib import Path

import pytest
from recorder_fixture import ID, an_entry, evidence, files, save, with_log
from test_settings_contract import MARKER, SOUND, entry, places, write  # noqa: F401

from evals.catalogue import RETIRED, load_entry
from evals.incident_set import IncidentSet, build_set
from evals.recorder import recording
from evals.recorder.__main__ import main
from evals.recorder.outcome import NotRecorded
from evals.recorder.recording import Home, clean_up, home_of
from evals.split import MISSING, Places

NEW = "Why is patrol coverage still old?"


def whole(root: Path) -> IncidentSet | None:
    """What the runner would read, or None when it sees no recording. It fails on a half one."""
    if not (root / "evals/answers" / ID).exists():
        return None
    return build_set([ID], root / "incidents", root / "evals/answers")


def where(root: Path, kept_aside: bool) -> tuple[Path, Home]:
    """The folder that has the incident and the answers, and the home it is in."""
    if kept_aside:
        return root / "recordings" / ID, Home(root / "recordings", one_folder_each=True)
    return root, Home(root, one_folder_each=False)


def write_changes(root: Path) -> None:
    change = {"date": "2027-01-01", "reason": "A.", "before": {"question": "Why?"}}
    text = json.dumps({"incident_id": ID, "changes": [change]})
    (root / "evals/answers" / ID / "changes.json").write_text(text)


class Kill(BaseException):
    """Nothing runs after it, the cleaning in ``finally`` included."""


def kill_at(patch: pytest.MonkeyPatch, step: str, number: int = 1) -> None:
    """Before this step of the recorder, or before the n-th move."""
    owner, name = (Path, "rename") if step == "move" else (recording, step)
    real, calls = getattr(owner, name), []

    def killed(*args, **more):
        calls.append(args)
        if len(calls) == number:
            patch.setattr(recording, "clean_up", lambda home: None)
            raise Kill
        return real(*args, **more)

    patch.setattr(owner, name, killed)


STEPS = ["write_evidence", "write_key", "check_values", "check_answer_key", "build_set", "_save"]


MOVES = {(False, False): 2, (False, True): 4, (True, False): 1, (True, True): 2}


@pytest.mark.parametrize("kept_aside", [False, True], ids=["public", "kept_aside"])
@pytest.mark.parametrize("older", [False, True], ids=["first", "replaces"])
@pytest.mark.parametrize("step", [*STEPS, *range(1, 5)])
def test_a_kill_never_leaves_half_a_recording(
    tmp_path: Path, kept_aside: bool, older: bool, step: str | int
) -> None:
    if isinstance(step, int) and step > MOVES[kept_aside, older]:
        pytest.skip("there is no such move")
    root, home = where(tmp_path, kept_aside)
    new = {"found": with_log(evidence(), "one line more"), "kept_aside": kept_aside}
    old = None
    if older:
        save(tmp_path, kept_aside=kept_aside)
        write_changes(root)
        old = whole(root)
        assert old
    with pytest.MonkeyPatch.context() as patch:
        kill_at(patch, *(("move", step) if isinstance(step, int) else (step,)))
        with pytest.raises(Kill):
            save(tmp_path, an_entry(question=NEW), **new)
    assert home.part.exists() or step == STEPS[0]
    # The older one until the first move, and then none until the last one.
    untouched = not isinstance(step, int) or step == 1
    assert whole(root) == (old if untouched else None)
    # The next start puts it back, also when a kill stops that in its turn.
    for number in range(1, 4):
        with pytest.MonkeyPatch.context() as patch, suppress(Kill):
            kill_at(patch, "move", number)
            clean_up(home)
        assert whole(root) in (old, None)
    clean_up(home)
    assert whole(root) == old and not home.part.exists()
    save(tmp_path, an_entry(question=NEW), **new)
    found = whole(root)
    assert found and found.incidents[0].question == NEW
    assert len(found.incidents[0].changes) == older


def test_a_move_that_fails_leaves_the_older_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for kept_aside in (False, True):
        save(tmp_path, kept_aside=kept_aside)
        root, _ = where(tmp_path, kept_aside)
        write_changes(root)
        before, real = files(tmp_path), Path.rename

        def refused(self: Path, target: Path) -> Path:
            if "new" in self.parts:
                raise OSError("no space left")
            return real(self, target)  # noqa: B023

        with monkeypatch.context() as patch:
            patch.setattr(Path, "rename", refused)
            with pytest.raises(OSError, match="no space"):
                save(tmp_path, an_entry(question=NEW), kept_aside=kept_aside)
        assert files(tmp_path) == before


def test_a_recording_that_fails_leaves_the_older_one(tmp_path: Path) -> None:
    save(tmp_path)
    before = files(tmp_path)
    facts = [one.model_dump(mode="json") for one in an_entry().facts]
    facts[0]["searches"] = [{"log": "a.b", "pattern": "c"}]
    with pytest.raises(NotRecorded):
        save(tmp_path, an_entry(facts=facts))
    assert files(tmp_path) == before


def test_an_answer_that_the_runner_would_refuse_is_not_saved(tmp_path: Path) -> None:
    with pytest.raises(NotRecorded) as caught:
        save(tmp_path, an_entry(affected_from=["silver.not_in_the_manifest"]))
    assert caught.value.why == ("no affected table is in the manifest",)
    assert files(tmp_path) == {}


@pytest.mark.parametrize("number", sorted(RETIRED))
def test_a_retired_incident_is_never_recorded(tmp_path: Path, number: int) -> None:
    with pytest.raises(ValueError, match="never recorded"):
        save(tmp_path, an_entry(scenario=number))
    assert files(tmp_path) == {}


def test_the_committed_hashes_decide_where_it_goes(tmp_path: Path, places: Places) -> None:  # noqa: F811
    repo = tmp_path / "repo"
    for path in places.public.iterdir():
        assert home_of(path.stem, repo, places) == where(repo, False)[1]
    hidden = [path.stem for path in places.hidden.iterdir()]
    for one in hidden:
        assert home_of(one, repo, places) == where(places.private, True)[1]
    save(tmp_path / "x", kept_aside=True)
    assert all(name.startswith(f"recordings/{ID}/") for name in files(tmp_path / "x"))
    places.private.rename(tmp_path / "moved")  # A missing private folder is not made.
    with pytest.raises(ValueError, match=MISSING):
        home_of(hidden[0], repo, places)
    places.kept_aside.unlink()
    with pytest.raises(ValueError, match="kept_aside.json"):
        home_of(ID, repo, places)


# --- The questions -------------------------------------------------------------------


def questions(places: Places, capfd: pytest.CaptureFixture[str]) -> tuple[int, str, list[str]]:  # noqa: F811
    code = main(["questions"], places)
    output = "".join(capfd.readouterr())
    assert MARKER not in output
    *lines, half = output.splitlines()
    assert not any(path.stem in output for path in places.hidden.glob("*"))
    return code, half, lines


def test_every_question_can_be_asked(places: Places, capfd: pytest.CaptureFixture[str]) -> None:  # noqa: F811
    code, half, lines = questions(places, capfd)
    assert (code, half) == (0, "the questions of the kept-aside half are ok: yes")
    assert len(lines) == 12 and all(one.endswith(": question ok") for one in lines)


WRONG = {
    'Why is the value "leakword" old?': "the redaction changes the question",
    "Why does leakword@example.org wait?": "the redaction changes the question",
    "Why is leakword old since 19 December?": "the day of this one can move",
    "Why is leakword old since December 19th?": "the day of this one can move",
    "Why is leakword old since the 1st of Dec.?": "the day of this one can move",
    "Why is leakword old since December the 19th?": "the day of this one can move",
    "Why is leakword old since 19-Dec?": "the day of this one can move",
    "Why is leakword old since 19.12.2026?": "the day of this one can move",
    "Why is leakword old since 19/12?": "the day of this one can move",
    "Why did the drill leakword fail?": "the question or a fact has a word that tells",
}


@pytest.mark.parametrize(("question", "why"), WRONG.items())
def test_a_question_that_cannot_be_asked_is_named_and_not_shown(
    places: Places,  # noqa: F811
    capfd: pytest.CaptureFixture[str],
    question: str,
    why: str,
) -> None:
    for folder in (places.public, places.hidden):
        path = next(p for p in folder.iterdir() if load_entry(p).scenario in (19, 20))
        sound = path.read_text()
        path.write_text(
            load_entry(path).model_copy(update={"question": question}).model_dump_json()
        )
        code, half, lines = questions(places, capfd)
        assert code == 1
        is_public = folder == places.public
        assert half.endswith("yes" if is_public else "no")
        assert [one.split(": ")[1][: len(why)] for one in lines if "question ok" not in one] == (
            [why] if is_public else []
        )
        path.write_text(sound)


@pytest.mark.parametrize(
    ("number", "day", "code"),
    [
        *((19, day, 0) for day in ("2026-12-19", "may 2026", "in march", "12 hours")),
        *((19, day, 0) for day in ("on the 3 tables", "the 2nd try", "offset 20261999123")),
        *((19, day, 1) for day in ("2026.12.19", "2026/12/19", "20261219", "since the 19th")),
        *((stream, "19 December", 1) for stream in (10, 13, 20)),
        # The day of a file never moves. The one of an open check can, with another source.
        (1, "19 December", 0),
        (17, "19 December", 0),
        (18, "19 December", 1),
    ],
)
def test_which_dates_are_a_problem(
    places: Places,  # noqa: F811
    capfd: pytest.CaptureFixture[str],
    number: int,
    day: str,
    code: int,
) -> None:
    other = {"other_source": "a_source", "other_mart": "a_schema.a_mart"} if number == 18 else {}
    one = entry(number, {**SOUND[number], **other})
    fact = one.facts[0].model_copy(update={"fact": f"It is old, {day}."})
    for update in ({"question": f"Why is it old, {day}?"}, {"facts": (fact,)}):
        write(places.public, one.model_copy(update=update))
        assert questions(places, capfd)[0] == code


def test_a_broken_hidden_file_says_only_no(
    places: Places,  # noqa: F811
    capfd: pytest.CaptureFixture[str],
) -> None:
    first = min(places.hidden.iterdir())
    for text in (f"{{{MARKER}", None):
        first.unlink() if text is None else first.write_text(text)
        assert questions(places, capfd)[:2] == (
            1,
            "the questions of the kept-aside half are ok: no",
        )
    first = min(places.public.iterdir())
    first.write_text(f"{{{MARKER}")
    assert questions(places, capfd)[2][0].startswith("failed: ")


def test_the_private_folder_has_to_be_given_and_to_be_there(
    places: Places,  # noqa: F811
    capfd: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(TypeError, match="places"):
        main(["questions"])
    places.private.rename(places.private.with_name("moved"))
    assert questions(places, capfd)[:2] == (1, f"failed: {MISSING}")
