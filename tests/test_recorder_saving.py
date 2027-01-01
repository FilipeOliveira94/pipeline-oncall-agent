"""Where a recording goes, a kill at each step, and what the command says about the questions."""

import json
from pathlib import Path

import pytest
from recorder_fixture import ID, an_entry, evidence, files, public, save, with_log
from test_settings_contract import MARKER, entry, places, write  # noqa: F401

from evals.catalogue import RETIRED, load_entry
from evals.incident_set import IncidentSet, build_set
from evals.recorder import recording
from evals.recorder.__main__ import main
from evals.recorder.outcome import NotRecorded
from evals.recorder.recording import Home, home_of
from evals.split import MISSING, Places

NEW = "Why is patrol coverage still old?"


def whole(root: Path) -> IncidentSet | None:
    """What the runner would read, or None when it sees no recording. It fails on a half one."""
    if not (root / "evals/answers" / ID).exists():
        return None
    return build_set([ID], root / "incidents", root / "evals/answers")


def aside(root: Path) -> Home:
    return Home(root, one_folder_each=True)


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


@pytest.mark.parametrize("home", [public, aside])
@pytest.mark.parametrize("older", [False, True], ids=["first", "replaces"])
@pytest.mark.parametrize("step", [*STEPS, *range(1, 6)])
def test_a_kill_never_leaves_half_a_recording(
    tmp_path: Path, home, older: bool, step: str | int
) -> None:
    root = tmp_path if home is public else tmp_path / ID
    save(tmp_path / "other", an_entry(question=NEW), with_log(evidence(), "one line more"))
    new, old = whole(tmp_path / "other"), None
    if older:
        save(tmp_path, home=home(tmp_path))
        old = whole(root)
        assert old and old != new
    moves = {(public, False): 2, (public, True): 4, (aside, False): 1, (aside, True): 2}
    again = {"found": with_log(evidence(), "one line more"), "home": home(tmp_path)}
    with pytest.MonkeyPatch.context() as patch:
        kill_at(patch, *(("move", step) if isinstance(step, int) else (step,)))
        if isinstance(step, int) and step > moves[home, older]:
            save(tmp_path, an_entry(question=NEW), **again)  # There is no such move.
        else:
            with pytest.raises(Kill):
                save(tmp_path, an_entry(question=NEW), **again)
            assert (tmp_path / ".recording").exists() or step == STEPS[0]
            # The older one until the first move, and then none until the last one.
            untouched = not isinstance(step, int) or step == 1
            assert whole(root) == (old if untouched else None)
    save(tmp_path, an_entry(question=NEW), **again)
    assert whole(root) == new
    assert not (tmp_path / ".recording").exists()


def test_a_recording_that_fails_leaves_the_older_one(tmp_path: Path) -> None:
    save(tmp_path)
    before = files(tmp_path)
    facts = [one.model_dump(mode="json") for one in an_entry().facts]
    facts[0]["searches"] = [{"log": "a.b", "pattern": "c"}]
    with pytest.raises(NotRecorded):
        save(tmp_path, an_entry(facts=facts))
    assert files(tmp_path) == before


def test_why_an_answer_changed_stays_with_it(tmp_path: Path) -> None:
    for home, root in ((public, tmp_path), (aside, tmp_path / ID)):
        save(tmp_path, home=home(tmp_path))
        change = {"date": "2027-01-01", "reason": "A.", "before": {"question": "Why?"}}
        path = root / "evals/answers" / ID / "changes.json"
        path.write_text(json.dumps({"incident_id": ID, "changes": [change]}))
        before = path.read_bytes()
        save(tmp_path, home=home(tmp_path))
        assert path.read_bytes() == before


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
        assert home_of(path.stem, repo, places) == public(repo)
    for path in places.hidden.iterdir():
        assert home_of(path.stem, repo, places) == aside(places.private / "recordings")
    save(repo, home=aside(places.private / "recordings"))
    assert not repo.exists()
    assert all(f.startswith(f"recordings/{ID}/") or f.startswith("incidents/")
               for f in files(places.private))  # fmt: skip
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
    "Why is leakword old since 19 December?": "the question has a date",
    "Why is leakword old since December 19th?": "the question has a date",
    "Why is leakword old since the 1st of Dec.?": "the question has a date",
    "Why is leakword old since 19/12?": "the question has a date",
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
        path = min(folder.iterdir())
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


@pytest.mark.parametrize("day", ["2026-12-19", "may 2026", "in march", "12 hours"])
def test_these_are_not_dates_in_words(
    places: Places,  # noqa: F811
    capfd: pytest.CaptureFixture[str],
    day: str,
) -> None:
    path = min(places.public.iterdir())
    asked = f"Why is it old, {day}?"
    path.write_text(load_entry(path).model_copy(update={"question": asked}).model_dump_json())
    assert questions(places, capfd)[0] == 0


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
