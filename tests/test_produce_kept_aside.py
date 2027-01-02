"""What is shown about a kept-aside incident, for each of the 24 kinds, with made-up entries."""

import json
from pathlib import Path
from typing import Any

import pytest

from evals.catalogue import HEALTHY_RUNS, RETIRED
from evals.produce import batch, stream
from evals.produce.__main__ import main
from evals.produce.incident import Incidents
from evals.split import Places
from tests.produce_standin import ROW, Bucket, bucket
from tests.stream_standin import FakeStreamLab
from tests.test_produce_batch import PARAMETERS as BATCH
from tests.test_produce_batch import finish, lab_for
from tests.test_produce_faults import PARAMETERS as FILES
from tests.test_produce_stream import PARAMETERS as STREAM
from tests.test_settings_contract import SOUND, entry, write

PARAMETERS = {**SOUND, **FILES, **BATCH, **STREAM, **dict.fromkeys(HEALTHY_RUNS, {})}
KINDS = sorted(set(PARAMETERS) - RETIRED)
OTHER = "INC-0801"  # Kept aside too, with a broken file.


class Store(Bucket):
    """Answers nothing once its stack is down, or from the ``limit``-th request on."""

    down = False
    asked, stops = 0, 10**9

    def _ask(self) -> None:
        self.asked += 1
        if self.down or self.asked > self.stops:
            raise ConnectionError(ROW)

    def read(self, prefix: str) -> dict[str, bytes]:
        self._ask()
        return super().read(prefix)

    def write(self, changes: dict[str, bytes | None]) -> None:
        self._ask()
        super().write(changes)


class Shown:
    def __init__(self, folder: Path, number: int, monkeypatch: pytest.MonkeyPatch) -> None:
        self.number, self.id = number, f"INC-06{number:02x}"
        places = Places(folder / "incidents", folder / "kept_aside.json", folder / "private")
        made = entry(number, PARAMETERS[number], 6)
        if number in HEALTHY_RUNS:  # Without a date, as such an entry may be.
            raw = made.model_dump(mode="json")
            raw["settings"]["export_date"] = None
            made = type(made).model_validate_json(json.dumps(raw))
        write(places.hidden, made, entry(1, FILES[1], 8))
        places.public.mkdir()
        ids = [self.id, *(f"INC-08{n:02x}" for n in range(1, 12))]
        text = json.dumps({"hashes": dict.fromkeys(ids, "0" * 64), "corrections": []})
        places.kept_aside.write_text(text)
        self.lab = FakeStreamLab() if number in STREAM else lab_for(number)
        self.store = Store(bucket())
        if number in STREAM:
            monkeypatch.setattr(stream, "_now", self.lab.time)
            monkeypatch.setattr(stream, "_sleep", self.lab.sleep)
        ticks = iter(range(10**9))
        monkeypatch.setattr(batch, "_sleep", lambda seconds: None)
        monkeypatch.setattr(batch, "_clock", lambda: next(ticks))
        self.incidents = Incidents(self.store, places, saved=folder / "saved", lab=self.lab)
        self.folder = folder

    def say(self, action: str, capfd: pytest.CaptureFixture[str], id_: str | None = None) -> str:
        """The one word that is shown. Nothing else is printed, or is outside the private folder."""
        known = id_ or self.id
        code = main([action, known], self.incidents.places, incidents=self.incidents)
        out, err = capfd.readouterr()
        word = out.removeprefix(f"{known}: ").removesuffix("\n")
        assert (out, err) == (f"{known}: {word}\n", "")
        assert (word, code) in (("ok", 0), ("failed", 1), ("retired", 1))
        assert {path.name for path in self.folder.iterdir()} <= {
            *("incidents", "kept_aside.json", "private")
        }
        return word

    def end_the_run(self) -> None:
        if self.number in STREAM:
            self.lab.sleep(3600)
        elif self.number in BATCH:
            finish(self.lab, self.number)

    def set_down(self, down: bool) -> None:
        self.store.down = self.lab.dead = down


@pytest.fixture
def shown(
    tmp_path: Path, number: int, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> Shown:
    return Shown(tmp_path, number, monkeypatch)


@pytest.mark.parametrize("number", KINDS)
def test_every_kind_answers_the_same_in_order_and_out_of_order(
    shown: Shown, number: int, capfd: pytest.CaptureFixture[str]
) -> None:
    def say(*actions: Any) -> list[str]:
        return [
            shown.say(one, capfd) if isinstance(one, str) else shown.say(*one[:1], capfd, one[1])
            for one in actions
        ]

    assert say("check", "undo", "start") == ["failed", "failed", "ok"]
    shown.end_the_run()
    assert say("start", ("start", OTHER), "check") == ["failed", "failed", "ok"]
    assert say("undo", "check", "undo") == ["ok", "failed", "failed"]
    # Beside the failure of another one.
    assert say(("start", OTHER), "start", "check", "undo") == ["ok", "failed", "failed", "failed"]


@pytest.mark.parametrize("number", KINDS)
def test_every_kind_answers_the_same_while_the_stack_is_down(
    shown: Shown, number: int, capfd: pytest.CaptureFixture[str]
) -> None:
    shown.set_down(True)
    assert [shown.say(one, capfd) for one in ("start", "check", "undo")] == ["failed"] * 3
    shown.set_down(False)
    assert shown.say("start", capfd) == "ok"
    shown.end_the_run()
    shown.set_down(True)
    assert [shown.say(one, capfd) for one in ("check", "undo")] == ["failed"] * 2
    shown.set_down(False)
    assert shown.say("undo", capfd) == "ok"


@pytest.mark.parametrize("number", KINDS)
def test_a_failure_at_any_step_shows_no_more(
    shown: Shown,
    number: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    for step in range(40):
        folder = tmp_path / str(step)
        folder.mkdir()
        one = Shown(folder, number, monkeypatch)
        one.store.stops = one.lab.limit = step
        if one.say("start", capfd) == "ok":
            break
        one.store.stops = 10**9
        one.lab.revive()
        one.say("undo", capfd)
    assert 0 < step < 39


def test_a_retired_one_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    for number in RETIRED:
        folder = tmp_path / str(number)
        folder.mkdir()
        one = Shown(folder, number, monkeypatch)
        assert {one.say(action, capfd) for action in ("start", "check", "undo")} == {"retired"}


@pytest.mark.parametrize("number", [20])
def test_the_retention_goes_to_the_private_note_only(
    shown: Shown, number: int, capfd: pytest.CaptureFixture[str]
) -> None:
    assert shown.say("start", capfd) == "ok"
    (note,) = shown.incidents.private_saved.glob("*/note.json")
    assert "Kafka keeps events for 2 hours" in json.loads(note.read_text())["says"]
