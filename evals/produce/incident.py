"""Start, check and undo the failure of one incident.

What a start changes is saved before anything is written, so that a start that
stops halfway, or a killed process, can be undone.
"""

import datetime as dt
import hashlib
import json
import os
import shutil
import warnings
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from evals.catalogue import RETIRED, Entry, load_entry
from evals.produce.files import FAULTS, SUCCESS, Fault, FaultError, Objects, Store
from evals.produce.stack import StackError
from evals.settings import CONTRACT, TELLING
from evals.split import KeptAside, Places
from pipeline_oncall_agent.schema import FormatError, check_incident_id, parse, read_text

NOT_YET = "kept-aside incidents are refused until every failure that is not retired has a script"
SAVED = Path.home() / ".local/share/pipeline-oncall-agent/changes"


class Refused(RuntimeError):
    """Decided before the entry is opened, so it says nothing about it."""


class Retired(RuntimeError):
    """Nothing is made for this incident. Safe to print for a kept-aside one too."""


@dataclass(frozen=True, slots=True)
class Incidents:
    store: Store
    places: Places  # No default: a test that forgot it would read the private folder.
    faults: Mapping[int, Fault] = field(default_factory=lambda: FAULTS)
    saved: Path = SAVED

    @property
    def private_saved(self) -> Path:
        return self.places.private / "changes"

    def is_hidden(self, incident_id: str) -> bool:
        """From the committed ids. Refuses an unknown id, and a hidden one for now."""
        check_incident_id(incident_id)
        text = read_text(self.places.kept_aside, "kept_aside.json")
        if incident_id in parse(KeptAside, text, "kept_aside.json").hashes:
            if not CONTRACT.keys() - RETIRED <= self.faults.keys():
                raise Refused(NOT_YET)
            return True
        if not (self.places.public / f"{incident_id}.json").is_file():
            raise Refused("there is no such incident")
        return False

    def start(self, incident_id: str) -> None:
        entry, fault, saved = self._open(incident_id)
        if any(any(one.glob("INC-????")) for one in (self.saved, self.private_saved)):
            raise FaultError("a failure is in place already; undo it first")
        changes = fault.change(entry, self.store)
        _refuse_telling(changes)
        self._save(saved, changes)
        try:
            self.store.write(changes)
            fault.check(entry, self.store, dt.datetime.now(dt.UTC))
        except BaseException:
            self._restore(saved)
            raise

    def check(self, incident_id: str) -> None:
        entry, fault, saved = self._open(incident_id)
        if not saved.is_dir():
            raise FaultError("the failure was not started")
        fault.check(entry, self.store, dt.datetime.now(dt.UTC))

    def undo(self, incident_id: str) -> None:
        saved = self._folder(incident_id)
        if not saved.is_dir():
            self._entry(incident_id)  # A retired one says so. What was started needs no entry.
            raise FaultError("the failure was not started")
        self._restore(saved)

    def forget(self) -> None:
        """After the stack is gone: there is nothing left to put back."""
        for folder in (self.saved, self.private_saved):
            shutil.rmtree(folder, ignore_errors=True)

    def _folder(self, incident_id: str) -> Path:
        return (self.private_saved if self.is_hidden(incident_id) else self.saved) / incident_id

    def _entry(self, incident_id: str) -> Entry:
        folder = self.places.hidden if self.is_hidden(incident_id) else self.places.public
        entry = load_entry(folder / f"{incident_id}.json")
        if entry.scenario in RETIRED:
            raise Retired
        return entry

    def _open(self, incident_id: str) -> tuple[Entry, Fault, Path]:
        saved, entry = self._folder(incident_id), self._entry(incident_id)
        if entry.scenario not in self.faults:
            raise FaultError("there is no script for this incident yet, or it needs none")
        return entry, self.faults[entry.scenario], saved

    def _save(self, saved: Path, changes: Objects) -> None:
        """What was there before. The folder gets its name when it is complete."""
        before = self._now(changes)
        partial = saved.with_name(f"{saved.name}.partial")
        shutil.rmtree(partial, ignore_errors=True)  # Its start wrote nothing to the bucket.
        partial.mkdir(parents=True, mode=0o700)
        for number, content in enumerate(before.values()):
            if content is not None:
                (partial / str(number)).write_bytes(content)
        hashes = {key: _hash(content) for key, content in before.items()}
        (partial / "objects.json").write_text(json.dumps(hashes))
        partial.rename(saved)

    def _restore(self, saved: Path) -> None:
        hashes: dict[str, str | None] = json.loads((saved / "objects.json").read_text())
        before: Objects = {
            key: (saved / str(number)).read_bytes() if digest else None
            for number, (key, digest) in enumerate(hashes.items())
        }
        # In the opposite order, so an added version loses its _SUCCESS first.
        self.store.write(dict(reversed(before.items())))
        if {key: _hash(content) for key, content in self._now(before).items()} != hashes:
            raise FaultError("an object is not as it was before; the saved copy was kept")
        shutil.rmtree(saved)

    def _now(self, keys: Iterable[str]) -> Objects:
        keys = list(keys)
        found = self.store.read(os.path.commonprefix(keys)) if keys else {}
        return {key: found.get(key) for key in keys}


def _hash(content: bytes | None) -> str | None:
    return None if content is None else hashlib.sha256(content).hexdigest()


def _refuse_telling(changes: Objects) -> None:
    """Names, columns and manifests reach the agent through logs and tables."""
    for key, content in changes.items():
        text = (content or b"").decode() if key.endswith((".json", SUCCESS)) else ""
        if TELLING.search(key) or TELLING.search(text):
            raise FaultError("a name or a manifest has a word that tells what was done")


def outcome(incidents: Incidents, action: str, incident_id: str) -> tuple[bool, str]:
    """Whether it worked, and the one line to print.

    For a kept-aside incident that is the id and ok, failed or retired. The reason goes to the
    private folder, because it would say something about the entry.
    """
    try:
        hidden = incidents.is_hidden(incident_id)
    except (Refused, FormatError) as error:
        return False, f"refused: {error}"
    actions = {"start": incidents.start, "check": incidents.check, "undo": incidents.undo}
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # One about a pattern of the entry shows part of it.
            actions[action](incident_id)
    except Retired:
        return False, f"{incident_id}: retired"
    except (Exception, KeyboardInterrupt) as error:
        if hidden:
            _keep_reason(incidents.places.private, f"{incident_id} {action}", error)
            return False, f"{incident_id}: failed"
        # Another kind of error could repeat a value of a file.
        known = isinstance(error, FaultError | FormatError | StackError)
        return False, f"{incident_id}: failed: {error if known else type(error).__name__}"
    return True, f"{incident_id}: ok"


def _keep_reason(private: Path, what: str, error: BaseException) -> None:
    try:
        path = private / "failures.log"
        path.touch(mode=0o600)
        with path.open("a") as log:
            log.write(f"{what}: {type(error).__name__}: {error}\n")
    except OSError:
        pass  # The answer is the same without the reason.
