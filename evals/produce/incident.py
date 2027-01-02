"""Start, check and undo the failure of one incident.

What a start changes is saved before anything is written, so that a start that
stops halfway, or a killed process, can be undone.
"""

import datetime as dt
import json
import os
import shutil
import warnings
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from evals.catalogue import HEALTHY_RUNS, RETIRED, Entry, load_entry
from evals.produce import batch, files, stream
from evals.produce.batch import STEP_FAULTS, Note, StepFault
from evals.produce.files import SUCCESS, Fault, FaultError, Objects, Store, digest
from evals.produce.lab import Lab
from evals.produce.stack import StackError
from evals.produce.stream import STREAM_FAULTS, StreamFault
from evals.settings import CONTRACT, TELLING
from evals.split import MISSING, KeptAside, Places
from pipeline_oncall_agent.schema import FormatError, check_incident_id, parse, read_text

NOT_YET = "kept-aside incidents are refused until every failure that is not retired has a script"
SAVED = Path.home() / ".local/share/pipeline-oncall-agent/changes"
AnyFault = Fault | StepFault | StreamFault
FAULTS: dict[int, AnyFault] = {
    **files.FAULTS,
    **STEP_FAULTS,
    **STREAM_FAULTS,
    **dict.fromkeys(HEALTHY_RUNS, files.NO_FAULT),
}
NEEDED = {*CONTRACT, *HEALTHY_RUNS} - RETIRED
# The ones that change a running stack, and not only files of the bucket.
COURSES = {StepFault: batch, StreamFault: stream}
NOTE = "note.json"  # Only one of those has it.


class Refused(RuntimeError):
    """Decided before the entry is opened, so it says nothing about it."""


class Retired(RuntimeError):
    """Nothing is made for this incident. Safe to print for a kept-aside one too."""


@dataclass(frozen=True, slots=True)
class Incidents:
    store: Store
    places: Places  # No default: a test that forgot it would read the private folder.
    faults: Mapping[int, AnyFault] = field(default_factory=lambda: FAULTS)
    saved: Path = SAVED
    lab: Lab | None = None  # For a failure that changes a running stack.

    @property
    def private_saved(self) -> Path:
        return self.places.private / "changes"

    def is_hidden(self, incident_id: str) -> bool:
        """From the committed ids. Refuses an unknown id."""
        check_incident_id(incident_id)
        text = read_text(self.places.kept_aside, "kept_aside.json")
        if incident_id in parse(KeptAside, text, "kept_aside.json").hashes:
            if not NEEDED <= self.faults.keys():
                raise Refused(NOT_YET)
            if not self.places.private.is_dir():
                raise Refused(MISSING)  # The reason of a failure would have no place to go.
            return True
        if not (self.places.public / f"{incident_id}.json").is_file():
            raise Refused("there is no such incident")
        return False

    def start(self, incident_id: str) -> str | None:
        """What to add to the ok of a public incident, if anything."""
        entry, fault, saved = self._open(incident_id)
        if any(any(one.glob("INC-????")) for one in (self.saved, self.private_saved)):
            raise FaultError("a failure is in place already; undo it first")
        course = COURSES.get(type(fault))
        if course:
            # The new text of a file is from the settings, which have no telling word.
            note, changes = course.prepare(fault, entry, self._lab)
            self._save(saved, self._lab.files, changes, note)
        else:
            changes = fault.change(entry, self.store)
            _refuse_telling(changes)
            self._save(saved, self.store, changes)
        try:
            if course:
                keep = partial(_keep, saved)
                return course.carry_out(fault, entry, self._lab, note, changes, keep)
            self.store.write(changes)
            return fault.check(entry, self.store, dt.datetime.now(dt.UTC))
        except BaseException:
            self._restore(saved)
            raise

    def check(self, incident_id: str) -> None:
        entry, fault, saved = self._open(incident_id)
        if not saved.is_dir():
            raise FaultError("the failure was not started")
        if course := COURSES.get(type(fault)):
            course.confirm(fault, entry, self._lab, json.loads((saved / NOTE).read_text()))
        else:
            fault.check(entry, self.store, dt.datetime.now(dt.UTC))

    def undo(self, incident_id: str) -> None:
        saved = self._folder(incident_id)
        if not saved.is_dir():
            self._entry(incident_id)  # A retired one says so. What was started needs no entry.
            raise FaultError("the failure was not started")
        self._restore(saved)

    @property
    def _lab(self) -> Lab:
        if self.lab is None:
            raise FaultError("this failure needs the whole stack")
        return self.lab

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

    def _open(self, incident_id: str) -> tuple[Entry, AnyFault, Path]:
        saved, entry = self._folder(incident_id), self._entry(incident_id)
        if entry.scenario not in self.faults:
            raise FaultError("there is no script for this incident yet")
        return entry, self.faults[entry.scenario], saved

    def _save(self, saved: Path, store: Store, changes: Objects, note: Note | None = None) -> None:
        """What was there before. The folder gets its name when it is complete."""
        before = _now(store, changes)
        partial = saved.with_name(f"{saved.name}.partial")
        shutil.rmtree(partial, ignore_errors=True)  # Its start wrote nothing to the bucket.
        partial.mkdir(parents=True, mode=0o700)
        for number, content in enumerate(before.values()):
            if content is not None:
                (partial / str(number)).write_bytes(content)
        hashes = {key: digest(content) for key, content in before.items()}
        (partial / "objects.json").write_text(json.dumps(hashes))
        if note is not None:
            _keep(partial, note)
        partial.rename(saved)

    def _restore(self, saved: Path) -> None:
        store = self.store
        if (saved / NOTE).is_file():
            note, store = json.loads((saved / NOTE).read_text()), self._lab.files
            fault = self.faults[note["scenario"]]
            COURSES[type(fault)].put_back(fault, self._lab, note)
        hashes: dict[str, str | None] = json.loads((saved / "objects.json").read_text())
        before: Objects = {
            key: (saved / str(number)).read_bytes() if known else None
            for number, (key, known) in enumerate(hashes.items())
        }
        # In the opposite order, so an added version loses its _SUCCESS first.
        store.write(dict(reversed(before.items())))
        if {key: digest(content) for key, content in _now(store, before).items()} != hashes:
            raise FaultError("an object is not as it was before; the saved copy was kept")
        shutil.rmtree(saved)


def _now(store: Store, keys: Iterable[str]) -> Objects:
    keys = list(keys)
    found = store.read(os.path.commonprefix(keys)) if keys else {}
    return {key: found.get(key) for key in keys}


def _keep(saved: Path, note: Note) -> None:
    """In one step, so a killed start leaves the old note or the new one."""
    new = saved / f"{NOTE}.new"
    new.write_text(json.dumps(note))
    new.replace(saved / NOTE)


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
            says = actions[action](incident_id)
    except Retired:
        return False, f"{incident_id}: retired"
    except (Exception, KeyboardInterrupt) as error:
        if hidden:
            _keep_reason(incidents.places.private, f"{incident_id} {action}", error)
            return False, f"{incident_id}: failed"
        # Another kind of error could repeat a value of a file.
        known = isinstance(error, FaultError | FormatError | StackError)
        return False, f"{incident_id}: failed: {error if known else type(error).__name__}"
    return True, f"{incident_id}: ok" + (f", {says}" if says and not hidden else "")


def _keep_reason(private: Path, what: str, error: BaseException) -> None:
    try:
        path = private / "failures.log"
        path.touch(mode=0o600)
        with path.open("a") as log:
            log.write(f"{what}: {type(error).__name__}: {error}\n")
    except OSError:
        pass  # The answer is the same without the reason.
