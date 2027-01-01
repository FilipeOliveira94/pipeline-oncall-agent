"""One recording: from the collectors to files that count.

It is built in a folder that counts for nothing and moved at the end. A kill at any moment
leaves the recording as it was, or none, and never new evidence beside old answers: the runner
takes an incident as recorded when its answers are there, so they go first and come last.
"""

import datetime as dt
import shutil
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from evals.catalogue import RETIRED, Entry
from evals.incident_set import build_set
from evals.recorder.checks import StackValues, check_answer_key, check_values
from evals.recorder.collect import write_evidence
from evals.recorder.key import write_key
from evals.recorder.outcome import NotRecorded
from evals.split import KeptAside, Places
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.gate import Gate, Refused
from pipeline_oncall_agent.schema import FormatError, parse, read_text

INCIDENTS, ANSWERS = Path("incidents"), Path("evals/answers")
CHANGES = "changes.json"


@dataclass(frozen=True, slots=True)
class Home:
    """Where recordings are kept. ``root`` is this repo, or a folder inside the private one."""

    root: Path
    # Each recording has a small repo of its own, so that one move saves it and one id can be
    # read through the gate. In this repo the evidence and the answers stand apart.
    one_folder_each: bool

    @property
    def part(self) -> Path:
        """On the same disk as the rest, and not where the runner or the gate looks."""
        return self.root / ".recording"

    def of(self, incident_id: str) -> Path:
        return self.root / incident_id if self.one_folder_each else self.root


def home_of(incident_id: str, repo: Path, places: Places) -> Home:
    """The committed hashes decide, so a kept-aside recording cannot land in this public repo."""
    text = read_text(places.kept_aside, "kept_aside.json")
    if incident_id in parse(KeptAside, text, "kept_aside.json").hashes:
        return Home(places.private / "recordings", one_folder_each=True)
    return Home(repo, one_folder_each=False)


def clean_up(home: Home) -> None:
    """Remove what a killed recording left."""
    if home.part.exists():
        shutil.rmtree(home.part)


def record(
    entry: Entry,
    collectors: Collectors,
    stack: StackValues,
    home: Home,
    platform_version: str,
    waiting: Mapping[str, dt.date] | None = None,
) -> None:
    """Save the recording, or raise ``NotRecorded`` and leave an older one as it was."""
    if entry.scenario in RETIRED:
        raise ValueError("a retired incident is never recorded")
    clean_up(home)
    incident_id, new = entry.incident_id, home.part / "new"
    evidence, answers = new / INCIDENTS / incident_id / "evidence", new / ANSWERS / incident_id
    try:
        with _not_read():
            write_evidence(collectors, evidence, incident_id, platform_version)
            loaded = Gate(new, incident_id).evidence()
        write_key(entry, loaded, answers, waiting)
        check_values(evidence, answers, stack, loaded.manifest_nodes)
        check_answer_key(evidence, answers)
        old_changes = home.of(incident_id) / ANSWERS / incident_id / CHANGES
        if old_changes.exists():  # Why an answer changed is not in the evidence.
            shutil.copyfile(old_changes, answers / CHANGES)
        with _not_read():  # As the runner will read it.
            build_set([incident_id], new / INCIDENTS, new / ANSWERS)
        _save(new, home, incident_id)
    finally:
        clean_up(home)


@contextmanager
def _not_read() -> Iterator[None]:
    """Of a source, the gate, a collector or a schema: errors that never hold a value. Any other
    error is a mistake in the code, and goes on as it is."""
    try:
        yield
    except (SourceError, Refused, FormatError, LookupError) as error:
        if isinstance(error, KeyError | IndexError):
            raise
        reason = str(error)
    else:
        return
    # Outside the except block: the original error is not chained.
    raise NotRecorded("evidence not read", reason)


def _save(new: Path, home: Home, incident_id: str) -> None:
    """Each step is one rename, and the last one makes the recording count."""
    old = home.part / "old"
    old.mkdir()
    if home.one_folder_each:
        place = home.of(incident_id)
        if place.exists():
            place.rename(old / "all")
        new.rename(place)
        return
    evidence, answers = (home.root / folder / incident_id for folder in (INCIDENTS, ANSWERS))
    for name, place in (("answers", answers), ("evidence", evidence)):
        place.parent.mkdir(parents=True, exist_ok=True)
        if place.exists():
            place.rename(old / name)
    (new / INCIDENTS / incident_id).rename(evidence)
    (new / ANSWERS / incident_id).rename(answers)
