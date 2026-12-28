"""Whether a run may have a report, which answers changed around it, and the runs beside it.

Adapted from `evals/harness/results.py` of governed-metrics-mcp at e1dbbde, and from its change
4ffd4d2 (GMM-43): an answer that changed after a dry run needs a reason too.
"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from evals.catalogue import RETIRED, Entry, load_entry
from evals.incident_set import Change, IncidentSet, SetEntry, build_set
from evals.record import Run, load_run
from evals.results import cost
from evals.split import Correction, KeptAside
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.schema import FormatError, parse, read_text

HALF = 12


class NoReport(RuntimeError):
    """Why a run gets no report. Safe to print: ids, names of fields and amounts."""


@dataclass(frozen=True, slots=True)
class Repo:
    """Everything that a report reads. It never knows the private folder."""

    root: Path

    @classmethod
    def of(cls, run: Run) -> "Repo":
        if run.path.parts[-3:-1] != ("evals", "runs"):
            raise NoReport(f"{run.info.id} is not in evals/runs/, so its other runs are not known")
        return cls(run.path.parents[2])

    @property
    def runs(self) -> Path:
        return self.root / "evals/runs"

    @property
    def incidents(self) -> Path:
        return self.root / "incidents"

    def kept_aside(self) -> KeptAside:
        text = read_text(self.root / "evals/kept_aside.json", "kept_aside.json")
        return parse(KeptAside, text, "kept_aside.json")

    def development_half(self) -> list[Entry]:
        """The retired one too. Of a kept-aside id, nothing is read."""
        kept_aside = self.kept_aside().hashes
        files = sorted((self.root / "evals/incidents").glob("*.json"))
        return [load_entry(file) for file in files if file.stem not in kept_aside]

    def answers_now(self, ids: Sequence[str]) -> IncidentSet:
        return build_set(ids, self.incidents, self.root / "evals/answers")


@dataclass(frozen=True, slots=True)
class ListedChange:
    incident_id: str
    change: Change
    # The changed fields, before and after, in one order.
    before: dict[str, Any]
    after: dict[str, Any]
    # The runs with an answer from before it.
    runs_before: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Surroundings:
    """What a report says beyond the run itself."""

    changes: tuple[ListedChange, ...]
    # The incidents that this run scored with an answer that is no longer the one in the repo.
    outdated: tuple[str, ...]
    # Run and incident, where the recording is not the one in the repo.
    other_recordings: tuple[tuple[str, str], ...]
    # Null when no incident of the run was kept aside.
    corrections: tuple[Correction, ...] | None
    others: tuple[Run, ...]


def check(run: Run, repo: Repo) -> Surroundings:
    """Raises `NoReport` when the run may not have one, or when a changed answer has no reason."""
    if problems := _problems(run, repo):
        raise _no_report(run, problems)
    others = _others(run, repo)
    earlier = [other for other in others if other.info.started_at <= run.info.started_at]
    now = {entry.incident_id: entry for entry in repo.answers_now(run.info.incidents).incidents}
    changes, silent = _changes([*earlier, run], now)
    if silent:
        raise _no_report(run, silent)
    kept_aside = repo.kept_aside()
    return Surroundings(
        changes=tuple(changes),
        outdated=tuple(i for i in now if _scored(run.incidents[i]) != _scored(now[i])),
        other_recordings=tuple(
            (other.info.id, i)
            for other in [*earlier, run]
            for i in other.info.incidents
            if i in now and _recording(other.incidents[i]) != _recording(now[i])
        ),
        corrections=kept_aside.corrections if kept_aside.hashes.keys() & now.keys() else None,
        others=tuple(others),
    )


def _no_report(run: Run, problems: Sequence[str]) -> NoReport:
    return NoReport(f"{run.info.id} gets no report:\n- " + "\n- ".join(problems))


def _problems(run: Run, repo: Repo) -> list[str]:
    info, problems = run.info, []
    if info.stage is Stage.DRY:
        problems.append("it is a dry run")
    elif problem := _wrong_set(set(run.incidents), info.stage, repo):
        problems.append(problem)
    if set(info.incidents) != set(run.incidents):
        problems.append("it did not ask every incident of its set")
    if run.missing:
        problems.append(f"it is not complete: {', '.join(run.missing)}")
    if info.uncommitted_changes:
        problems.append("it ran with uncommitted code")
    known, settled = cost(run, [*run.transcripts, *run.failed]), run.spending.settled_usd
    if known != settled:
        problems.append(
            f"its conversations cost {known:.8f} USD and the spending record {settled:.8f}"
        )
    return problems


def _wrong_set(ids: set[str], stage: Stage, repo: Repo) -> str | None:
    if stage is Stage.FINAL:
        # Nothing public tells which id is retired: POA-22 checks that it is the one left out.
        if ids <= repo.kept_aside().hashes.keys() and len(ids) == HALF - 1:
            return None
        return f"its set is not {HALF - 1} of the {HALF} kept-aside incidents"
    half = repo.development_half()
    wanted = {entry.incident_id for entry in half if entry.scenario not in RETIRED}
    if ids == wanted and len(half) == HALF:
        return None
    return f"its set is not the {HALF - len(half) + len(wanted)} incidents of the {stage} stage"


def _others(run: Run, repo: Repo) -> list[Run]:
    """Every other run that asked one of the incidents, the oldest first."""
    folders = [path for path in sorted(repo.runs.iterdir()) if path.is_dir() and path != run.path]
    shared = [
        other
        for other in map(load_run, folders)
        if set(other.info.incidents) & set(run.info.incidents)
    ]
    return sorted(shared, key=lambda other: other.info.started_at)


def _changes(runs: Sequence[Run], now: dict[str, SetEntry]) -> tuple[list[ListedChange], list[str]]:
    """The changes to the answers in the repo, and what is wrong with their reasons.

    The reasons are the repo's and not the run's, so that a forgotten one can still be written
    after a run that cost money.
    """
    listed, problems = [], []
    for incident_id, entry in now.items():
        versions, seen = _versions(entry), {}
        for run in runs:
            if incident_id not in run.info.incidents:
                continue
            copy = run.incidents[incident_id]
            listed_then = len(copy.changes)
            if listed_then > len(entry.changes) or not _listed_in(copy) <= _listed_in(entry):
                problems.append(
                    f"{incident_id}: a change that run {run.info.id} lists is gone from"
                    " changes.json"
                )
            elif (version := _version_of(copy, versions)) is None:
                scored = _scored(copy)
                fields = [name for name in scored if scored[name] != versions[listed_then][name]]
                problems.append(
                    f"{incident_id}: {', '.join(fields)}: changed since run {run.info.id}, and"
                    " changes.json does not say why"
                )
            else:
                seen[run.info.id] = version
        listed += [
            ListedChange(
                incident_id,
                change,
                {name: versions[n - 1][name] for name in change.before},
                {name: versions[n][name] for name in change.before},
                tuple(run_id for run_id, version in seen.items() if version < n),
            )
            for n, change in enumerate(entry.changes, start=1)
        ]
    return listed, problems


def _listed_in(entry: SetEntry) -> set[str]:
    return {change.model_dump_json() for change in entry.changes}


def _versions(entry: SetEntry) -> list[dict[str, Any]]:
    """The answer after 0, 1, 2 ... of its changes, found by undoing them from today's."""
    versions = [_scored(entry)]
    for change in reversed(entry.changes):
        before = {name: _in_order(value) for name, value in change.before.items()}
        versions.insert(0, versions[0] | before)
    return versions


def _version_of(copy: SetEntry, versions: Sequence[dict[str, Any]]) -> int | None:
    """Never before the changes that the copy lists: an answer can come back to what it was, and
    the reason for that would then cover a later change without one."""
    scored, listed = _scored(copy), len(copy.changes)
    return versions.index(scored, listed) if scored in versions[listed:] else None


def _recording(entry: SetEntry) -> tuple[str, dict[str, int]]:
    return entry.evidence_sha256, entry.evidence_lines


def _scored(entry: SetEntry) -> dict[str, Any]:
    data = entry.model_dump(mode="json")
    parts = {name: data["expected"][name] for name in ("cause", "object", "affected_tables")}
    parts |= {name: data[name] for name in ("facts", "question", "origin", "difficulty")}
    return {name: _in_order(value) for name, value in parts.items()}


def _in_order(value: Any) -> Any:
    """The order of tables, facts and ids changes nothing for the score."""
    if isinstance(value, dict):
        return {name: _in_order(part) for name, part in value.items()}
    if isinstance(value, list):
        return sorted(map(_in_order, value), key=lambda part: json.dumps(part, sort_keys=True))
    return value


def report_path(run: Run, repo: Repo) -> Path:
    path = repo.root / "evals/reports" / f"{run.info.id}.md"
    if path.is_symlink():
        raise FormatError(f"reports/{path.name}: is a link")
    return path
