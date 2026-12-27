"""The incidents of a run with their right answers, as they were on the day: `incidents.json`.

A run keeps its own copy, so it can be scored again after an answer or a recording changes. The
evidence itself is not in the copy: its hash is, and the number of lines of each file, which is
enough to tell whether a cited id exists.
"""

import datetime as dt
import hashlib
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, JsonValue, ValidationError, field_validator, model_validator

from evals.expected import ExpectedAnswer, SupportingFact, load_answer_key
from pipeline_oncall_agent.causes import Cause
from pipeline_oncall_agent.evidence import RECORDS, load_evidence
from pipeline_oncall_agent.schema import (
    FormatError,
    IncidentId,
    Strict,
    Text,
    check_folder,
    check_incident_id,
    parse,
    read_text,
)

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Origin = Literal["planted", "injected", "real", "normal"]
Difficulty = Literal["direct", "indirect"]
ScoredField = Literal[
    "cause", "object", "affected_tables", "facts", "question", "origin", "difficulty"
]
# The schemas of the platform's dbt/dbt_project.yml at e8713e2, without `gold_audit`. It is
# bookkeeping, as `gold_staging` and `silver_audit` are, and its tables are never expected.
GOLD_SCHEMAS = frozenset(
    "gold_shared brazil_geography marketplace_operations customer_crm seller_acquisition"
    " catalog_commerce storefront_behavior olist_synth_operations bioguardia_shared"
    " bioguardia_biodiversity bioguardia_operations bioguardia_restoration bioguardia_watershed"
    " bioguardia_reconciliation bioguardia_wildfire".split()
)
_LAYERS = GOLD_SCHEMAS | {"bronze", "silver"}


def _schema(table: str) -> str:
    return table.partition(".")[0]


def is_gold(table: str) -> bool:
    return _schema(table) in GOLD_SCHEMAS


class Change(Strict):
    """Why an answer is not the one it was. `before` has the fields that changed, as they were."""

    date: dt.date
    reason: Text
    before: Annotated[dict[ScoredField, JsonValue], Field(min_length=1)]


class Changes(Strict):
    """`evals/answers/<id>/changes.json`. Without the file, nothing changed."""

    incident_id: IncidentId
    changes: Annotated[tuple[Change, ...], Field(min_length=1)]


class About(Strict):
    """`evals/answers/<id>/about.json`: what the recorder knows beside the right answer."""

    incident_id: IncidentId
    question: Text
    origin: Origin
    # As measured on the recording. Null for a healthy run.
    difficulty: Difficulty | None


class SetEntry(Strict):
    incident_id: IncidentId
    question: Text
    origin: Origin
    # Null for a healthy run: there is no cause to find in a log.
    difficulty: Difficulty | None
    expected: ExpectedAnswer
    facts: Annotated[tuple[SupportingFact, ...], Field(min_length=1)]
    changes: tuple[Change, ...]
    evidence_sha256: Sha256
    # By the part of an evidence id before the colon: step_runs, logs/dbt_build-1
    evidence_lines: dict[str, Annotated[int, Field(ge=0)]]

    def has(self, evidence_id: str) -> bool:
        """The same answer as `Evidence.has`, without the evidence."""
        source, _, line = evidence_id.rpartition(":")
        known = re.fullmatch(r"[1-9][0-9]{0,8}", line)
        return known is not None and int(line) <= self.evidence_lines.get(source, 0)

    @model_validator(mode="after")
    def _fits_together(self) -> Self:
        if self.expected.incident_id != self.incident_id:
            raise ValueError("expected: is of another incident")
        healthy = self.expected.cause is Cause.HEALTHY
        if healthy != (self.origin == "normal") or healthy != (self.difficulty is None):
            raise ValueError("origin and difficulty: do not fit the expected cause")
        if not all(self.has(i) for fact in self.facts for i in fact.evidence_ids):
            raise ValueError("facts: an id is not in the evidence")
        # A new schema has to be added above, or its tables would be missing from the Gold overlap.
        if not {_schema(table) for table in self.expected.affected_tables} <= _LAYERS:
            raise ValueError("affected_tables: one is not in a Bronze, Silver or Gold schema")
        return self


class IncidentSet(Strict):
    incidents: Annotated[tuple[SetEntry, ...], Field(min_length=1)]

    @field_validator("incidents")
    @classmethod
    def _in_order(cls, value: tuple[SetEntry, ...]) -> tuple[SetEntry, ...]:
        """One order, so that the same incidents have the same hash."""
        ids = [entry.incident_id for entry in value]
        if ids != sorted(set(ids)):
            raise ValueError("are not in the order of their ids, each once")
        return value

    def as_text(self) -> str:
        """What `incidents.json` holds. The hash of the set is the hash of this text."""
        return self.model_dump_json(indent=1) + "\n"


def set_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def build_set(ids: Iterable[str], incidents: Path, answers: Path) -> IncidentSet:
    """The set of these incidents. An error names the file and the field, never the value."""
    return IncidentSet(incidents=tuple(_entry(i, incidents, answers) for i in sorted(set(ids))))


def _entry(incident_id: str, incidents: Path, answers: Path) -> SetEntry:
    about = load_about(answers, incident_id)
    try:
        return build_entry(
            incident_id, about.question, about.origin, about.difficulty, incidents, answers
        )
    except ValidationError as error:
        problems = [e["msg"] for e in error.errors(include_input=False, include_url=False)]
    # Outside the except block, as in `parse`: the original error knows the values.
    raise FormatError(f"{incident_id}: {'; '.join(problems)}")


def load_about(answers: Path, incident_id: str) -> About:
    check_incident_id(incident_id)
    check_folder(answers / incident_id, incident_id)
    where = f"{incident_id}/about.json"
    about = parse(About, read_text(answers / incident_id / "about.json", where), where)
    if about.incident_id != incident_id:
        raise FormatError(f"{where}: incident_id: is not the name of the folder")
    return about


def build_entry(
    incident_id: str,
    question: str,
    origin: Origin,
    difficulty: Difficulty | None,
    incidents: Path,
    answers: Path,
) -> SetEntry:
    """From `<incidents>/<id>/evidence/` and `<answers>/<id>/`."""
    evidence = load_evidence(incidents, incident_id)
    key = load_answer_key(answers, evidence)
    lines = {name: len(getattr(evidence, name)) for name in RECORDS}
    lines |= {f"logs/{name}": len(text) for name, text in evidence.log_lines.items()}
    return SetEntry(
        incident_id=incident_id,
        question=question,
        origin=origin,
        difficulty=difficulty,
        expected=key.expected,
        facts=key.supporting.facts,
        changes=_changes(answers, incident_id),
        evidence_sha256=_folder_hash(incidents / incident_id / "evidence"),
        evidence_lines=lines,
    )


def _changes(answers: Path, incident_id: str) -> tuple[Change, ...]:
    path, where = answers / incident_id / "changes.json", f"{incident_id}/changes.json"
    if not path.exists() and not path.is_symlink():
        return ()
    found = parse(Changes, read_text(path, where), where)
    if found.incident_id != incident_id:
        raise FormatError(f"{where}: incident_id: is not the name of the folder")
    return found.changes


def _folder_hash(folder: Path) -> str:
    """Of each file's name and content. `load_evidence` has refused links and other files."""
    total = hashlib.sha256()
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        content = hashlib.sha256(path.read_bytes()).hexdigest()
        total.update(f"{content}  {path.relative_to(folder).as_posix()}\n".encode())
    return total.hexdigest()
