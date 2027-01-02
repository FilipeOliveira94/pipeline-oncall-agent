"""The benchmark's incidents: what each one asks, its right answer and what proves it.

An entry is fixed before anything is recorded. Its rules are data, because the
recorder has to follow them for incidents that nobody may open.
"""

import datetime as dt
import re
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, field_validator, model_validator

from pipeline_oncall_agent.answer import FaultObject
from pipeline_oncall_agent.causes import CAUSES, Cause
from pipeline_oncall_agent.evidence import RECORDS
from pipeline_oncall_agent.schema import IncidentId, Name, Strict, Text, parse, read_text

HEALTHY = "healthy"
FailureKind = Literal[
    "broken_file",
    "drop_not_delivered",
    "contract_mismatch",
    "invalid_records",
    "service_down",
    "resource_exhausted",
    "credential_rejected",
    "transform_defect",
    "open_check",
    "stream",
]
FAILURE_KINDS: tuple[str, ...] = FailureKind.__args__
# Never made, recorded or run (POA-55): the memory failure did not happen reliably, and the disk
# failure is its pair in the other half. Their entries stay, for the hashes and the draw. Nothing
# public may say which of the two is in which half.
RETIRED = frozenset({11, 12})
HEALTHY_RUNS = range(21, 25)
# The dates and tables that this seed breaks are in the platform's public docs.
PUBLIC_SEED = 7

TaskName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]+\.[A-Za-z0-9_.-]+$")]
# A table, or every table that starts so: silver.bioguardia_ops__*
TablePattern = Annotated[str, StringConstraints(pattern=r"^[a-z0-9_]+\.[a-z0-9_]+\*?$")]
OdpIssue = Annotated[str, StringConstraints(pattern=r"^ODP-[0-9]+$")]
Value = str | int | bool | None


class RecordSearch(Strict):
    """Lines of an evidence file. A list of values accepts any of them."""

    file: str
    where: Annotated[dict[str, Value | tuple[str, ...]], Field(min_length=1)]

    @model_validator(mode="after")
    def _names_exist(self) -> "RecordSearch":
        if self.file not in RECORDS or self.file == "logs":
            raise ValueError("file: is not an evidence file with records")
        fields = RECORDS[self.file].model_fields
        known = {field.alias or name for name, field in fields.items()}
        if not known.issuperset(self.where):
            raise ValueError("where: names a field that the evidence file does not have")
        return self


class LogSearch(Strict):
    """Log lines of a task (``<dag_id>.<task_id>``) or of a service."""

    log: Name
    pattern: Text

    @field_validator("pattern")
    @classmethod
    def _compiles(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error:
            raise ValueError("is not a regular expression") from None
        return value


class Fact(Strict):
    """One thing the evidence shows. A line that any of the searches finds proves it."""

    fact: Text
    names_cause: bool
    searches: Annotated[tuple[RecordSearch | LogSearch, ...], Field(min_length=1)]


class Settings(Strict):
    """What the fault injection and the recorder need to repeat the incident."""

    seed: Annotated[int, Field(ge=1)]
    export_date: dt.date | None
    parameters: dict[str, str | int]

    @field_validator("seed")
    @classmethod
    def _not_the_public_seed(cls, value: int) -> int:
        if value == PUBLIC_SEED:
            raise ValueError("is the seed whose defects are public")
        return value


class Entry(Strict):
    incident_id: IncidentId
    # The number in the list that Filipe approved (docs/incident-format.md).
    scenario: Annotated[int, Field(ge=1, le=24)]
    kind: FailureKind | Literal["healthy"]
    question: Text
    cause: Cause
    object: FaultObject | None
    origin: Literal["planted", "injected", "normal"]
    facts: Annotated[tuple[Fact, ...], Field(min_length=1)]
    # The task whose log decides the difficulty. Null when no task failed.
    failing_task: TaskName | None
    # An estimate. POA-14 measures it: direct when an id of a fact that names the
    # cause is within the last 200 lines of the failing task's log.
    expected_difficulty: Literal["direct", "indirect"] | None
    # Affected, in any layer: these tables and every Gold table downstream of them,
    # without the ones whose data is good. The steps are in docs/incident-format.md.
    affected_from: tuple[TablePattern, ...]
    needs: tuple[OdpIssue, ...]
    settings: Settings

    @model_validator(mode="after")
    def _agrees_with_the_cause(self) -> "Entry":
        kinds = CAUSES[self.cause].object_kinds or (None,)
        if (self.object.kind if self.object else None) not in kinds:
            raise ValueError("object: is not of a kind that this cause has")
        healthy = self.cause == Cause.HEALTHY
        if healthy != (self.kind == HEALTHY) or healthy != (self.origin == "normal"):
            raise ValueError("kind: does not agree with the cause and the origin")
        if healthy != (self.expected_difficulty is None) or healthy != (not self.affected_from):
            raise ValueError("expected_difficulty and affected_from: only a failure has them")
        if self.failing_task is None and self.expected_difficulty == "direct":
            raise ValueError("expected_difficulty: is direct without a failing task")
        if healthy and self.failing_task is not None:
            raise ValueError("failing_task: a healthy run has none")
        if not healthy and not any(fact.names_cause for fact in self.facts):
            raise ValueError("facts: none names the cause")
        return self


def load_entry(path: Path) -> Entry:
    """Errors name the file and field, never the value."""
    entry = parse(Entry, read_text(path, path.name), path.name)
    if path.name != f"{entry.incident_id}.json":
        raise ValueError(f"{path.name}: incident_id: is not the name of the file")
    return entry


def is_a_half(entries: Sequence[Entry]) -> bool:
    """One incident of each failure kind and two healthy ones, on one simulator seed."""
    kinds = Counter(entry.kind for entry in entries)
    return (
        kinds == Counter({**dict.fromkeys(FAILURE_KINDS, 1), HEALTHY: 2})
        and len({entry.incident_id for entry in entries}) == len(entries)
        and len({entry.settings.seed for entry in entries}) == 1
    )


def hard(entries: Sequence[Entry]) -> int:
    return sum(entry.expected_difficulty == "indirect" for entry in entries)
