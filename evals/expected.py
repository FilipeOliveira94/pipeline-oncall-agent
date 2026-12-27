"""The answer key of one incident: ``evals/answers/<id>/``, apart from its evidence."""

from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

from pydantic import Field, ValidationInfo, field_validator

from pipeline_oncall_agent.answer import FaultObject, Verdict
from pipeline_oncall_agent.causes import CAUSES, Cause
from pipeline_oncall_agent.evidence import Evidence
from pipeline_oncall_agent.schema import (
    EvidenceId,
    FormatError,
    IncidentId,
    Strict,
    Text,
    check_folder,
    parse,
    read_text,
)


class ExpectedAnswer(Verdict):
    """``expected.json``. ``unknown`` is not a cause, and the object is required."""

    cause: Cause
    incident_id: IncidentId

    @field_validator("object")
    @classmethod
    def _kind_of_the_cause(
        cls, value: FaultObject | None, info: ValidationInfo
    ) -> FaultObject | None:
        if (cause := info.data.get("cause")) is None:
            return value
        kinds = CAUSES[cause].object_kinds
        if kinds and (value is None or value.kind not in kinds):
            raise ValueError(f"must be a {' or a '.join(kinds)} for this cause")
        return value


class SupportingFact(Strict):
    """One thing the evidence shows. Any of its ids proves it."""

    fact: Text
    evidence_ids: Annotated[tuple[EvidenceId, ...], Field(min_length=1)]


class SupportingEvidence(Strict):
    """``supporting.json``. Every incident has a fact, healthy ones included."""

    incident_id: IncidentId
    facts: Annotated[tuple[SupportingFact, ...], Field(min_length=1)]


@dataclass(frozen=True, slots=True)
class AnswerKey:
    expected: ExpectedAnswer
    supporting: SupportingEvidence


def load_answer_key(root: Path, evidence: Evidence) -> AnswerKey:
    """Load ``<root>/<id>/`` and check its evidence ids against the recording."""
    incident_id = evidence.info.incident_id
    folder = root / incident_id
    check_folder(folder, incident_id)
    expected_file = f"{incident_id}/expected.json"
    supporting_file = f"{incident_id}/supporting.json"
    key = AnswerKey(
        parse(ExpectedAnswer, read_text(folder / "expected.json", expected_file), expected_file),
        parse(
            SupportingEvidence,
            read_text(folder / "supporting.json", supporting_file),
            supporting_file,
        ),
    )
    for part, file in ((key.expected, expected_file), (key.supporting, supporting_file)):
        if part.incident_id != incident_id:
            raise FormatError(f"{file}: incident_id: is not the incident of the evidence")
    for f, fact in enumerate(key.supporting.facts):
        for i, evidence_id in enumerate(fact.evidence_ids):
            if not evidence.has(evidence_id):
                raise FormatError(
                    f"{supporting_file}: facts.{f}.evidence_ids.{i}: is not in the evidence"
                )
    return key
