"""The form the agent answers with. Whether a cited id exists is a separate check."""

import re
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, ValidationInfo, field_validator

from pipeline_oncall_agent.causes import CAUSES, UNKNOWN, Cause, ObjectKind
from pipeline_oncall_agent.schema import EvidenceId, Strict, TableName, Text

# The headings that every runbook has (ODP-217). The runbook ids are not fixed yet.
RunbookSection = Annotated[
    str,
    StringConstraints(pattern=r"^[^\s#]+#(Symptoms|Confirm|Next step|Do not|Verify the fix)$"),
]

_OBJECT_NAMES: dict[ObjectKind, tuple[str, str]] = {
    "table": (r"[a-z0-9_]+\.[a-z0-9_]+", "<schema>.<table>"),
    "task": (r"[A-Za-z0-9_-]+\.[A-Za-z0-9_.-]+", "<dag_id>.<task_id>"),
    "service": (r"[a-z0-9-]+", "a service of the platform's Compose file"),
}
# The services of the platform's docker-compose.yml, read on 2026-12-27. A name that is only close
# ("postgresql") would be a spelling mistake that counts as a wrong object.
SERVICES = (
    "airflow-apiserver",
    "airflow-dag-processor",
    "airflow-db-create",
    "airflow-init",
    "airflow-scheduler",
    "bioguardia-ops-export",
    "bioguardia-telemetry",
    "debezium",
    "debezium-init",
    "kafka",
    "kafka-init",
    "minio",
    "postgres",
    "spark",
    "stream-checkpoints-init",
    "telemetry-bronze",
    "trino",
    "trino-auth-init",
)


class FaultObject(Strict):
    """The table, task or service at fault, in the one spelling that can be compared."""

    kind: ObjectKind
    name: str

    @field_validator("name")
    @classmethod
    def _spelling(cls, name: str, info: ValidationInfo) -> str:
        if kind := info.data.get("kind"):
            pattern, form = _OBJECT_NAMES[kind]
            if not re.fullmatch(pattern, name):
                raise ValueError(f"a {kind} is written as {form}")
            if kind == "service" and name not in SERVICES:
                raise ValueError(f"the services are {', '.join(SERVICES)}")
        return name


class Verdict(Strict):
    """What the agent's answer and the expected one have in common, and is compared."""

    # First, because the checks of the other fields read it.
    cause: str
    object: FaultObject | None
    affected_tables: tuple[TableName, ...]

    @field_validator("object")
    @classmethod
    def _kind_of_the_cause(
        cls, value: FaultObject | None, info: ValidationInfo
    ) -> FaultObject | None:
        cause = info.data.get("cause", UNKNOWN)
        if value is None or cause == UNKNOWN:
            return value
        if cause == Cause.HEALTHY:
            raise ValueError("must be null when the cause is healthy")
        if value.kind not in (kinds := CAUSES[Cause(cause)].object_kinds):
            raise ValueError(f"must be a {' or a '.join(kinds)} for this cause")
        return value

    @field_validator("affected_tables")
    @classmethod
    def _tables(cls, value: tuple[str, ...], info: ValidationInfo) -> tuple[str, ...]:
        if value and info.data.get("cause") == Cause.HEALTHY:
            raise ValueError("must be empty when the cause is healthy")
        if len(set(value)) != len(value):
            raise ValueError("names a table twice")
        return value


class Claim(Strict):
    text: Text
    evidence_ids: Annotated[tuple[EvidenceId, ...], Field(min_length=1)]


class Answer(Verdict):
    # The object may be null for any cause: the agent can know the cause alone.
    # One flat list, so an error names the field "cause" and nothing else.
    cause: Literal[*(cause.value for cause in Cause), UNKNOWN]
    claims: tuple[Claim, ...]
    runbook_section: RunbookSection | None
    confidence: Literal["high", "medium", "low"]

    @field_validator("claims")
    @classmethod
    def _claims(cls, value: tuple[Claim, ...], info: ValidationInfo) -> tuple[Claim, ...]:
        if not value and info.data.get("cause", UNKNOWN) != UNKNOWN:
            raise ValueError("needs at least one claim, unless the cause is unknown")
        return value
