"""The platform's own tables that a collector reads, and in which order."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from pipeline_oncall_agent.evidence import (
    DatasetRun,
    ExtractCoverage,
    FindingCount,
    StepRun,
    TelemetryLanding,
    TelemetryOffsets,
)
from pipeline_oncall_agent.schema import Strict

NO_TABLE = "the platform has no such table yet"
NO_FINDING_TABLE = "the platform has no finding table yet"
NO_FINDING = "no finding in the tables of the last Gold build"


@dataclass(frozen=True, slots=True)
class Table:
    """Newest first by ``time``, and the rows of one time by the primary key."""

    name: str
    model: type[Strict]
    key: tuple[str, ...]
    time: str
    failed_first: bool = False


TABLES: Mapping[str, Table] = {
    "step_runs": Table(
        "lakehouse_state.step_runs", StepRun, ("run_label", "step", "started_at"), "started_at"
    ),
    "dataset_runs": Table(
        "lakehouse_state.dataset_runs",
        DatasetRun,
        ("run_label", "layer", "source_id", "dataset"),
        "recorded_at",
        failed_first=True,
    ),
    "extract_coverage": Table(
        "ingestion_state.extract_coverage",
        ExtractCoverage,
        ("source_id", "dataset", "execution_id"),
        "window_start",
    ),
    "telemetry_landing": Table(
        "lakehouse_state.telemetry_landing",
        TelemetryLanding,
        ("hour_start", "dataset"),
        "hour_start",
    ),
    "telemetry_offsets": Table(
        "lakehouse_state.telemetry_offsets",
        TelemetryOffsets,
        ("observed_at", "dataset", "kafka_partition"),
        "observed_at",
    ),
}


def in_order[T](table: Table, rows: Iterable[T], data: Callable[[T], Any]) -> list[T]:
    ordered = sorted(rows, key=lambda row: [getattr(data(row), name) for name in table.key])
    ordered.sort(key=lambda row: getattr(data(row), table.time), reverse=True)
    if table.failed_first:
        ordered.sort(key=lambda row: data(row).status != "failed")
    return ordered


def newest_finding_first(count: FindingCount) -> tuple[object, ...]:
    """A table without dates has only what is open now, so it comes first."""
    age = -count.date.toordinal() if count.date else -(10**7)
    return age, count.check, count.reason, count.table
