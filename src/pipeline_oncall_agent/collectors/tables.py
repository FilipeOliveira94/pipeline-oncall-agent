"""The platform's own tables that a collector reads, and in which order."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from pipeline_oncall_agent.collectors.items import Row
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
    """Newest first by ``time``, and the rows of one time by the primary key.

    Before them comes the newest row of each ``series``, so one that stopped long ago is not
    cut off behind the others.
    """

    name: str
    model: type[Strict]
    key: tuple[str, ...]
    time: str
    failed_first: bool = False
    series: tuple[str, ...] = ()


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
        series=("dataset",),
    ),
    "telemetry_offsets": Table(
        "lakehouse_state.telemetry_offsets",
        TelemetryOffsets,
        ("observed_at", "dataset", "kafka_partition"),
        "observed_at",
        series=("dataset", "kafka_partition"),
    ),
}


def in_order(table: Table, rows: Iterable[Row]) -> list[Row]:
    ordered = sorted(rows, key=lambda row: [getattr(row.data, name) for name in table.key])
    ordered.sort(key=lambda row: getattr(row.data, table.time), reverse=True)
    if table.failed_first:
        ordered.sort(key=lambda row: row.data.status != "failed")
    if table.series:
        newest: dict[tuple[object, ...], str] = {}
        for row in ordered:
            newest.setdefault(tuple(getattr(row.data, name) for name in table.series), row.id)
        first = set(newest.values())
        ordered.sort(key=lambda row: row.id not in first)
    return ordered


def newest_finding_first(count: FindingCount) -> tuple[object, ...]:
    """A table without dates has only what is open now, so it comes first."""
    age = -count.date.toordinal() if count.date else -(10**7)
    return age, count.check, count.reason, count.table
