"""The tables that a failure left with missing, wrong or old data.

The five steps are in ``docs/incident-format.md``, "Affected tables".
"""

import datetime as dt
import re
from collections.abc import Callable, Mapping
from fnmatch import fnmatchcase

from evals.catalogue import Entry
from evals.incident_set import is_gold
from pipeline_oncall_agent.collectors.graph import TABLE_TYPES, related, table_of
from pipeline_oncall_agent.evidence import Evidence

TRANSFORM = "transform_lakehouse"
# Of BioGuardia's operations, without schema and source. The evidence does not say it.
MONTHLY = frozenset({"canopy_surveys"})
SNAPSHOTS = frozenset({"reserves", "zones", "staff", "devices", "species", "citizen_reporters"})
HISTORY, ITS_TABLE, ITS_STEP = "devices_scd2", "devices", "silver-scd2"


def affected_tables(
    entry: Entry, evidence: Evidence, waiting: Mapping[str, dt.date] | None = None
) -> tuple[str, ...]:
    """``waiting`` has the day of the stopped export for each source where it is not the one of
    the settings, such as another source that an open check holds back."""
    nodes = [n for n in evidence.manifest_nodes if n.resource_type in TABLE_TYPES and n.schema_name]
    tables = {node.unique_id: table_of(node) for node in nodes}
    own = entry.settings.parameters.get("corrected_date")
    day = dt.date.fromisoformat(own) if isinstance(own, str) else entry.settings.export_date
    loads = _Loads(evidence, lambda source: (waiting or {}).get(source, day))

    start = {
        id_
        for id_, table in tables.items()
        if any(fnmatchcase(table, pattern) for pattern in entry.affected_from)
        and not loads.would_not_change(table)
    }
    below = related(nodes, start, "downstream")
    found = {tables[id_] for id_ in start}
    found |= {tables[id_] for id_ in below if is_gold(tables[id_])}
    if (entry.failing_task or "").partition(".")[0] == TRANSFORM:
        found = {table for table in found if is_gold(table) or not loads.is_good(table)}
    if entry.object and entry.object.kind == "table":
        found.add(entry.object.name)
    return tuple(sorted(found & {table for table in tables.values() if _counts(table)}))


def _counts(table: str) -> bool:
    """Neither a model that never becomes a table nor the platform's own bookkeeping."""
    layer, _, name = table.partition(".")
    return (is_gold(table) or layer in ("bronze", "silver")) and not name.startswith("int_")


class _Loads:
    """Which exports landed, and which run wrote which table after that."""

    def __init__(self, evidence: Evidence, stopped: Callable[[str], dt.date | None]) -> None:
        self._stopped = stopped
        self._landed: dict[tuple[str, dt.date], dt.datetime] = {}
        for row in evidence.extract_coverage:
            # An export has the name of its day and version: 2026-12-02-v1
            if named := re.fullmatch(r"(\d{4}-\d\d-\d\d)-v\d+", row.execution_id):
                key = row.source_id, dt.date.fromisoformat(named[1])
                self._landed[key] = max(row.recorded_at, self._landed.get(key, row.recorded_at))
        started = {
            run.run_id: run.start_date
            for run in evidence.airflow_runs
            if run.dag_id == TRANSFORM and run.start_date
        }
        self._written: dict[str, list[dt.datetime]] = {}
        for row in evidence.dataset_runs:
            if row.status == "ran" and row.layer != "gold" and row.run_label in started:
                table = f"{row.layer}.{row.source_id}__{row.dataset}"
                self._written.setdefault(table, []).append(started[row.run_label])
        self._history_steps = [
            started[step.run_label]
            for step in evidence.step_runs
            if (step.step, step.status) == (ITS_STEP, "ran") and step.run_label in started
        ]

    def would_not_change(self, table: str) -> bool:
        """The stopped export has nothing for this table, or nothing that it would take."""
        layer, source, name = _parts(table)
        day = self._stopped(source)
        if day is None or source != "bioguardia_ops":
            return False
        if name in MONTHLY:
            return day.day != 1
        if layer != "silver" or name not in {*SNAPSHOTS, HISTORY}:
            return False
        later = [when for (of, other), when in self._landed.items() if of == source and other > day]
        return any(self._wrote(table, when) for when in later)

    def is_good(self, table: str) -> bool:
        """A run wrote it after the stopped export landed."""
        _, source, _ = _parts(table)
        day = self._stopped(source)
        landed = self._landed.get((source, day)) if day else None
        return landed is not None and self._wrote(table, landed)

    def _wrote(self, table: str, since: dt.datetime) -> bool:
        layer, source, name = _parts(table)
        if (layer, name) != ("silver", HISTORY):
            return any(run >= since for run in self._written.get(table, ()))
        # It has no row of its own, and its step says "ran" also when it wrote nothing.
        runs = [r for r in self._written.get(f"silver.{source}__{ITS_TABLE}", ()) if r >= since]
        return bool(runs) and any(step >= min(runs) for step in self._history_steps)


def _parts(table: str) -> tuple[str, str, str]:
    layer, _, rest = table.partition(".")
    source, _, name = rest.partition("__")
    return layer, source, name
