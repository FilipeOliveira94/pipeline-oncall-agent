"""The allowlist gate: every read of the agent asks it first.

The allowlist is the table "What the agent may read" in ``AGENTS.md``. This module
holds the names, and anything it does not name is refused. A new name needs its place
in the canary test (``tests/test_gate.py``).
"""

import json
import posixpath
import re
from enum import StrEnum
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from pipeline_oncall_agent.evidence import (
    DELIVERY,
    LANDED_FILE,
    LINEAGE_TABLE,
    LOG_NAME,
    NOT_A_NAME,
    RAW_DATASET,
    RECORDS,
    Evidence,
    LineageEvent,
    ManifestNode,
    load_evidence,
)
from pipeline_oncall_agent.schema import FormatError, check_incident_id, parse, read_text


class Source(StrEnum):
    REPO = "this repo"
    PLATFORM_DOCS = "the platform's documents"
    BUCKETS = "the platform's buckets"  # <bucket>/<key>
    TABLES = "the platform's tables"  # <schema>.<table>
    AIRFLOW = "the platform's Airflow"  # the path of a GET request


class Refused(Exception):
    """Not in the allowlist. Never says what was asked for, or whether it exists."""

    def __init__(self, source: Source) -> None:
        super().__init__(f"{source}: this is not in the allowlist")


RUN_TABLES = (
    "lakehouse_state.step_runs",
    "lakehouse_state.dataset_runs",
    "lakehouse_state.telemetry_landing",
    "lakehouse_state.telemetry_offsets",
    "ingestion_state.extract_coverage",
)
# Their rows have business keys: a collector reads counts, never rows.
FINDING_TABLES = (
    "bioguardia_biodiversity.fct_bioguardia_biodiversity_quality_findings",
    "bioguardia_operations.fct_bioguardia_operations_quality_findings",
    "bioguardia_reconciliation.fct_bioguardia_reconciliation_findings",
    "bioguardia_reconciliation.fct_bioguardia_stream_findings",
    "bioguardia_restoration.fct_bioguardia_restoration_quality_findings",
    "bioguardia_shared.fct_bioguardia_shared_quality_findings",
    "bioguardia_watershed.fct_bioguardia_watershed_findings",
    "bioguardia_wildfire.fct_bioguardia_wildfire_quality_findings",
)

# Lengths have a limit: the error for a name too long for the disk repeats it.
# An Airflow id as it is in a key: scheduled__2026-12-01T05:00:00+00:00
_ID = r"[A-Za-z0-9_.:+~-]{1,250}"
# As a part of an address. "~" is Airflow's word for "all", and dots climb.
_ONE = rf"(?!(?:~|\.\.?)/){_ID}"
# The spelling of a UTC time in a key is not settled (ODP-220): only characters of a time.
_TIME = r"[0-9][0-9TZ:.+_-]{0,39}"
# The platform writes `_` for any other character of a run id here.
_PART = r"(?!\.{1,2}/)[A-Za-z0-9._-]{1,250}"
_CODE = r"[a-z][a-z0-9_]{0,99}"
# One lineage event. Its parts say which one it is before it is opened.
LINEAGE_EVENT = (
    rf"odp-lineage/runs/(?P<dag_id>{_PART})/(?P<run>{_PART})/(?P<step>[a-z][a-z0-9-]{{0,63}})"
    r"/(?P<attempt>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z)"
    r"/(?P<number>[0-9]{4,9})-(?P<event_type>START|COMPLETE|FAIL)-(?P=step)"
    rf"(?:\.(?P<source_id>{_CODE})\.(?P<dataset>{_CODE}))?\.json"
)
_ALLOWED = {
    # Only the evidence of the gate's own incident.
    Source.REPO: (
        r"incidents/{incident_id}/evidence/"
        rf"(?:incident\.json|(?:{'|'.join(RECORDS)})\.jsonl|logs/{LOG_NAME}\.log)"
    ),
    Source.PLATFORM_DOCS: r"docs/runbooks/[A-Za-z0-9][A-Za-z0-9_-]{0,199}\.md",
    # Not semantic_manifest.json: it has descriptions.
    Source.BUCKETS: (
        rf"odp-airflow-logs/task-logs/dag_id={_ID}/run_id={_ID}/task_id={_ID}/"
        r"(?:map_index=[0-9]+/)?attempt=[0-9]+\.log"
        rf"|odp-dbt-artifacts/(?:latest|runs/[0-9]{{8}}T[0-9]{{6}}Z__{_ID})/manifest\.json"
        # Without a file it is the prefix of a listing.
        rf"|odp-service-logs/telemetry-bronze/(?:{_TIME}/{_TIME}\.log)?"
        # The listings of all runs and of one, and an event.
        rf"|odp-lineage/runs/(?:{_PART}/{_PART}/)?|{LINEAGE_EVENT}"
    ),
    # Runs of one DAG or of all, the tasks of a run, and the attempts of a task.
    Source.AIRFLOW: (
        rf"api/v2/dags/(?:~|{_ONE})/dagRuns"
        rf"|api/v2/dags/{_ONE}/dagRuns/{_ONE}/taskInstances(?:/{_ONE}/tries)?"
    ),
    Source.TABLES: "|".join(re.escape(name) for name in RUN_TABLES + FINDING_TABLES),
}


class Gate:
    """What the agent may read while it works on one incident."""

    def __init__(self, repo: Path, incident_id: str, platform: Path | None = None) -> None:
        check_incident_id(incident_id)
        self._incident_id = incident_id
        self._folders = {Source.REPO: repo, Source.PLATFORM_DOCS: platform}

    def check(self, source: Source, name: str) -> str:
        """Return the name to read, or refuse it. Read that one, not the one asked for."""
        if source in self._folders:
            name = posixpath.normpath(unquote(name))
        # A bucket key is not a path: a client may decode or shorten it after this check.
        pattern = _ALLOWED[source].replace("{incident_id}", self._incident_id)
        if not re.fullmatch(pattern, name):
            raise Refused(source)
        return name

    def read(self, source: Source, path: str) -> str:
        """Read a file of this repo or of the platform's documents, never through a link."""
        name = self.check(source, path)
        file = self._folders.get(source)
        if file is None:
            raise Refused(source)
        for part in name.split("/"):
            file /= part
            if file.is_symlink():
                raise Refused(source)
        return read_text(file, name)

    def evidence(self) -> Evidence:
        """Load the incident, with every file read through this gate."""
        repo = self._folders[Source.REPO]
        # The loader lists the folder, so a link above it is refused first.
        self.read(Source.REPO, f"incidents/{self._incident_id}/evidence/incident.json")
        evidence = load_evidence(
            repo / "incidents",
            self._incident_id,
            read=lambda path, _: self.read(Source.REPO, path.relative_to(repo).as_posix()),
        )
        # A misspelt name would make a table that is not there look like an empty one.
        if set(evidence.info.tables_absent) - {*RUN_TABLES, *FINDING_TABLES}:
            raise FormatError("incident.json: tables_absent: is not a table of the allowlist")
        return evidence


def manifest_nodes(text: str) -> tuple[ManifestNode, ...]:
    """Take the allowed fields out of a raw dbt ``manifest.json``, and nothing else.

    A collector passes the raw text here and keeps only the result.
    """
    try:
        manifest = json.loads(text)
        picked = [
            {
                "unique_id": node.get("unique_id"),
                "name": node.get("name"),
                "schema": node.get("schema"),
                "resource_type": node.get("resource_type"),
                # A source depends on nothing and has no such field.
                "depends_on": node.get("depends_on", {}).get("nodes", []),
                "columns": list(node["columns"].keys()),
            }
            for group in ("nodes", "sources")
            for node in manifest[group].values()
        ]
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        picked = None
    # Outside the except block: the original error, which knows the values, is not chained.
    if picked is None:
        raise FormatError("manifest.json: is not a dbt manifest")
    return tuple(
        parse(ManifestNode, json.dumps(node), f"manifest.json node {n}")
        for n, node in enumerate(picked, start=1)
    )


def lineage_event(text: str, attempt_started_at: str) -> LineageEvent:
    """Take the allowed fields out of a raw OpenLineage event, and nothing else.

    The start of the attempt is only in its name. A collector keeps only the result.
    """
    try:
        event = json.loads(text)
        ours = event["run"]["facets"]["odp_run"]
        picked = {
            "event_type": event["eventType"],
            "event_time": event["eventTime"],
            "attempt_started_at": attempt_started_at,
            **{name: ours[name] for name in ("dag_id", "run_id", "step")},
            # The platform writes an empty text for "none".
            **{
                name: None if ours[name] == "" else ours[name]
                for name in ("source_id", "dataset", "status", "error_type")
            },
            "inputs": [name for item in event["inputs"] for name in _names(item, "input")],
            "outputs": [name for item in event["outputs"] for name in _names(item, "output")],
            "message": None,
        }
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        picked = None
    # Outside the except block: the original error, which knows the values, is not chained.
    if picked is None:
        raise FormatError("a lineage event: is not one of the platform")
    return parse(LineageEvent, json.dumps(picked), "a lineage event")


def _names(item: Any, side: str) -> list[str]:
    """One name for each delivery of a raw dataset, and one for anything else."""
    namespace, name = item["namespace"], item["name"]
    subset = item.get(f"{side}Facets", {}).get("subset")
    parts = subset[f"{side}Condition"]["locations"] if subset else []
    if namespace == "s3://odp-landing":
        names, form = [f"odp-landing/{name}"], LANDED_FILE
    elif namespace == "s3://odp-raw":
        names, form = (
            [f"{name}/{part}" for part in parts] or [name],
            f"{RAW_DATASET}(?:{DELIVERY})?",
        )
    elif namespace.startswith("trino://"):
        names, form = [name.removeprefix("iceberg.")], LINEAGE_TABLE
    else:
        names, form = [""], LINEAGE_TABLE
    return [name if re.fullmatch(form, name) else NOT_A_NAME for name in names]
