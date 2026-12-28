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
from urllib.parse import unquote

from pipeline_oncall_agent.evidence import LOG_NAME, RECORDS, Evidence, ManifestNode, load_evidence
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
