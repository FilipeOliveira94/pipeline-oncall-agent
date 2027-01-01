"""A made-up entry, stack and platform for the recorder's tests."""

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

from platform_standin import Platform

from evals.catalogue import Entry
from evals.recorder.checks import Column, StackValues
from evals.recorder.collect import WHOLE
from evals.recorder.recording import record
from evals.split import Places
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.evidence import Evidence, load_evidence
from pipeline_oncall_agent.gate import Gate

FIXTURES = Path(__file__).parent / "fixtures"
ID = "INC-0001"
DBT = "transform_lakehouse.dbt_build"
MART = "bioguardia_operations.mart_bioguardia_patrol_coverage"
FINDINGS = "bioguardia_operations.fct_bioguardia_operations_quality_findings"
# Made up. The second one is the password from before a rotation.
PASSWORDS = ("3f9ab27c11d04e5f8a6b7c8d9e0f1a2b3c4d5e6f", 'old/pass wörd"+1')
STAFF, PATROL, REMARK = "Marina Duarte", "PTR-004711", "remark number 17"
STACK = StackValues(
    PASSWORDS,
    (
        Column("staff.full_name", [STAFF, None], personal=True),
        Column("patrols.patrol_id", [PATROL], key=True),
        Column("zones.remark", [f"remark number {n}" for n in range(51)]),
    ),
)


def an_entry(**changes: Any) -> Entry:
    raw = {
        "incident_id": ID,
        "scenario": 16,
        "kind": "transform_defect",
        "question": "Why is patrol coverage old?",
        "cause": "resource_exhausted",
        "object": {"kind": "task", "name": DBT},
        "origin": "injected",
        "facts": [
            {
                "fact": "Trino stopped the query at its memory limit",
                "names_cause": True,
                "searches": [
                    {"log": DBT, "pattern": "EXCEEDED_LOCAL_MEMORY_LIMIT"},
                    {"file": "step_runs", "where": {"error_type": "trino_resources"}},
                ],
            },
            {
                "fact": "The findings table was skipped",
                "names_cause": False,
                "searches": [{"log": DBT, "pattern": r"^2 of 2 SKIP"}],
            },
        ],
        "failing_task": DBT,
        "expected_difficulty": "direct",
        "affected_from": [MART],
        "needs": [],
        "settings": {"seed": 5, "export_date": "2026-12-19", "parameters": {}},
    }
    return Entry.model_validate_json(json.dumps(raw | changes))


def healthy() -> Entry:
    """For the second fixture, a run with nothing to do."""
    found = {"file": "step_runs", "where": {"status": "skipped"}}
    return an_entry(
        incident_id="INC-0002", scenario=21, kind="healthy", cause="healthy", object=None,
        origin="normal", failing_task=None, expected_difficulty=None, affected_from=[],
        facts=[{"fact": "Nothing was new", "names_cause": False, "searches": [found]}],
    )  # fmt: skip


def evidence(incident_id: str = ID) -> Evidence:
    return load_evidence(FIXTURES / "incidents", incident_id)


def with_log(found: Evidence, *lines: str, name: str = "dbt_build-1", first: bool = False):
    """Lines after the ones of the log, or before them."""
    own = found.log_lines[name]
    both = (*lines, *own) if first else (*own, *lines)
    return replace(found, log_lines={**found.log_lines, name: both})


def collectors(found: Evidence | Platform, **more: Any) -> Collectors:
    """``clean`` stands for a redaction that misses something."""
    platform = found if isinstance(found, Platform) else Platform(found)
    return Collectors(platform.live(Gate(FIXTURES, ID)), WHOLE, **more)


def places_of(root: Path, *kept_aside: str) -> Places:
    """A made-up split, beside ``root``, whose private folder is ``root``."""
    ids = [*kept_aside, *(f"INC-{n:04x}" for n in range(0x5000, 0x500C))][:12]
    file = root.with_name(f"{root.name}-kept-aside.json")
    root.mkdir(parents=True, exist_ok=True)
    file.write_text(json.dumps({"hashes": dict.fromkeys(ids, "0" * 64), "corrections": []}))
    return Places(root / "incidents", file, root)


def save(
    root: Path,
    entry: Entry | None = None,
    found: Evidence | Platform | Collectors | None = None,
    stack: StackValues = STACK,
    kept_aside: bool = False,
) -> None:
    """Record it into ``root``, as this repo or as the private folder."""
    entry = entry or an_entry()
    found = found or evidence(entry.incident_id)
    source = found if isinstance(found, Collectors) else collectors(found)
    places = places_of(root, *([entry.incident_id] if kept_aside else []))
    repo = root / "not_here" if kept_aside else root
    record(entry, source, stack, repo, places, "0.5.0")
    assert not (root / "not_here").exists()


def files(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}
