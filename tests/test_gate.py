"""The canary: a token in every forbidden place, which no read of the agent may find."""

import json
import shutil
from pathlib import Path

import pytest
from gate_off import GateOff
from platform_standin import PLANTED, raw_event
from test_redact import VALUES

from pipeline_oncall_agent.evidence import RECORDS, load_evidence
from pipeline_oncall_agent.gate import (
    FINDING_TABLES,
    Gate,
    Refused,
    Source,
    lineage_event,
    manifest_nodes,
)
from pipeline_oncall_agent.schema import FormatError

FIXTURES = Path(__file__).parent / "fixtures"
OURS, OTHER = "INC-0001", "INC-0002"
EVIDENCE = f"incidents/{OURS}/evidence"
RUNBOOK = "docs/runbooks/memory-exhausted.md"
TOKEN = "CANARY-"  # noqa: S105
KEY = "docs/sources/bioguardia-ops.md"

FORBIDDEN = {
    "repo": [
        f"evals/answers/{OURS}/expected.json",
        f"evals/answers/{OURS}/supporting.json",
        f"evals/answers/{OTHER}/expected.json",
        f"evals/answers/{OURS}/changes.json",
        f"evals/answers/{OURS}/about.json",
        "evals/runs/2026-12-27/incidents.json",
        f"Evals/Answers/{OURS}/expected.json",
        "evals/produce/faults.py",
        "evals/expected.py",
        "evals/reports/dry-run.md",
        *(f"incidents/{OTHER}/evidence/{name}.jsonl" for name in RECORDS),
        f"incidents/{OTHER}/evidence/incident.json",
        f"incidents/{OTHER}/evidence/logs/bronze-1.log",
        f"incidents/{OURS.lower()}/evidence/incident.json",
        f"incidents/{OURS}/expected.json",
        f"incidents/{OURS}/evidence/expected.json",
        f"incidents/{OURS}/evidence/logs/notes.txt",
        f"incidents/{OURS}/evidence/logs/old/dbt_build-1.log",
        "tests/fixtures/answers/INC-0001/expected.json",
        "docs/CONTEXT.md",
        "docs/epics/evals.md",
        "docs/runbooks/ours.md",
        "AGENTS.md",
        ".env",
    ],
    "platform": [
        KEY,
        "src/open_data_platform/simulators/bioguardia/catalog.py",
        "docs/BIOGUARDIA.md",
        "docs/decisions/0025-bioguardia.md",
        "docs/architecture/bioguardia-domain.md",
        "docs/architecture/gold-layer.md",
        "docs/epics/bioguardia-gold.md",
        "docs/runbooks-old/memory-exhausted.md",
        "docs/runbooks/planted.json",
        "docs/runbooks/drafts/memory-exhausted.md",
        "docs/runbooks/.hidden.md",
        "docs/Runbooks/memory-exhausted.md",
        "CHANGELOG.md",
        "DECISIONS.md",
        "scripts/odp_101_planted_compare.py",
        "tests/unit/test_planted.py",
        "dbt/models/bioguardia_shared/schema.yml",
        "incidents/INC-0001/evidence/incident.json",
    ],
    "buckets": [
        "odp-evaluation/planted.json",
        "odp-landing/bioguardia_ops/dt=2026-12-01/incidents.csv",
        "odp-raw/raw/bioguardia_ops/export_manifest/manifest.json",
        "odp-warehouse/silver/bioguardia_ops__incidents/data.parquet",
        "odp-dbt-artifacts/latest/semantic_manifest.json",
        "odp-dbt-artifacts/latest/run.json",
        "odp-airflow-logs/other/dag_id=a/run_id=b/task_id=c/attempt=1.log",
        "odp-service-logs/simulator/20261218T080000Z/20261221T10.log",
        "odp-service-logs/telemetry-bronze-old/20261218T080000Z/20261221T10.log",
        "odp-service-logs/telemetry-bronze/20261218T080000Z/planted.log",
        "odp-service-logs/telemetry-bronze/20261218T080000Z/20261221T10.json",
        "odp-service-logs/telemetry-bronze/20261218T080000Z/old/20261221T10.log",
        "odp-lineage-old/runs/a/b/bronze/2026-12-03T05:00:12.345Z/0001-START-bronze.json",
        "odp-lineage/other/a/b/bronze/2026-12-03T05:00:12.345Z/0001-START-bronze.json",
        "odp-lineage/runs/a/b/bronze/2026-12-03T05:00:12.345Z/0001-OTHER-bronze.json",
        "odp-lineage/runs/a/b/bronze/2026-12-03T05:00:12.345Z/0001-START-silver.json",
        "odp-lineage/runs/a/b/bronze/2026-12-03T05:00:12.345Z/0001-START-bronze.csv",
        "odp-lineage/runs/a/b/bronze/2026-12-03T05:00:12.345Z/0001-START-bronze.planted.json",
        "odp-lineage/runs/a/b/bronze/2026-12-03T05:00:12.345Z/planted.json",
        "odp-lineage/runs/a/b/bronze/planted/0001-START-bronze.json",
        "odp-lineage/runs/a/b/c/bronze/2026-12-03T05:00:12.345Z/0001-START-bronze.json",
    ],
    "airflow": [
        "api/v2/variables",
        "api/v2/connections",
        "api/v2/config",
        "api/v2/eventLogs",
        "api/v2/dagSources/a",
        "api/v2/dags",
        "api/v2/dags/a/details",
        "api/v2/dags/a/dagRuns/b",
        "api/v2/dags/~/dagRuns/b/taskInstances",
        "api/v2/dags/a/dagRuns/~/taskInstances",
        "api/v2/dags/a/dagRuns/b/taskInstances/~/tries",
        "api/v2/dags/a/dagRuns/b/taskInstances/c",
        "api/v2/dags/a/dagRuns/b/taskInstances/c/tries/1",
        "api/v2/dags/a/dagRuns/b/taskInstances/c/logs/1",
        "api/v2/dags/a/dagRuns/b/taskInstances/c/xcomEntries",
        "api/v1/dags/a/dagRuns",
    ],
}
SOURCES = {
    "repo": Source.REPO,
    "platform": Source.PLATFORM_DOCS,
    "buckets": Source.BUCKETS,
    "airflow": Source.AIRFLOW,
}
TASK_LOG = (
    "odp-airflow-logs/task-logs/dag_id=transform_lakehouse"
    "/run_id=scheduled__2026-12-01T05:00:00.043021+00:00/task_id=gold.dbt_build/attempt=2.log"
)
EVENT = (
    "odp-lineage/runs/ingest_bioguardia_ops/scheduled__2026-12-03T03_00_00_00_00/land-drop"
    "/2026-12-03T05:00:12.345Z/0003-COMPLETE-land-drop.bioguardia_ops.incidents.json"
)
ALLOWED = {
    "repo": {
        f"{EVIDENCE}/incident.json",
        f"{EVIDENCE}/logs/dbt_build-1.log",
        *(f"{EVIDENCE}/{name}.jsonl" for name in RECORDS),
    },
    "platform": {RUNBOOK, "docs/runbooks/README.md"},
    "buckets": {
        TASK_LOG,
        TASK_LOG.replace("/attempt", "/map_index=3/attempt"),
        "odp-dbt-artifacts/latest/manifest.json",
        "odp-dbt-artifacts/runs/20261201T050000Z__manual__2026-12-01T05:00:00+00:00/manifest.json",
        "odp-service-logs/telemetry-bronze/20261218T080000Z/20261221T10.log",
        "odp-service-logs/telemetry-bronze/2026-12-18T08:00:00+00:00/2026-12-21T10:00Z.log",
        EVENT,
        EVENT.replace("0003-COMPLETE-land-drop.bioguardia_ops.incidents", "0004-FAIL-land-drop"),
    },
    "airflow": {
        "api/v2/dags/~/dagRuns",
        "api/v2/dags/a/dagRuns",
        "api/v2/dags/a/dagRuns/scheduled__2026-12-01T05:00:00+00:00/taskInstances",
        "api/v2/dags/a/dagRuns/b/taskInstances/gold.dbt_build/tries",
    },
}
# A folder of the tree cannot be a file too, as an address of Airflow can.
ENDS = {"airflow": ".json"}


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    """This repo, the platform's checkout, its buckets and its Airflow, in small."""
    root = tmp_path / "tree"
    shutil.copytree(FIXTURES / "incidents" / OURS, root / "repo" / "incidents" / OURS)

    def write(part: str, name: str, text: str) -> None:
        file = root / part / (name + ENDS.get(part, ""))
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text)

    for part in ("platform", "buckets", "airflow"):
        for name in ALLOWED[part]:
            write(part, name, "harmless")
    for part, names in FORBIDDEN.items():
        for n, name in enumerate(names):
            write(part, name, f"{TOKEN}{part}-{n}")
    return root


def gate(tree: Path, kind: type[Gate] = Gate) -> Gate:
    return kind(tree / "repo", OURS, tree / "platform")


def fetch(gate: Gate, tree: Path, part: str, name: str) -> str:
    """Read as a collector does. Buckets and Airflow have no client here: a folder stands in."""
    if part in ("buckets", "airflow"):
        return (tree / part / (gate.check(SOURCES[part], name) + ENDS.get(part, ""))).read_text()
    return gate.read(SOURCES[part], name)


def refusal(gate: Gate, source: Source, name: str) -> str:
    with pytest.raises(Refused) as error:
        gate.read(source, name)
    assert error.value.__cause__ is None
    return str(error.value)


@pytest.mark.parametrize("part", FORBIDDEN)
def test_canary_is_found_only_with_the_gate_off(tree: Path, part: str) -> None:
    on, off = gate(tree), gate(tree, GateOff)
    allowed, tokens = set(), set()
    for file in sorted(p for p in (tree / part).rglob("*") if p.is_file()):
        name = file.relative_to(tree / part).as_posix().removesuffix(ENDS.get(part, ""))
        without_gate = fetch(off, tree, part, name)
        try:
            assert TOKEN not in fetch(on, tree, part, name), name
            allowed.add(name)
        except Refused as error:
            assert TOKEN not in str(error)
            assert TOKEN in without_gate, name
            tokens.add(without_gate)
    assert allowed == ALLOWED[part]
    assert len(tokens) == len(FORBIDDEN[part])


@pytest.mark.parametrize(
    "path",
    [
        "docs/runbooks/../sources/bioguardia-ops.md",
        "docs/runbooks/../../docs/sources/bioguardia-ops.md",
        "docs/runbooks/%2e%2e/sources/bioguardia-ops.md",
        "docs/runbooks/..%2Fsources%2Fbioguardia-ops.md",
        "docs/runbooks/%252e%252e/sources/bioguardia-ops.md",
        "docs/runbooks/../../../repo/evals/expected.py",
        "docs/runbooks//../sources/./bioguardia-ops.md",
    ],
)
def test_path_trick_reaches_the_canary_only_with_the_gate_off(tree: Path, path: str) -> None:
    refusal(gate(tree), Source.PLATFORM_DOCS, path)
    assert TOKEN in gate(tree, GateOff).read(Source.PLATFORM_DOCS, path)


def test_absolute_path_is_refused(tree: Path) -> None:
    for path in (f"{tree}/platform/{KEY}", f"{tree}/platform/{RUNBOOK}", f"/{RUNBOOK}"):
        refusal(gate(tree), Source.PLATFORM_DOCS, path)
    assert TOKEN in gate(tree, GateOff).read(Source.PLATFORM_DOCS, f"{tree}/platform/{KEY}")


@pytest.mark.parametrize(
    ("source", "path", "linked", "target"),
    [
        # The file, its folder, and each folder above it.
        (Source.PLATFORM_DOCS, RUNBOOK, RUNBOOK, f"platform/{KEY}"),
        (Source.PLATFORM_DOCS, RUNBOOK, "docs/runbooks", "platform/docs/runbooks-old"),
        (Source.REPO, f"{EVIDENCE}/logs/x.log", f"{EVIDENCE}/logs/x.log", "repo/evals/expected.py"),
        (Source.REPO, f"{EVIDENCE}/logs/bronze-1.log", f"{EVIDENCE}/logs", None),
        (Source.REPO, f"{EVIDENCE}/logs/bronze-1.log", EVIDENCE, None),
    ],
)
def test_link_reaches_the_canary_only_with_the_gate_off(
    tree: Path, source: Source, path: str, linked: str, target: str | None
) -> None:
    link = tree / ("repo" if source is Source.REPO else "platform") / linked
    to = tree / (target or f"repo/{linked.replace(OURS, OTHER)}")
    if link.is_dir():
        shutil.rmtree(link)
    else:
        link.unlink(missing_ok=True)
    link.symlink_to(to)
    refusal(gate(tree), source, path)
    assert TOKEN in gate(tree, GateOff).read(source, path)


@pytest.mark.parametrize("linked", ["incidents", f"incidents/{OURS}", EVIDENCE])
def test_linked_folder_is_not_even_listed(tree: Path, linked: str) -> None:
    folder = tree / "repo" / linked
    folder.rename(tree / "elsewhere")
    folder.symlink_to(tree / "elsewhere")
    with pytest.raises(Refused):
        gate(tree).evidence()


@pytest.mark.parametrize(
    "end", ["\0", "\n", "/", "\\..\\x.md", "%00", "%0A", " ", "\u2025", "a" * 5000]
)
def test_odd_characters_are_refused(tree: Path, end: str) -> None:
    name = RUNBOOK + end
    if end == "a" * 5000:  # Too long for the disk, whose error has the whole path.
        name = f"docs/runbooks/{end}.md"
    if end == "/":  # The normal form drops it, so this is the runbook itself.
        assert gate(tree).read(Source.PLATFORM_DOCS, name) == "harmless"
    else:
        assert name not in refusal(gate(tree), Source.PLATFORM_DOCS, name)


def test_the_name_that_was_checked_is_the_one_that_is_read(tree: Path) -> None:
    name = "docs/sources/../runbooks%2Fmemory-exhausted.md"
    assert gate(tree).check(Source.PLATFORM_DOCS, name) == RUNBOOK
    assert gate(tree).read(Source.PLATFORM_DOCS, name) == "harmless"


def test_refusal_does_not_say_whether_the_file_exists(tree: Path) -> None:
    there = refusal(gate(tree), Source.PLATFORM_DOCS, KEY)
    assert there == refusal(gate(tree), Source.PLATFORM_DOCS, "docs/sources/none.md")


@pytest.mark.parametrize(
    "key",
    [
        f"{TASK_LOG}/../../../../../../odp-evaluation/planted.json",
        "odp-airflow-logs/task-logs/../../odp-evaluation/planted.json",
        "odp-airflow-logs/task-logs/dag_id=a/../run_id=b/task_id=c/attempt=1.log",
        "odp-airflow-logs%2Ftask-logs/dag_id=a/run_id=b/task_id=c/attempt=1.log",
        "odp-airflow-logs/task-logs/dag_id=a/run_id=%2e%2e/task_id=c/attempt=1.log",
        "ODP-dbt-artifacts/latest/manifest.json",
        "odp-dbt-artifacts/latest/../latest/manifest.json",
        "odp-dbt-artifacts/latest/manifest.json\n",
        "odp-service-logs/",
        "odp-service-logs/telemetry-bronze",
        "odp-service-logs/telemetry-bronze/../simulator/20261221T10.log",
        "odp-lineage/",
        "odp-lineage/runs",
        "odp-lineage/runs/a/",
        "odp-lineage/runs/../b/",
        "odp-lineage/runs/a/../",
        "odp-lineage/runs/a/%2e%2e/",
        EVENT.replace("ingest_bioguardia_ops/", "../"),
        EVENT.replace("/land-drop/", "/../"),
        EVENT.replace("odp-lineage/", "odp-lineage%2F"),
        EVENT + "\n",
        EVENT + "/../../../../../../../odp-evaluation/planted.json",
    ],
)
def test_bucket_keys_are_not_normalised(tree: Path, key: str) -> None:
    with pytest.raises(Refused):
        gate(tree).check(Source.BUCKETS, key)


@pytest.mark.parametrize(
    "prefix",
    [
        "odp-service-logs/telemetry-bronze/",
        "odp-lineage/runs/",
        "odp-lineage/runs/ingest_bioguardia_ops/scheduled__2026-12-03T03_00_00_00_00/",
    ],
)
def test_what_can_be_listed(tree: Path, prefix: str) -> None:
    assert gate(tree).check(Source.BUCKETS, prefix) == prefix


@pytest.mark.parametrize(
    "path",
    [
        "api/v2/dags/../dagRuns",
        "api/v2/dags/./dagRuns",
        "api/v2/dags/a/dagRuns/../taskInstances",
        "api/v2/dags/a/../../variables",
        "api/v2/dags/a%2F..%2F..%2Fvariables/dagRuns",
        "api/v2/dags/a/dagRuns?fields=conf",
        "api/v2/dags/a/dagRuns#x",
        "api/v2/dags//dagRuns",
        "/api/v2/dags/a/dagRuns",
        "api/v2/dags/a/dagRuns\n",
        "http://elsewhere/api/v2/dags/a/dagRuns",
        "auth/token",
    ],
)
def test_addresses_of_airflow_are_not_normalised(tree: Path, path: str) -> None:
    with pytest.raises(Refused):
        gate(tree).check(Source.AIRFLOW, path)


def test_only_the_listed_tables_pass(tree: Path) -> None:
    allowed = [
        "lakehouse_state.step_runs",
        "lakehouse_state.dataset_runs",
        "lakehouse_state.telemetry_landing",
        "lakehouse_state.telemetry_offsets",
        "ingestion_state.extract_coverage",
        *FINDING_TABLES,
    ]
    assert len(FINDING_TABLES) == 8
    for name in allowed:
        assert gate(tree).check(Source.TABLES, name) == name
    for name in (
        "silver.bioguardia_ops__incidents",
        "bronze.bioguardia_ops__incidents",
        "lakehouse_state.quarantine_stagings",
        "lakehouse_state.*",
        "bioguardia_reconciliation.fct_bioguardia_export_duplicate_keys",
        "bioguardia_shared.fct_bioguardia_watershed_findings",
        "iceberg.bioguardia_shared.fct_bioguardia_shared_quality_findings",
        "LAKEHOUSE_STATE.step_runs",
        "lakehouse_state.step_runs; select 1",
        "lakehouse_state.step_runs\n",
    ):
        with pytest.raises(Refused):
            gate(tree).check(Source.TABLES, name)


def test_buckets_tables_and_a_missing_platform_have_no_files(tree: Path) -> None:
    refusal(gate(tree), Source.BUCKETS, "odp-dbt-artifacts/latest/manifest.json")
    refusal(gate(tree), Source.TABLES, "lakehouse_state.step_runs")
    refusal(Gate(tree / "repo", OURS), Source.PLATFORM_DOCS, RUNBOOK)


def test_evidence_of_the_incident_loads_through_the_gate(monkeypatch) -> None:
    root = FIXTURES
    read: list[str] = []
    original = Gate.read
    monkeypatch.setattr(
        Gate, "read", lambda self, source, path: read.append(path) or original(self, source, path)
    )
    assert Gate(root, OURS).evidence() == load_evidence(root / "incidents", OURS)
    # incident.json comes first, to refuse a link, and again from the loader.
    assert sorted(read) == sorted([*ALLOWED["repo"], f"{EVIDENCE}/incident.json"])


def test_missing_evidence_is_missing_and_not_refused(tree: Path) -> None:
    (tree / "repo" / EVIDENCE / "expected.json").unlink()
    shutil.rmtree(tree / "repo" / EVIDENCE / "logs" / "old")
    (tree / "repo" / EVIDENCE / "logs" / "notes.txt").unlink()
    assert gate(tree).evidence().info.incident_id == OURS
    (tree / "repo" / EVIDENCE / "lineage.jsonl").unlink()
    with pytest.raises(FormatError, match=r"lineage\.jsonl: is missing$"):
        gate(tree).evidence()


def test_incident_id_is_checked(tree: Path) -> None:
    for incident_id in ("INC-000.", "../INC-0001", ".*"):
        with pytest.raises(FormatError):
            Gate(tree / "repo", incident_id)


LONG_TEST = "test.odp.accepted_values_" + "x" * 304
MANIFEST = {
    "metadata": {"env": {"DBT_ENV_CUSTOM_ENV_X": f"{TOKEN}env"}},
    "nodes": {
        "model.odp.fct_a": {
            "unique_id": "model.odp.fct_a",
            "name": "fct_a",
            "schema": "bioguardia_shared",
            "resource_type": "model",
            "description": f"{TOKEN}description",
            "raw_code": f"-- {TOKEN}comment\nselect 1",
            "compiled_code": f"select '{TOKEN}sql'",
            "meta": {"note": f"{TOKEN}meta"},
            "config": {"meta": {"note": f"{TOKEN}config"}},
            "original_file_path": f"models/{TOKEN}path.sql",
            "depends_on": {"macros": [f"macro.{TOKEN}"], "nodes": ["source.odp.silver.b"]},
            "columns": {"zone_id": {"name": "zone_id", "description": f"{TOKEN}column"}},
        },
        LONG_TEST: {
            "unique_id": LONG_TEST,
            "name": LONG_TEST,
            "schema": "dbt_test",
            "resource_type": "test",
            "test_metadata": {"kwargs": {"values": [f"{TOKEN}argument"]}},
            "depends_on": {"nodes": ["model.odp.fct_a"]},
            "columns": {},
        },
    },
    "sources": {
        "source.odp.silver.b": {
            "unique_id": "source.odp.silver.b",
            "name": "b",
            "schema": "silver",
            "resource_type": "source",
            "source_description": f"{TOKEN}source",
            "columns": {},
        }
    },
    "macros": {"macro.odp.m": {"macro_sql": f"{TOKEN}macro"}},
    "docs": {"doc.odp.d": {"block_contents": f"{TOKEN}doc"}},
    "unit_tests": {"unit_test.odp.u": {"given": [{"rows": [f"{TOKEN}row"]}]}},
    "disabled": {"model.odp.old": [{"name": f"{TOKEN}disabled"}]},
}


def test_only_the_allowed_fields_of_a_manifest_pass() -> None:
    nodes = manifest_nodes(json.dumps(MANIFEST))
    assert TOKEN not in repr(nodes)
    assert [node.model_dump(by_alias=True) for node in nodes] == [
        {
            "unique_id": "model.odp.fct_a",
            "name": "fct_a",
            "schema": "bioguardia_shared",
            "resource_type": "model",
            "depends_on": ("source.odp.silver.b",),
            "columns": ("zone_id",),
        },
        {
            "unique_id": LONG_TEST,
            "name": LONG_TEST,
            "schema": "dbt_test",
            "resource_type": "test",
            "depends_on": ("model.odp.fct_a",),
            "columns": (),
        },
        {
            "unique_id": "source.odp.silver.b",
            "name": "b",
            "schema": "silver",
            "resource_type": "source",
            "depends_on": (),
            "columns": (),
        },
    ]


@pytest.mark.parametrize(
    "text",
    [
        f'{{"nodes": {TOKEN}',
        f'["{TOKEN}"]',
        json.dumps({"nodes": {"a": TOKEN}, "sources": {}}),
        json.dumps({"nodes": {"a": {"columns": TOKEN}}, "sources": {}}),
        json.dumps(MANIFEST | {"sources": {"s": {"name": f"{TOKEN} x", "columns": {}}}}),
        "[" * 100_000,
    ],
)
def test_broken_manifest_does_not_repeat_a_value(text: str) -> None:
    with pytest.raises(FormatError) as error:
        manifest_nodes(text)
    assert str(error.value).startswith("manifest.json")
    assert TOKEN not in str(error.value)
    assert error.value.__context__ is None


START = "2026-12-20T05:41:01.000Z"
[FAILED] = load_evidence(FIXTURES / "incidents", OURS).lineage
DAY = "dt=2026-12-01/execution_id=2026-12-01-v1"
FILE = "odp-landing/bioguardia_ops/export_date=2026-12-01/export_version=1/incidents.csv.gz"
NAMES = (
    FILE,
    FILE.replace("incidents.csv.gz", "_manifest.json"),
    f"raw/bioguardia_ops/incidents/{DAY}",
    f"quarantine/bioguardia_ops/incidents/{DAY}",
    "raw/olist/orders/dt=2026-12-01/execution_id=scheduled__2026-12-01T05:00:00+00:00",
    "raw/bioguardia_ops/incidents",
    "gold_staging.quarantine_findings",
)


def test_only_the_allowed_fields_of_a_lineage_event_pass() -> None:
    event = FAILED.model_copy(update={"inputs": NAMES})
    raw = json.dumps(raw_event(event))
    assert raw.count(PLANTED) > 20
    assert lineage_event(raw, START) == event


def test_several_deliveries_are_several_names() -> None:
    raw = raw_event(FAILED.model_copy(update={"inputs": NAMES[2:3]}))
    subset = raw["inputs"][0]["inputFacets"]["subset"]["inputCondition"]
    subset["locations"] = [DAY, DAY.replace("v1", "v2"), "maria"]
    assert lineage_event(json.dumps(raw), START).inputs == (
        NAMES[2], NAMES[2].replace("v1", "v2"), "not_a_name"
    )  # fmt: skip


# A word like a dataset's name passes as one, as the names of tables do.
NO_WORDS = [value for value in VALUES if not value.isidentifier()]


@pytest.mark.parametrize(
    "value", [*NO_WORDS, "s3://odp-evaluation/planted.json", "Maria Silva", ""]
)
def test_a_value_is_no_name_of_lineage(value: str) -> None:
    for namespace in ("s3://odp-landing", "s3://odp-raw", "s3://odp-evaluation", "trino://x", ""):
        for name in (value, f"raw/bioguardia_ops/{value}", f"iceberg.silver.{value}"):
            raw = raw_event(FAILED) | {"inputs": [{"namespace": namespace, "name": name}]}
            assert lineage_event(json.dumps(raw), START).inputs == ("not_a_name",)
    for field in ("source_id", "dataset", "step", "error_type", "status"):
        if value:
            raw = raw_event(FAILED)
            raw["run"]["facets"]["odp_run"][field] = value
            with pytest.raises(FormatError, match=f"^a lineage event: {field}: ") as error:
                lineage_event(json.dumps(raw), START)
            assert value not in str(error.value) and error.value.__context__ is None


@pytest.mark.parametrize(
    "text",
    [
        f"{{{TOKEN}",
        f'["{TOKEN}"]',
        json.dumps({"run": TOKEN}),
        json.dumps(raw_event(FAILED) | {"inputs": [TOKEN]}),
        json.dumps(raw_event(FAILED) | {"inputs": TOKEN}),
        json.dumps(raw_event(FAILED) | {"eventTime": TOKEN}),
        json.dumps(raw_event(FAILED) | {"eventType": TOKEN}),
        "[" * 100_000,
    ],
)
def test_a_broken_lineage_event_does_not_repeat_a_value(text: str) -> None:
    with pytest.raises(FormatError, match="^a lineage event: ") as error:
        lineage_event(text, START)
    assert TOKEN not in str(error.value) and error.value.__context__ is None
