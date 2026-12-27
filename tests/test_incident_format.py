import json
import shutil
from pathlib import Path

import pytest

from evals.expected import load_answer_key
from pipeline_oncall_agent.evidence import RECORDS, load_evidence
from pipeline_oncall_agent.schema import FormatError

FIXTURES = Path(__file__).parent / "fixtures"
FAILURE, HEALTHY = "INC-0001", "INC-0002"
# Stands for a row value: no error may repeat it.
PLANTED = "maria.silva@example.com"


@pytest.fixture
def copy(tmp_path: Path) -> Path:
    shutil.copytree(FIXTURES, tmp_path / "f")
    return tmp_path / "f"


def evidence_folder(copy: Path) -> Path:
    return copy / "incidents" / FAILURE / "evidence"


def change(path: Path, line: int = 1, **fields: object) -> None:
    """Change one record of a JSON Lines file, or a whole JSON file."""
    if path.suffix == ".json":
        path.write_text(json.dumps(json.loads(path.read_text()) | fields))
        return
    lines = path.read_text().splitlines()
    lines[line - 1] = json.dumps(json.loads(lines[line - 1]) | fields)
    path.write_text("\n".join(lines) + "\n")


def evidence_error(copy: Path, incident_id: str = FAILURE) -> str:
    with pytest.raises(FormatError) as error:
        load_evidence(copy / "incidents", incident_id)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    return str(error.value)


def answer_error(copy: Path) -> str:
    evidence = load_evidence(copy / "incidents", FAILURE)
    with pytest.raises(FormatError) as error:
        load_answer_key(copy / "answers", evidence)
    return str(error.value)


def test_failure_fixture_loads() -> None:
    evidence = load_evidence(FIXTURES / "incidents", FAILURE)
    counts = {name: len(getattr(evidence, name)) for name in RECORDS}
    assert counts == {
        "airflow_runs": 2,
        "airflow_tasks": 4,
        "logs": 1,
        "step_runs": 3,
        "dataset_runs": 2,
        "extract_coverage": 1,
        "telemetry_landing": 1,
        "telemetry_offsets": 1,
        "manifest_nodes": 3,
        "lineage": 1,
        "finding_counts": 1,
    }
    assert evidence.step_runs[2].error_type == "trino_resources"
    key = load_answer_key(FIXTURES / "answers", evidence)
    assert key.expected.cause == "resource_exhausted"
    assert len(key.supporting.facts) == 2


def test_healthy_fixture_loads() -> None:
    evidence = load_evidence(FIXTURES / "incidents", HEALTHY)
    assert len(evidence.airflow_tasks) == 5
    assert set(evidence.log_lines) == {"bronze-1", "telemetry-bronze-10"}
    assert evidence.lineage == ()
    key = load_answer_key(FIXTURES / "answers", evidence)
    assert key.expected.cause == "healthy"
    assert key.expected.object is None


# One wrong field for each record type.
WRONG = {
    "airflow_runs": "state",
    "airflow_tasks": "try_number",
    "logs": "total_lines",
    "step_runs": "status",
    "dataset_runs": "rows_read",
    "extract_coverage": "window_start",
    "telemetry_landing": "rows_added",
    "telemetry_offsets": "lag",
    "manifest_nodes": "columns",
    "lineage": "event_type",
    "finding_counts": "count",
}


def test_every_record_type_has_a_wrong_field() -> None:
    assert WRONG.keys() == RECORDS.keys()


@pytest.mark.parametrize(("name", "field"), WRONG.items())
def test_wrong_field_is_named_without_its_value(copy: Path, name: str, field: str) -> None:
    change(evidence_folder(copy) / f"{name}.jsonl", **{field: PLANTED})
    message = evidence_error(copy)
    assert message.startswith(f"{FAILURE}/evidence/{name}.jsonl line 1: {field}: ")
    assert PLANTED not in message


def places(record: object) -> list[tuple[str | int, ...]]:
    """Every place in a record that holds a value."""
    if isinstance(record, dict | list):
        items = record.items() if isinstance(record, dict) else enumerate(record)
        return [(key, *rest) for key, value in items for rest in places(value)]
    return [()]


@pytest.mark.parametrize("name", RECORDS)
def test_no_field_repeats_its_value_in_an_error(copy: Path, name: str) -> None:
    path = evidence_folder(copy) / f"{name}.jsonl"
    original = json.loads(path.read_text().splitlines()[0])
    refused = 0
    for *parents, last in places(original):
        record = json.loads(json.dumps(original))
        target = record
        for key in parents:
            target = target[key]
        # With a space, so that a name refuses it too.
        target[last] = f"{PLANTED} x"
        path.write_text(json.dumps(record))
        try:
            load_evidence(copy / "incidents", FAILURE)
        except FormatError as error:
            refused += 1
            assert PLANTED not in str(error)
    assert refused


def test_unknown_names_that_could_be_values_are_not_repeated(copy: Path) -> None:
    folder = evidence_folder(copy)
    path = folder / "finding_counts.jsonl"
    original = path.read_text()
    change(path, **{PLANTED: 1})
    assert "line 1: <unknown name>: " in evidence_error(copy)
    path.write_text(original.replace('"reason": ', f'"reason": "{PLANTED}", "reason": '))
    assert "line 1: reason: is there twice" in evidence_error(copy)
    path.write_text(
        original.replace('"reason": ', f'"reason": {{"": "{PLANTED}", "": 1}}, "reason": ')
    )
    assert "line 1: <unknown name>: is there twice" in evidence_error(copy)
    path.write_text(original)
    (folder / PLANTED).touch()
    assert PLANTED not in evidence_error(copy)


def test_logs_folder_is_checked_without_an_index(copy: Path) -> None:
    folder = evidence_folder(copy)
    (folder / "logs.jsonl").write_text("")
    assert "logs/<unknown name>: is not in logs.jsonl" in evidence_error(copy)
    shutil.rmtree(folder / "logs")
    assert load_evidence(copy / "incidents", FAILURE).log_lines == {}
    (folder / "logs").write_text("x")
    assert evidence_error(copy).endswith("evidence/logs: is missing")
    (folder / "logs").unlink()
    (folder / "logs").symlink_to(copy)
    assert evidence_error(copy).endswith("evidence/logs: is a link")


def test_error_names_the_line(copy: Path) -> None:
    change(evidence_folder(copy) / "step_runs.jsonl", line=3, status=PLANTED)
    assert "step_runs.jsonl line 3: status: " in evidence_error(copy)


def test_missing_field_is_named(copy: Path) -> None:
    path = evidence_folder(copy) / "finding_counts.jsonl"
    record = json.loads(path.read_text())
    del record["count"]
    path.write_text(json.dumps(record))
    assert "finding_counts.jsonl line 1: count: Field required" in evidence_error(copy)


@pytest.mark.parametrize(
    ("name", "field"),
    [
        ("finding_counts", "business_key"),
        ("finding_counts", "detail"),
        ("manifest_nodes", "compiled_code"),
        ("manifest_nodes", "description"),
    ],
)
def test_field_that_may_not_be_read_is_refused(copy: Path, name: str, field: str) -> None:
    change(evidence_folder(copy) / f"{name}.jsonl", **{field: PLANTED})
    message = evidence_error(copy)
    assert f"{name}.jsonl line 1: {field}: " in message
    assert PLANTED not in message


def test_sql_does_not_pass_as_a_name(copy: Path) -> None:
    change(evidence_folder(copy) / "manifest_nodes.jsonl", columns=["select 1 from x"])
    assert "manifest_nodes.jsonl line 1: columns.0: " in evidence_error(copy)


def test_broken_json_does_not_repeat_the_line(copy: Path) -> None:
    (evidence_folder(copy) / "lineage.jsonl").write_text(f'{{"message": {PLANTED}\n')
    message = evidence_error(copy)
    assert "lineage.jsonl line 1: " in message
    assert PLANTED not in message


def test_incident_file_is_checked(copy: Path) -> None:
    path = evidence_folder(copy) / "incident.json"
    change(path, format_version=2)
    assert "incident.json: format_version: " in evidence_error(copy)
    change(path, format_version=1, incident_id=HEALTHY)
    assert "incident.json: incident_id: " in evidence_error(copy)
    change(path, incident_id=FAILURE, tables_absent=[PLANTED])
    assert "incident.json: tables_absent.0: " in evidence_error(copy)
    record = json.loads(path.read_text())
    del record["tables_absent"]
    path.write_text(json.dumps(record))
    assert "incident.json: tables_absent: Field required" in evidence_error(copy)


@pytest.mark.parametrize("incident_id", ["trino-memory", "INC-00001", "../INC-0001", "INC-0001\n"])
def test_incident_id_is_opaque(copy: Path, incident_id: str) -> None:
    assert evidence_error(copy, incident_id).startswith("incident id: ")


def test_missing_file_is_not_an_empty_one(copy: Path) -> None:
    (evidence_folder(copy) / "lineage.jsonl").unlink()
    assert evidence_error(copy).endswith("lineage.jsonl: is missing")


@pytest.mark.parametrize("extra", ["expected.json", "logs/other.log"])
def test_unknown_file_is_refused(copy: Path, extra: str) -> None:
    (evidence_folder(copy) / extra).write_text("{}")
    assert f"evidence/{extra}: is not " in evidence_error(copy)


@pytest.mark.parametrize("name", ["step_runs.jsonl", "logs/dbt_build-1.log", "logs", "."])
def test_link_is_refused(copy: Path, name: str) -> None:
    path = evidence_folder(copy) / name
    target = copy / "elsewhere"
    path.rename(target)
    path.symlink_to(target)
    assert evidence_error(copy).endswith(": is a link")


def test_log_index_matches_the_files(copy: Path) -> None:
    index = evidence_folder(copy) / "logs.jsonl"
    change(index, total_lines=4)
    assert "logs.jsonl line 1: total_lines: " in evidence_error(copy)
    change(index, total_lines=5)
    index.write_text(index.read_text() * 2)
    assert "logs.jsonl line 2: name: " in evidence_error(copy)


def test_evidence_id_must_name_a_line() -> None:
    evidence = load_evidence(FIXTURES / "incidents", FAILURE)
    assert evidence.has("step_runs:3")
    assert evidence.has("logs/dbt_build-1:5")
    for invented in (
        "step_runs:4",
        "step_runs:0",
        "step_runs:03",
        "logs/dbt_build-1:6",
        "logs/other:1",
        "info:1",
        "log_lines:1",
        "step_runs",
    ):
        assert not evidence.has(invented), invented


def test_linked_answer_folder_is_refused(copy: Path) -> None:
    folder = copy / "answers" / FAILURE
    folder.rename(copy / "elsewhere")
    folder.symlink_to(copy / "elsewhere")
    assert answer_error(copy) == f"{FAILURE}: is a link"


@pytest.mark.parametrize(
    ("file", "fields", "message"),
    [
        ("expected", {"cause": "unknown"}, "cause: "),
        ("expected", {"object": None}, "object: "),
        ("expected", {"object": {"kind": "table", "name": "silver.x"}}, "object: "),
        ("expected", {"cause": "healthy", "affected_tables": []}, "object: "),
        ("expected", {"cause": "healthy", "object": None}, "affected_tables: "),
        ("expected", {"incident_id": HEALTHY}, "incident_id: "),
        ("supporting", {"incident_id": HEALTHY}, "incident_id: "),
        ("supporting", {"facts": []}, "facts: "),
        (
            "supporting",
            {"facts": [{"fact": "x", "evidence_ids": ["step_runs:1", "step_runs:9"]}]},
            "facts.0.evidence_ids.1: is not in the evidence",
        ),
    ],
)
def test_wrong_answer_key_names_the_field(
    copy: Path, file: str, fields: dict[str, object], message: str
) -> None:
    change(copy / "answers" / FAILURE / f"{file}.json", **fields)
    assert f"{FAILURE}/{file}.json: {message}" in answer_error(copy)
