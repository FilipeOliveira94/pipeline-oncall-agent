"""The live backend, against stand-ins for Airflow and MinIO."""

import json
from collections.abc import Callable
from pathlib import Path

import httpx2
import pytest
from botocore.exceptions import EndpointConnectionError
from gate_off import GateOff
from platform_standin import AIRFLOW, PASSWORD, PLANTED, Platform
from pydantic import TypeAdapter
from test_redact import VALUES

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.collectors.items import Limits, LogResult
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.evidence import ServiceSource, TaskSource
from pipeline_oncall_agent.gate import Gate, Refused, Source
from pipeline_oncall_agent.schema import EvidenceId, FormatError

FIXTURES = Path(__file__).parent / "fixtures"
TRANSFORM = "transform_lakehouse"
RUN = "asset_triggered__2026-12-20T05:20:00+00:00"
DBT = TaskSource(kind="task", dag_id=TRANSFORM, run_id=RUN, task_id="dbt_build", try_number=1)
DBT_LOG = f"odp-airflow-logs/task-logs/dag_id={TRANSFORM}/run_id={RUN}/task_id=dbt_build"
STREAM = ServiceSource.model_validate_json(
    '{"kind": "service", "service": "telemetry-bronze", "started_at": "2026-12-18T08:00:00Z"}'
)
START = "odp-service-logs/telemetry-bronze/20261218T080000Z"


def gate(incident_id: str = "INC-0001", kind: type[Gate] = Gate) -> Gate:
    return kind(FIXTURES, incident_id)


@pytest.fixture
def platform() -> Platform:
    return Platform(gate().evidence())


@pytest.fixture
def collectors(platform: Platform) -> Collectors:
    return Collectors(platform.live(gate()))


def log_content(log: LogResult) -> dict[str, object]:
    ids = [line.id for line in log.lines]
    return {
        "lines": [(line.time, line.text) for line in log.lines],
        "failures": [(ids.index(f.id), f.fields) for f in log.failures],
        "first_error": log.first_error and ids.index(log.first_error),
        "matches": [ids.index(match) for match in log.matches],
        "left_out": log.left_out,
        "missing": log.missing is not None,
    }


def content(collectors: Collectors) -> dict[str, object]:
    """All that the collectors give for an incident, without the ids and links."""
    runs = collectors.list_runs()
    failed = collectors.list_runs(dag_id=TRANSFORM, state="failed")
    found: dict[str, object] = {
        "runs": [run.fields for run in runs.items],
        "failed": [run.fields for run in failed.items],
    }
    for run in runs.items:
        dag_id, run_id = run.fields["dag_id"], run.fields["run_id"]
        tasks = collectors.run_states(dag_id, run_id)
        found[f"tasks {dag_id}"] = [task.fields for task in tasks.items]
        for task in tasks.items:
            named = {name: task.fields[name] for name in ("task_id", "try_number")}
            source = TaskSource(kind="task", dag_id=dag_id, run_id=run_id, **named)
            log = log_content(collectors.read_log(source, search="relation"))
            assert log["missing"] is not task.fields["has_log"]
            found[f"log {dag_id} {named}"] = log
    starts = collectors.service_logs("telemetry-bronze").items
    found["starts"] = [start.fields for start in starts]
    found["stream"] = log_content(collectors.read_log(STREAM))
    return found


@pytest.mark.parametrize("incident_id", ["INC-0001", "INC-0002"])
def test_a_recording_and_the_live_platform_give_the_same(incident_id: str) -> None:
    platform = Platform(gate(incident_id).evidence())
    live = content(Collectors(platform.live(gate(incident_id))))
    assert live == content(Collectors(Recorded(gate(incident_id))))
    assert len(live["runs"]) == 2 if incident_id == "INC-0001" else live["stream"]["lines"]


def test_ids_and_links(collectors: Collectors) -> None:
    quoted = "asset_triggered__2026-12-20T05%3A20%3A00%2B00%3A00"
    run = collectors.list_runs(dag_id=TRANSFORM).items[0]
    assert run.id == f"airflow_runs:{TRANSFORM}/{RUN}"
    assert run.link == f"{AIRFLOW}/dags/{TRANSFORM}/runs/{quoted}"
    task = collectors.run_states(TRANSFORM, RUN).items[2]
    assert task.id == f"airflow_tasks:{TRANSFORM}/{RUN}/dbt_build/1"
    assert task.link == f"{run.link}/tasks/dbt_build?try_number=1"
    line = collectors.read_log(DBT).lines[3]
    assert line.id == f"logs:{TRANSFORM}/{RUN}/dbt_build/1:4"
    assert line.link == f"s3://{DBT_LOG}/attempt=1.log:4"
    for item in (run, task, line):
        TypeAdapter(EvidenceId).validate_python(item.id)


def test_ids_of_a_service_log_stay_when_an_old_hour_is_deleted(platform: Platform) -> None:
    platform.objects = {
        f"{START}/20261221T{hour}.log": f"{hour}:00 one\n{hour}:01 two\n".encode()
        for hour in ("11", "09", "10")
    }
    collectors = Collectors(platform.live(gate()))
    (start,) = collectors.service_logs("telemetry-bronze").items
    assert (start.id, start.link) == ("logs:telemetry-bronze/20261218T080000Z", f"s3://{START}/")
    before = collectors.read_log(STREAM).lines
    assert [line.text[:5] for line in before] == [
        "09:00", "09:01", "10:00", "10:01", "11:00", "11:01",
    ]  # fmt: skip
    assert before[2].id == "logs:telemetry-bronze/20261218T080000Z/20261221T10:1"
    assert before[2].link == f"s3://{START}/20261221T10.log:1"
    TypeAdapter(EvidenceId).validate_python(before[2].id)
    del platform.objects[f"{START}/20261221T09.log"]
    assert collectors.read_log(STREAM).lines == before[2:]


def test_a_start_in_another_spelling_and_an_odd_object(platform: Platform) -> None:
    folder = "odp-service-logs/telemetry-bronze"
    platform.objects |= {
        f"{folder}/2026-12-18T08:00:00+00:00/2026-12-21T10:00Z.log": b"extended\n",
        f"{folder}/20261219T080000Z/20261221T10.log": b"newer\n",
        f"{folder}/20261340T990000Z/20261221T10.log": b"no such time\n",
        f"{folder}/notes.txt": PLANTED.encode(),
    }
    platform.page = 2
    result = Collectors(platform.live(gate())).service_logs("telemetry-bronze")
    starts = [item.fields["started_at"] for item in result.items]
    assert starts == ["2026-12-19T08:00:00Z", "2026-12-18T08:00:00Z"]
    assert result.left_out == ("2 other objects of the service are not shown",)
    assert sum(request.startswith("GET buckets") for request in platform.requests) == 2
    assert Collectors(platform.live(gate())).read_log(STREAM).left_out == result.left_out


def test_runs_are_read_page_by_page_and_only_as_many_as_needed(platform: Platform) -> None:
    first = platform.runs[0]
    platform.runs = [
        first | {"dag_run_id": f"r{n:03}", "start_date": f"2026-12-20T00:{n // 60:02}:{n % 60:02}Z"}
        for n in range(120)
    ]
    collectors = Collectors(platform.live(gate()))
    result = collectors.list_runs()
    assert [run.fields["run_id"] for run in result.items[:2]] == ["r119", "r118"]
    assert result.left_out[-1] == f"{120 - len(result.items)} of 120 records are not shown"
    reads = [request for request in platform.requests if request.startswith("GET")]
    assert reads == ["GET airflow:api/v2/dags/~/dagRuns"]

    # For the recorder. A run that starts meanwhile moves the others by one.
    whole = Limits(records=1000, characters=10**9)
    records = platform.live(gate()).runs(None, None).items
    ids = [next(records).id for _ in range(50)]
    platform.runs.append(first | {"dag_run_id": "new", "start_date": "2026-12-20T01:00:00Z"})
    ids += [record.id for record in records]
    assert len(ids) == len(set(ids)) == 120
    assert len(Collectors(platform.live(gate()), whole).list_runs().items) == 121


def test_every_attempt_of_a_task_and_no_mapped_part(platform: Platform) -> None:
    dbt = next(row for row in platform.attempts if row["task_id"] == "dbt_build")
    second = {"try_number": 2, "state": "success", "start_date": "2026-12-20T05:50:00Z"}
    platform.attempts += [dbt | second, dbt | {"task_id": "m", "map_index": 0}]
    result = Collectors(platform.live(gate())).run_states(TRANSFORM, RUN)
    attempts = [
        (task.fields["try_number"], task.fields["state"], task.fields["has_log"])
        for task in result.items
        if task.fields["task_id"] == "dbt_build"
    ]
    assert attempts == [(1, "failed", True), (2, "success", False)]
    assert result.left_out == ("1 parts of mapped tasks are not shown",)


def test_what_is_not_there_is_missing(platform: Platform, collectors: Collectors) -> None:
    platform.objects.clear()
    assert collectors.list_runs(dag_id="none").missing == "Airflow has no such run"
    assert collectors.run_states(TRANSFORM, "none").missing == "Airflow has no task of such a run"
    assert collectors.read_log(DBT).missing.startswith("MinIO has no such log")
    assert collectors.read_log(STREAM).missing == "MinIO has no log of this start"
    assert collectors.service_logs("telemetry-bronze").missing is not None


ASK_AIRFLOW: Callable[[Collectors], object] = lambda c: c.list_runs()  # noqa: E731
ASK_MINIO: Callable[[Collectors], object] = lambda c: c.read_log(DBT)  # noqa: E731
ASK_LIST: Callable[[Collectors], object] = lambda c: c.read_log(STREAM)  # noqa: E731
ASK_TASKS: Callable[[Collectors], object] = lambda c: c.run_states(TRANSFORM, RUN)  # noqa: E731
DOWN = "http://CANARY-address"


@pytest.mark.parametrize(
    ("ask", "failure", "message", "requests"),
    [
        (ASK_AIRFLOW, 401, "Airflow: refused the login or the read", 1),
        (ASK_AIRFLOW, 500, "Airflow: answered with status 500", 1),
        (ASK_AIRFLOW, 302, "Airflow: answered with status 302", 1),
        (ASK_AIRFLOW, PLANTED, "Airflow: the answer is not JSON", 1),
        (ASK_AIRFLOW, "{}", "Airflow: the answer to the login has an unknown form", 1),
        (ASK_AIRFLOW, httpx2.ConnectError(DOWN), "Airflow: does not answer", 1),
        (ASK_AIRFLOW, httpx2.InvalidURL(DOWN), "Airflow: does not answer", 1),
        (ASK_LIST, f"<html><p>{PLANTED}</p></html>", "MinIO: the answer has an unknown form", 1),
        (ASK_LIST, f"<html>{PLANTED}", "MinIO: returned an error", 3),
        (ASK_MINIO, (403, "AccessDenied"), "MinIO: refused the login or the read", 1),
        (ASK_MINIO, (404, "NoSuchBucket"), "MinIO: has no such bucket", 1),
        (ASK_TASKS, (404, "NoSuchBucket"), "MinIO: has no such bucket", 3),  # After Airflow's two.
        (ASK_MINIO, ValueError(DOWN), "MinIO: returned an error", 1),
        (ASK_MINIO, (500, "InternalError"), "MinIO: returned an error", 3),
        (ASK_MINIO, EndpointConnectionError(endpoint_url=DOWN), "MinIO: does not answer", 3),
    ],
)
def test_a_source_that_cannot_be_read_is_an_error_without_its_text(
    platform: Platform, monkeypatch, ask, failure, message: str, requests: int
) -> None:
    monkeypatch.setattr("time.sleep", lambda _: None)
    setattr(platform, "airflow_fails" if ask is ASK_AIRFLOW else "minio_fails", failure)
    with pytest.raises(SourceError) as error:
        ask(Collectors(platform.live(gate())))
    assert str(error.value) == message
    assert error.value.__cause__ is error.value.__context__ is None
    assert len(platform.requests) == requests


def test_a_log_that_breaks_off_is_an_error_and_not_a_short_log(platform: Platform) -> None:
    name = f"{DBT_LOG}/attempt=1.log"
    whole = platform.objects[name]

    class Short(bytes):
        def __len__(self) -> int:
            return len(whole) + 10

    platform.objects[name] = Short(whole)
    with pytest.raises(SourceError, match="MinIO: does not answer"):
        Collectors(platform.live(gate())).read_log(DBT)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"state": PLANTED}, "Airflow's answer: state: Input should be"),
        ({"dag_run_id": None}, "Airflow's answer: run_id: Input should be"),
    ],
)
def test_an_answer_in_another_form_names_the_field(platform, change, error: str) -> None:
    platform.runs = [platform.runs[0] | change]
    with pytest.raises(FormatError, match=error) as raised:
        Collectors(platform.live(gate())).list_runs()
    assert PLANTED not in str(raised.value)
    assert raised.value.__cause__ is raised.value.__context__ is None


def test_no_planted_field_and_no_password_comes_out(platform: Platform) -> None:
    assert PLANTED in json.dumps(platform.runs) and PLANTED in json.dumps(platform.attempts)
    assert "CANARY" not in repr(content(Collectors(platform.live(gate()))))
    for client in (AirflowApi, Buckets):
        with pytest.raises(ValueError, match="must not have a login in it") as error:
            client(gate(), f"http://viewer:{PASSWORD}@host", "viewer", PASSWORD)
        assert PASSWORD not in str(error.value)
    with pytest.raises(SourceError, match="MinIO: returned an error") as error:
        Buckets(gate(), "http://CANARY_host", "key", PASSWORD)
    assert error.value.__context__ is None


def test_a_long_log_without_line_breaks_and_with_odd_bytes(platform: Platform) -> None:
    name = f"{DBT_LOG}/attempt=1.log"
    platform.objects[name] = b"x" * 5_000_000 + b"\nERROR \xff\xfe odd\r\nlast"
    lines = Buckets.lines(platform.live(gate())._buckets, name)
    assert [len(line) for line in lines] == [1 << 20, len("ERROR xx odd\r"), 4]
    result = Collectors(platform.live(gate())).read_log(DBT)
    assert [line.text for line in result.lines[1:]] == ["ERROR \ufffd\ufffd odd", "last"]


def test_every_request_was_allowed_by_the_gate_first(platform: Platform) -> None:
    asked: list[str] = []

    class Watched(Gate):
        def check(self, source: Source, name: str) -> str:
            allowed = super().check(source, name)
            asked.append(f"{'airflow' if source is Source.AIRFLOW else 'buckets'}:{allowed}")
            return allowed

    content(Collectors(platform.live(gate(kind=Watched))))
    sent = [request.split(" ", 1)[1] for request in platform.requests]
    assert sent.pop(0) == "airflow:auth/token"
    assert set(sent) == set(asked)


@pytest.mark.parametrize(
    "ask",
    [
        lambda c: c.list_runs(dag_id="../variables?x="),
        lambda c: c.list_runs(dag_id=".."),
        lambda c: c.run_states("~", RUN),
        lambda c: c.run_states(TRANSFORM, "~"),
        lambda c: c.run_states("a/dagRuns/b/taskInstances/c", RUN),
        lambda c: c.service_logs("other"),
        lambda c: c.service_logs(".."),
        lambda c: c.read_log(DBT.model_copy(update={"task_id": "c/../../../../x"})),
    ],
)
def test_a_name_from_a_model_or_a_log_does_not_leave_the_allowlist(platform, ask) -> None:
    with pytest.raises(Refused):
        ask(Collectors(platform.live(gate())))
    assert platform.requests == []
    try:
        ask(Collectors(platform.live(gate(kind=GateOff))))
    except (SourceError, FormatError):
        pass
    assert len(platform.requests) > 0  # Without the gate it is asked for.


def test_the_clients_have_no_way_to_write() -> None:
    def public(kind: type) -> set[str]:
        return {name for name in vars(kind) if not name.startswith("_")}

    assert public(Buckets) == {"has", "names", "lines"}
    assert public(AirflowApi) == {"runs", "tasks"}


@pytest.mark.parametrize("value", VALUES)
def test_a_value_in_a_live_log_or_a_run_id_does_not_come_out(platform: Platform, value) -> None:
    text = f"KeyError: '{value}'"
    failure = f"event=step_failed error_type=x message={json.dumps(text)}"
    lines = [json.dumps({"event": line, "timestamp": START}) for line in (text, failure)]
    for name in [*platform.objects, f"{START}/20261221T10.log"]:
        platform.objects[name] = "\n".join([text, *lines]).encode()
    platform.runs.append(platform.runs[0] | {"dag_run_id": f"manual__{VALUES[-1]}"})
    found = content(Collectors(platform.live(gate())))
    assert len(found["runs"]) == 2 and f"log {TRANSFORM}" in " ".join(found)
    assert "[removed:" in repr(found["stream"]) and repr(found).count("[removed:") > 5
    assert value not in repr(found) and VALUES[-1] not in repr(found)
    assert value in repr(content(Collectors(platform.live(gate()), clean=str)))
