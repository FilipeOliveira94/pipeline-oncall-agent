"""The live backend, against stand-ins for Airflow, MinIO, PostgreSQL and Trino."""

import datetime as dt
import json
import random
import re
import shutil
import socket
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from urllib.parse import quote

import httpx2
import psycopg
import pytest
from botocore.exceptions import EndpointConnectionError
from database_standin import TrinoStandin, failed
from gate_off import GateOff
from platform_standin import AIRFLOW, OPEN, PASSWORD, PLANTED, Platform, finding, lineage_objects
from pydantic import TypeAdapter
from test_collectors_state import KINDS, ask_all
from test_redact import VALUES

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.errors import SourceError
from pipeline_oncall_agent.collectors.items import Limits, LogResult, Result, Row
from pipeline_oncall_agent.collectors.live import LINEAGE, MANIFEST
from pipeline_oncall_agent.collectors.postgres import Postgres
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.collectors.tables import TABLES, in_order
from pipeline_oncall_agent.collectors.trino import Trino
from pipeline_oncall_agent.evidence import ServiceSource, StepRun, TaskSource
from pipeline_oncall_agent.gate import FINDING_TABLES, RUN_TABLES, Gate, Refused, Source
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
    for name, result in state(collectors).items():
        notes = [note.replace("the recording has", "MinIO has") for note in result.left_out]
        found[name] = [item.fields for item in result.items], notes, bool(result.missing)
    return found


def state(collectors: Collectors) -> dict[str, Result]:
    return {
        **ask_all(collectors),
        "steps of a run": collectors.step_runs(run_id=RUN, status="failed"),
        "dataset": collectors.dataset_runs(layer="silver", dataset="patrols"),
        "before": collectors.stream_offsets(
            "readings", dt.datetime(2026, 12, 20, 6, tzinfo=dt.UTC)
        ),
        "no table": collectors.lineage("a.b", "upstream"),
        "upstream": collectors.lineage(OPEN, "upstream"),
        "no finding": collectors.finding_counts("a.b"),
    }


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
    for client in (AirflowApi, Buckets, Postgres, Trino):
        with pytest.raises(ValueError, match="must not have a login in it") as error:
            client(gate(), f"http://viewer:{PASSWORD}@host", "viewer", PASSWORD)
        assert PASSWORD not in str(error.value)
    with pytest.raises(SourceError, match="refused the login or does not answer") as error:
        Postgres(gate(), "127.0.0.1:1/odp", "viewer", PASSWORD).rows(
            TABLES["step_runs"], {}, None, 1
        )
    assert error.value.__context__ is None  # The real psycopg, and nothing listens there.
    for address, user in (("/odp", "viewer"), ("host:1", "viewer"), ("host:1/odp", "")):
        with pytest.raises(ValueError, match="PostgreSQL needs"):
            Postgres(gate(), address, user, PASSWORD)
    with pytest.raises(ValueError, match="must start with https://"):
        Trino(gate(), "http://trino.test:8080", "viewer", PASSWORD)
    with pytest.raises(SourceError, match="MinIO: returned an error") as error:
        Buckets(gate(), "http://CANARY_host", "key", PASSWORD)
    assert error.value.__context__ is None


def test_a_long_log_without_line_breaks_and_with_odd_bytes(platform: Platform) -> None:
    name = f"{DBT_LOG}/attempt=1.log"
    platform.objects[name] = b"x" * 5_000_000 + b"\nERROR \xff\xfe odd\r\nlast"
    lines = Buckets.lines(platform.live(gate())._buckets, name)
    assert [len(line) for line in lines] == [(1 << 22) + 1, len("ERROR xx odd\r"), 4]
    result = Collectors(platform.live(gate())).read_log(DBT)
    assert [line.text for line in result.lines[1:]] == ["ERROR \ufffd\ufffd odd", "last"]


FILL = "a " * 60_000
SPACE = f"got ' ZEBRA {FILL}' end"
QUOTES = f'got \\" ZEBRA \\\\\\"x\\\\\\" {FILL}\\" end'
MARKERS = "'ZEBRA b' " * 9_999


@pytest.mark.parametrize(
    ("long", "size"),
    [
        (SPACE, len(SPACE)),
        (QUOTES, len(QUOTES)),
        (json.dumps({"event": SPACE}), len(SPACE)),
        (MARKERS, len(MARKERS.rstrip())),  # Too long only when it is clean.
        # The reader of the bucket cuts these. Without its control characters the first is short.
        ("got ' ZEBRA " + "\x01" * (5 << 20) + "' end", "more than 1,048,576"),
        ("got ' ZEBRA " + "\U0001f600" * (1 << 20) + "' end", "more than 1,048,576"),
    ],
    ids=["space", "quotes", "record", "markers", "control", "letters"],
)
def test_a_line_that_is_too_long_shows_only_its_length(
    platform: Platform, tmp_path: Path, long: str, size: int | str
) -> None:
    raw = "\n".join(["start", "before", long, "after", "ERROR last"])
    platform.objects[f"{DBT_LOG}/attempt=1.log"] = raw.encode()
    live = Collectors(platform.live(gate()))
    lines = [line.text for line in live.log_lines(DBT)]
    size = size if isinstance(size, str) else f"{size:,}"
    note = f"[a line of {size} characters is not shown]"
    assert lines == ["start", "before", note, "after", "ERROR last"]

    shutil.copytree(FIXTURES / "incidents", tmp_path / "incidents")
    file = tmp_path / "incidents" / "INC-0001" / "evidence" / "logs" / "dbt_build-1.log"
    for text in (raw, "\n".join(lines)):  # The same log, and the recording of it.
        file.write_text(text)
        replay = Collectors(Recorded(Gate(tmp_path, "INC-0001")))
        assert [line.text for line in replay.log_lines(DBT)] == lines
        for search in (None, "ZEBRA", "characters"):
            shown = log_content(live.read_log(DBT, search))
            assert log_content(replay.read_log(DBT, search)) == shown
            assert [text for _, text in shown["lines"]] == lines
            assert shown["matches"] == []
            assert shown["left_out"] == (
                "1 lines are too long to show, and a search does not look into them",
            )


def test_every_request_was_allowed_by_the_gate_first(platform: Platform) -> None:
    asked: list[str] = []

    class Watched(Gate):
        def check(self, source: Source, name: str) -> str:
            allowed = super().check(source, name)
            asked.append(f"{source.name.lower()}:{allowed}")
            return allowed

    content(Collectors(platform.live(gate(kind=Watched))))
    sent = [request.split(" ", 1)[1] for request in platform.requests]
    assert sent.pop(0) == "airflow:auth/token"
    for statement, _ in platform.postgres.statements + platform.trino.statements:
        sent += [f"tables:{name}" for name in re.findall(r"(?:from|join) (\S+)", statement)]
    assert set(sent) == set(asked)
    assert {name for name in asked if "tables:" in name} == {
        f"tables:{name}" for name in (*RUN_TABLES, *FINDING_TABLES)
    }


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

    assert public(Buckets) == {"has", "names", "lines", "text"}
    assert public(AirflowApi) == {"runs", "tasks"}
    assert public(Postgres) == {"rows"}
    assert public(Trino) == {"finding_counts"}


@pytest.mark.parametrize("value", VALUES)
def test_a_value_in_a_live_log_or_a_run_id_does_not_come_out(platform: Platform, value) -> None:
    text = f"KeyError: '{value}'"
    failure = f"event=step_failed error_type=x message={json.dumps(text)}"
    lines = [json.dumps({"event": line, "timestamp": START}) for line in (text, failure)]
    logs = [name for name in platform.objects if name != MANIFEST and LINEAGE not in name]
    [event] = gate().evidence().lineage
    by_hand = event.model_copy(update={"run_id": "manual__maria.s@mail.example"})
    platform.objects |= lineage_objects([by_hand, event.model_copy(update={"step": "later"})])
    for name in [*logs, f"{START}/20261221T10.log"]:
        platform.objects[name] = "\n".join([text, *lines]).encode()
    platform.runs.append(platform.runs[0] | {"dag_run_id": f"manual__{VALUES[-1]}"})
    step = dict(gate().evidence().step_runs[0]) | {"error_message": text}
    platform.fill("step_runs", [step, step | {"run_label": f"manual__{VALUES[-1]}"}])
    found = content(Collectors(platform.live(gate())))
    assert len(found["runs"]) == 2 and f"log {TRANSFORM}" in " ".join(found)
    assert "[removed:" in repr(found["step_runs"]) and len(found["step_runs"][0]) == 1
    assert "[removed:" in repr(found["stream"]) and repr(found).count("[removed:") > 5
    assert value not in repr(found) and VALUES[-1] not in repr(found)
    assert value in repr(content(Collectors(platform.live(gate()), clean=str)))
    # Nor does what the name of an event makes of it.
    asked = [Collectors(platform.live(gate()), clean=clean) for clean in (redact, str)]
    hand, plain = (repr(c.run_lineage(TRANSFORM, by_hand.run_id)) for c in asked)
    assert "maria.s_mail.example" not in hand and "maria.s_mail.example" in plain
    assert "1 records have a value in the id" in hand


# The run log, the stream, the manifest and the findings


@pytest.mark.parametrize("incident_id", ["INC-0001", "INC-0002"])
def test_the_recorder_gets_from_live_what_the_recording_has(incident_id: str) -> None:
    evidence = gate(incident_id).evidence()
    live = Collectors(Platform(evidence).live(gate(incident_id)))
    recorded = Collectors(Recorded(gate(incident_id)))
    for kind in KINDS:
        some = [record.fields for record in live.records(kind)]
        others = [record.fields for record in recorded.records(kind)]
        assert sorted(some, key=repr) == sorted(others, key=repr)
        assert len(some) == len(getattr(evidence, kind))


def test_ids_and_links_of_rows(platform: Platform, collectors: Collectors) -> None:
    results = ask_all(collectors)
    ids = {kind: (result.items[0].id, result.items[0].link) for kind, result in results.items()}
    start = "2026-12-20T05:41:01Z"
    key = f"run_label={quote(RUN, safe='')}&step=dbt-build&started_at={quote(start, safe='')}"
    assert ids["step_runs"] == (
        f"step_runs:{RUN}/dbt-build/{start}",
        f"postgresql://postgres.test:5432/odp/lakehouse_state.step_runs?{key}",
    )
    node = "source.open_data_platform.silver.bioguardia_ops__patrols"
    assert ids["manifest_nodes"] == (f"manifest_nodes:{node}", f"s3://{MANIFEST}#{node}")
    counted = f"{OPEN}/contract_violation/patrol_id_missing/bioguardia_ops.patrol_track_points/-"
    assert ids["finding_counts"] == (
        f"finding_counts:{counted}",
        f"{TrinoStandin.address}/iceberg_readonly/{counted}",
    )
    for result in results.values():
        assert len({item.id for item in result.items}) == len(result.items) > 0
        assert not [note for note in result.left_out if "may not be shown" in note]
        for item in result.items:
            TypeAdapter(EvidenceId).validate_python(item.id)


@pytest.mark.parametrize("kind", TABLES)
def test_the_database_gives_the_order_of_a_recording(platform: Platform, kind: str) -> None:
    draw, table = random.Random(kind), TABLES[kind]  # noqa: S311
    first = dict(getattr(gate().evidence(), kind)[0])
    choices = {
        name: ["b", "a", "B", "é", "_"]
        if isinstance(first[name], str)
        else [first[name] + dt.timedelta(minutes=n) for n in range(4)]
        if isinstance(first[name], dt.datetime)
        else [0, 1, 2, 10]
        for name in {*table.key, *table.series, table.time} - {"layer"}
    }
    choices |= {"status": ["ran", "failed"]} if table.failed_first else {}
    live = platform.live(gate())
    for _ in range(40):
        rows = [
            first | {name: draw.choice(some) for name, some in choices.items()}
            for _ in range(draw.randint(1, 30))
        ]
        rows = list({tuple(row[name] for name in table.key): row for row in rows}.values())
        platform.fill(kind, rows)
        text = next(name for name in table.key if isinstance(first[name], str))
        where = draw.choice([{}, {text: ("a", "B")}])
        before = draw.choice([None, first[table.time] + dt.timedelta(minutes=2)])
        most = draw.choice([None, 1, 5])
        found = live.rows(kind, where, before, most)
        here = [
            Row("/".join(str(row[name]) for name in table.key), "", table.model(**row))
            for row in rows
            if (before is None or row[table.time] < before)
            and all(row[name] in some for name, some in where.items())
        ]
        assert found.total == (len(here) if found.items else 0)
        assert [row.data for row in found.items] == [row.data for row in in_order(table, here)][
            :most
        ]


def test_a_table_that_is_not_there_is_not_an_empty_one(platform: Platform) -> None:
    collectors = Collectors(platform.live(gate()))
    assert collectors.absent_tables() == ()
    for kind in TABLES:
        platform.fill(kind, [])
    platform.trino.fill(OPEN, finding(OPEN), [])
    empty = ask_all(collectors)
    assert empty["step_runs"].missing == "PostgreSQL has no such row"
    assert empty["finding_counts"].missing == "no finding in the tables of the last Gold build"
    platform.trino.drop(OPEN)
    assert collectors.finding_counts().left_out == (f"finding tables that are not there: {OPEN}",)
    platform.postgres.drop(RUN_TABLES[0])
    assert collectors.absent_tables() == (RUN_TABLES[0], OPEN)
    for name in FINDING_TABLES:
        platform.trino.drop(name)
    assert collectors.step_runs().missing == "the platform has no such table yet"
    assert collectors.finding_counts().missing == "the platform has no finding table yet"
    del platform.objects[MANIFEST]
    missing = collectors.lineage("a.b", "upstream").missing
    assert "MinIO has no manifest of a Gold build" in missing
    for kind in ("step_runs", "finding_counts", "manifest_nodes"):
        with pytest.raises(LookupError):
            list(collectors.records(kind))


def test_findings_are_counted_and_an_odd_text_stays_behind(platform: Platform) -> None:
    daily, stream = FINDING_TABLES[2:4]
    code = {"reason": "a_code", "source_dataset": "a.b"}
    odd = [{"reason": f"{key} is late"} for key in ("STF-0000123", "STF-0000124")]
    odd += [{"source_dataset": "Maria Silva"}, {"reason": None}]
    rows = [finding(daily, check_name="c", **(code | more)) for more in ({}, {}, *odd)]
    platform.trino.fill(daily, finding(daily), rows)
    platform.trino.fill(stream, finding(stream), [finding(stream, check_name="d", **code)])
    result = Collectors(platform.live(gate())).finding_counts()
    fields = ("check", "reason", "table", "date", "count")
    assert [tuple(item.fields[name] for name in fields) for item in result.items] == [
        ("contract_violation", "patrol_id_missing", "bioguardia_ops.patrol_track_points", None, 3),
        ("c", "a_code", "a.b", "2026-12-19", 2),
        ("c", "a_code", "not_a_code", "2026-12-19", 1),
        ("c", "not_a_code", "a.b", "2026-12-19", 3),
        ("d", "a_code", "a.b", "2026-12-18", 1),
    ]
    assert result.left_out == ("the text of 4 findings that is not a plain code",)
    assert not re.search(r"STF|Maria|CANARY", repr(result))
    asked = " ".join(statement for statement, _ in platform.trino.statements)
    assert not re.search(r"business_key|detail|field|finding_id|\*(?!\))", asked)


def _stream_counts(platform: Platform, *changes: dict[str, str]) -> Result:
    """The stream table alone has one row for each change."""
    stream = "bioguardia_reconciliation.fct_bioguardia_stream_findings"
    base = {"check_name": "r2_stream", "reason": "not_streamed"}
    rows = [finding(stream, **(base | change)) for change in changes]
    platform.trino.fill(stream, finding(stream), rows)
    return Collectors(platform.live(gate())).finding_counts("bioguardia_telemetry")


def test_a_finding_about_the_whole_stream_keeps_its_text(platform: Platform) -> None:
    whole = {"source_dataset": "bioguardia_telemetry"}
    result = _stream_counts(platform, whole, whole, whole | {"utc_date": "2026-12-17"})
    fields = ("check", "reason", "table", "date", "count")
    assert [tuple(item.fields[name] for name in fields) for item in result.items] == [
        ("r2_stream", "not_streamed", "bioguardia_telemetry", "2026-12-18", 2),
        ("r2_stream", "not_streamed", "bioguardia_telemetry", "2026-12-17", 1),
    ]
    assert result.left_out == ()


def test_another_text_without_a_schema_stays_behind(platform: Platform) -> None:
    odd = ("bioguardia_ops", "bioguardia_telemetry_x", "x_bioguardia_telemetry", "gateway")
    changes = [{"source_dataset": text} for text in (*odd, "bioguardia_telemetry\n", "STF-0000123")]
    result = _stream_counts(platform, *changes)
    # A finding without a table's name can be of any table, so it is only counted in the note.
    assert result.items == ()
    assert result.left_out == ("the text of 6 findings that is not a plain code",)


def test_a_text_of_a_model_is_a_parameter_and_never_a_part_of_a_statement(platform) -> None:
    collectors = Collectors(platform.live(gate()))
    odd = "x' or 1=1; drop table lakehouse_state.step_runs --"
    for result in (
        collectors.step_runs(run_id=odd),
        collectors.dataset_runs(dataset=odd),
        collectors.missing_dates(source_id=odd),
        collectors.stream_landing(dataset=odd),
        collectors.finding_counts(table=odd),
        collectors.lineage(odd, "upstream"),
    ):
        assert result.items == () and result.missing and "drop" not in repr(result)
    statements = platform.postgres.statements
    assert sum(odd in values for _, values in statements) == 4
    assert "drop" not in repr(
        [statement for statement, _ in statements + platform.trino.statements]
    )
    assert collectors.step_runs().items


def test_a_forbidden_table_is_not_asked_for(platform: Platform) -> None:
    hidden = "lakehouse_state.planted_defects"  # A made-up name.
    platform.postgres.fill(hidden, [*StepRun.model_fields], [dict(gate().evidence().step_runs[0])])
    platform.trino.fill("bioguardia_shared.other", finding(OPEN), [finding(OPEN)])
    table = replace(TABLES["step_runs"], name=hidden)
    live, off = platform.live(gate()), platform.live(gate(kind=GateOff))
    for ask in (
        lambda source: source._postgres.rows(table, {}, None, None),
        lambda source: source._trino.finding_counts("bioguardia_shared.other"),
        lambda source: source._buckets.text("odp-dbt-artifacts/latest/semantic_manifest.json"),
    ):
        with pytest.raises(Refused):
            ask(live)
    assert platform.postgres.statements == platform.trino.statements == platform.requests == []
    assert off._postgres.rows(table, {}, None, None)[0] == 1
    assert off._trino.finding_counts("bioguardia_shared.other")[0].count == 1


NEXT = {"stats": {"state": "RUNNING"}, "nextUri": f"{TrinoStandin.address}/v1/statement/x/1"}
FAR_AWAY = "https://trino.test:8443.example.org/v1/statement/x/1"


@pytest.mark.parametrize(
    ("answers", "message"),
    [
        ([401], "refused the login or the read"),
        ([302], "answered with status 302"),
        ([PLANTED], "the answer is not JSON"),
        (["[]"], "the answer has an unknown form"),
        ([httpx2.ConnectError(PLANTED)], "does not answer"),
        ([NEXT, httpx2.ReadTimeout(PLANTED)], "does not answer"),
        ([failed("PERMISSION_DENIED")], "refused the read"),
        ([NEXT | {"data": [[1, "a", "b", "a.b"]]}, failed("X")], "the statement failed"),
        ([{"data": [[1, "a", "b", "a.b"]]}], "the answer breaks off"),
        ([{"stats": {"state": "RUNNING"}}], "the answer breaks off"),
        ([{"stats": {"state": "FINISHED"}, "data": [[1, "a"]]}], "the answer has an unknown form"),
        ([NEXT | {"nextUri": FAR_AWAY}], "the next part of the answer is at another address"),
        ([503] * 2000, "takes too long"),
    ],
)
def test_trino_gives_every_part_or_an_error(platform, monkeypatch, answers, message: str) -> None:
    clock = iter(range(10_000))
    monkeypatch.setattr("time.monotonic", lambda: next(clock))
    monkeypatch.setattr("time.sleep", lambda _: None)
    platform.trino.first = answers
    with pytest.raises(SourceError) as error:
        Collectors(platform.live(gate())).finding_counts()
    assert str(error.value) == f"Trino: {message}"
    assert error.value.__cause__ is error.value.__context__ is None
    assert "example.org" not in repr(platform.trino.requests)


def test_trino_is_asked_again_when_it_is_busy_and_read_to_the_end(platform, monkeypatch) -> None:
    waited: list[float] = []
    monkeypatch.setattr("time.sleep", waited.append)
    rows = [finding(OPEN, issue_class=f"c{n}", reason="r", source_dataset="a.b") for n in range(7)]
    platform.trino.fill(OPEN, finding(OPEN), rows)
    platform.trino.first = [503, 429]
    counts = platform.live(gate())._trino.finding_counts(OPEN)
    assert sorted(one.check for one in counts) == [f"c{n}" for n in range(7)]
    assert waited == [0.1, 1.0]
    assert [request.split()[0] for request in platform.trino.requests] == ["POST"] * 3 + ["GET"] * 5


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (psycopg.OperationalError(PLANTED), "refused the login or does not answer"),
        (psycopg.errors.QueryCanceled(PLANTED), "stopped the read, which took too long"),
        (psycopg.errors.InsufficientPrivilege(PLANTED), "refused the read"),
        (psycopg.errors.UndefinedColumn(PLANTED), "returned an error"),
        (psycopg.DataError(PLANTED), "returned an error"),
    ],
)
def test_postgres_fails_without_its_text(platform: Platform, failure, message: str) -> None:
    platform.postgres.fails = failure
    with pytest.raises(SourceError) as error:
        Collectors(platform.live(gate())).step_runs()
    assert str(error.value) == f"PostgreSQL: {message}"
    assert error.value.__cause__ is error.value.__context__ is None


def test_the_password_goes_to_the_given_address_only(monkeypatch) -> None:
    with socket.create_server(("127.0.0.2", 0)) as other:
        other.settimeout(0.2)
        monkeypatch.setenv("PGHOSTADDR", "127.0.0.2")
        reader = Postgres(gate(), f"127.0.0.1:{other.getsockname()[1]}/odp", "viewer", PASSWORD)
        with pytest.raises(SourceError, match="does not answer"):
            reader.rows(TABLES["step_runs"], {}, None, 1)
        with pytest.raises(TimeoutError):
            other.accept()


def test_a_row_or_a_manifest_in_another_form_names_no_value(
    platform: Platform, monkeypatch
) -> None:
    collectors = Collectors(platform.live(gate()))
    step = dict(gate().evidence().step_runs[0])
    platform.fill("step_runs", [step | {"status": PLANTED}])
    with pytest.raises(FormatError, match="PostgreSQL's answer: status: ") as error:
        collectors.step_runs()
    assert PLANTED not in str(error.value) and error.value.__context__ is None
    # A time without a zone is not a moment.
    monkeypatch.setattr(platform.postgres, "zone", lambda time: time.replace(tzinfo=None))
    with pytest.raises(SourceError, match="PostgreSQL: the answer has an unknown form"):
        collectors.step_runs()
    platform.objects[MANIFEST] = PLANTED.encode()
    with pytest.raises(FormatError, match="^manifest.json: is not a dbt manifest$"):
        collectors.lineage("a.b", "upstream")
    monkeypatch.setattr("pipeline_oncall_agent.collectors.buckets._LARGEST_TEXT", 5)
    with pytest.raises(SourceError, match="too large"):
        collectors.lineage("a.b", "upstream")
