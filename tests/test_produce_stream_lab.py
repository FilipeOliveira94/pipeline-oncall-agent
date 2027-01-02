"""What the stream failures send to the stack, against a Docker that only answers questions."""

import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from evals.produce import stack as module
from evals.produce.stack import Stack, StackError
from evals.produce.stream_lab import CLIENTS, KAFKA, STREAM, TOPICS, Report, StreamLab
from evals.recorder.checks import script_texts
from evals.settings import TELLING
from tests.stream_standin import FakeStreamLab
from tests.test_produce_lab import CALLS as BATCH_CALLS
from tests.test_produce_lab import methods, signatures
from tests.test_produce_stack import MARKER, REAL, WRONG, Docker, container, spoil

SERVICES = (KAFKA, STREAM, "bioguardia-telemetry", "postgres", "minio", *CLIENTS)
READINGS = TOPICS[0]
OFFSETS = "".join(f"{topic}:0:12\n{topic}:1:0\n" for topic in TOPICS).encode()
CONFIGS = "".join(
    f"Dynamic configs for topic {topic} are:\n"
    "  compression.type=producer sensitive=false synonyms={}\n"
    "  retention.ms=7200000 sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:retention.ms=7200000}\n"
    "  segment.ms=600000 sensitive=false synonyms={}\n"
    for topic in (*TOPICS, "odp.cdc.message")
).encode()
RUN = [{"run_id": "a_run", "state": "failed", "began": "2027-01-01T10:00:00+00:00"}]
# Every question and change, and an answer that the container could give.
CALLS: dict[str, tuple[Callable[[StreamLab], Any], bytes]] = {
    "kill": (lambda lab: lab.kill(STREAM), b""),
    "start_unhealthy": (lambda lab: lab.start_unhealthy(STREAM), b""),
    "exit_code": (lambda lab: lab.exit_code(STREAM), b""),
    "running": (lambda lab: lab.running(), b""),
    "any_unfinished": (lambda lab: lab.any_unfinished(), b"[]"),
    "last_progress": (lambda lab: lab.last_progress(), b'"2027-01-01T10:00:00+00:00"'),
    "failure": (lambda lab: lab.failure(), b'["2027-01-01T10:00:00.000Z", "postgres_login"]'),
    "report": (lambda lab: lab.report(), b"[]"),
    "first_offsets": (lambda lab: lab.first_offsets(), OFFSETS),
    "saved_offsets": (lambda lab: lab.saved_offsets(), json.dumps(json.dumps({"a:0": 1})).encode()),
    "retention": (lambda lab: lab.retention(), CONFIGS),
    "set_retention": (lambda lab: lab.set_retention({READINGS: [7654321, 1234567]}), b""),
    "drain": (lambda lab: lab.drain(), b""),
    "clients_log_in": (lambda lab: lab.clients_log_in(), b'"1"'),
    "sessions": (lambda lab: lab.sessions(STREAM), b'[{"n": 2}]'),
    "close_sessions": (lambda lab: lab.close_sessions(STREAM), b"[]"),
    "rotate_database": (lambda lab: lab.rotate_database(), b"[]"),
    "hand_out_database": (lambda lab: lab.hand_out_database(), b"[]"),
}


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    (tmp_path / "stack").mkdir()
    (tmp_path / "stack/settings.env").write_text(f"POSTGRES_PASSWORD={MARKER}\nOTHER=kept\n")
    return tmp_path / "stack"


@pytest.fixture
def docker(folder: Path) -> Docker:
    made = Docker(folder)
    made.containers = {service: container(service, folder) for service in SERVICES}
    for number, one in enumerate(made.containers.values()):
        one["NetworkSettings"] = {"Networks": {"net": {"IPAddress": f"10.0.0.{number}"}}}
        one["State"] = {
            **{"Running": True, "Restarting": False, "ExitCode": 0, "StartedAt": "09:00"},
            **{"FinishedAt": "", "Health": {"Status": "healthy"}},
        }
    return made


@pytest.fixture
def lab(docker: Docker, folder: Path) -> StreamLab:
    return StreamLab(Stack(docker, folder))


def test_the_stand_in_has_the_questions_and_changes_of_the_stream() -> None:
    assert methods(StreamLab) == {*CALLS, *BATCH_CALLS} <= methods(FakeStreamLab)
    for name in CALLS:
        real, fake = signatures(StreamLab, FakeStreamLab, name)
        assert real == fake, name


@pytest.mark.parametrize("how", [*REAL, *WRONG])
def test_nothing_is_done_in_a_stack_that_is_not_ours(
    docker: Docker, folder: Path, lab: StreamLab, how: str
) -> None:
    for service in SERVICES:
        spoil(docker, how, service)
    before = (folder / "settings.env").read_text()
    for name, (call, _) in CALLS.items():
        if name == "running" and how in REAL:
            assert call(lab) == {}  # Another project's containers are not even found.
            continue
        with pytest.raises(StackError):
            call(lab)
        assert docker.acted == [], name
    with pytest.raises(StackError):
        Stack(docker, folder).start_stream(424242)
    assert docker.acted == []
    assert (folder / "settings.env").read_text() == before


@pytest.mark.parametrize("name", CALLS)
def test_what_is_sent_is_neutral_and_no_setting_is_in_an_argument(
    docker: Docker, lab: StreamLab, folder: Path, name: str
) -> None:
    call, docker.answer = CALLS[name]
    call(lab)
    arguments = " ".join(word for command in docker.acted for word in command[1:])
    sent = b" ".join(docker.stdin).decode()
    assert not TELLING.search(arguments.replace(str(folder), ""))
    assert not TELLING.search(sent)
    password = re.search("POSTGRES_PASSWORD=(.+)", (folder / "settings.env").read_text())
    assert password
    for secret in (password[1], MARKER, "7654321", "1234567", "10.0.0."):
        assert secret not in arguments
    docker.fails = True
    if docker.acted:
        with pytest.raises(StackError) as caught:
            call(lab)
        assert MARKER not in str(caught.value)


# --- Services ------------------------------------------------------------------------


def test_a_service_that_waits_to_start_again_is_stopped_too(docker: Docker, lab: StreamLab) -> None:
    docker.containers[STREAM]["State"] |= {"Running": False, "Restarting": True}
    lab.stop(STREAM)
    lab.kill(STREAM)
    assert docker.acted == [
        ("docker", "container", "stop", STREAM),
        ("docker", "container", "kill", "--signal", "KILL", STREAM),
    ]


def test_a_start_that_cannot_get_healthy_does_not_wait(
    docker: Docker, lab: StreamLab, monkeypatch: pytest.MonkeyPatch
) -> None:
    docker.containers[STREAM]["State"]["Health"]["Status"] = "starting"
    monkeypatch.setattr(module.time, "sleep", lambda seconds: pytest.fail("it waited"))
    lab.start_unhealthy(STREAM)
    assert docker.acted == [("docker", "container", "start", STREAM)]


def test_what_runs_is_known_by_container_and_start(docker: Docker, lab: StreamLab) -> None:
    docker.containers[KAFKA]["State"] |= {"Running": False, "ExitCode": 143}
    docker.containers[STREAM]["State"] |= {"Running": False, "Restarting": True}
    assert lab.running() == {name: [name, "09:00"] for name in SERVICES if name != KAFKA}
    assert (lab.exit_code(KAFKA), lab.exit_code(STREAM)) == (143, None)


def test_the_stream_starts_with_a_seed_that_is_in_no_argument(docker: Docker, folder: Path) -> None:
    Stack(docker, folder).start_stream(424242)
    first, second, up = docker.acted
    assert first[1:4] == second[1:4] == ("exec", "-i", "airflow-scheduler")
    assert "ensure-catalog" in first
    assert second[-1].startswith("umask 0002; ") and "/opt/odp/spark/warm_ivy.sh" in second[-1]
    assert up[-3:] == (KAFKA, "bioguardia-telemetry", STREAM)
    assert not any("424242" in word for command in docker.acted for word in command)
    sent = docker.environments[docker.commands.index(up)]
    assert sent["ODP_BIOGUARDIA_SEED"] == "424242"
    Stack(docker, folder).generate(424242, "2026-12-01", "2026-12-02")
    assert sent == docker.environments[-1]  # The same world as the one of the drops.


def test_a_folder_that_cannot_be_removed_is_said_without_its_files(
    docker: Docker, folder: Path
) -> None:
    (folder / "inner").mkdir()
    (folder / "inner/a_file").touch()
    (folder / "inner").chmod(0o500)
    with pytest.raises(StackError, match="the stack is gone, but") as caught:
        Stack(docker, folder).down()
    (folder / "inner").chmod(0o700)
    assert "a_file" not in str(caught.value)


def test_the_drain_starts_nothing_else(docker: Docker, lab: StreamLab) -> None:
    lab.drain()
    (command,) = docker.acted
    assert "--no-deps" in command
    assert command[-3:] == (STREAM, "drain", "--allow-data-loss")
    assert knows_every_service(command)


def knows_every_service(command: tuple[str, ...]) -> bool:
    """Compose refuses the stream alone: Kafka, which it depends on, is in another profile."""
    return "--profile *" in " ".join(command).partition(" --no-deps")[0]


def test_no_sql_that_the_platform_has_too_is_a_sentence_of_ours() -> None:
    """The recorder refuses a log with a sentence of these scripts."""
    found = script_texts()
    assert "the stream is not reading" in found
    assert not any("kafka_partition" in one for one in found)


# --- The database's password ---------------------------------------------------------


def test_only_the_clients_named_get_the_new_password(
    docker: Docker, lab: StreamLab, folder: Path
) -> None:
    docker.answer = b"[]"
    lab.rotate_database()
    lines = (folder / "settings.env").read_text().splitlines()
    password = lines[0].removeprefix("POSTGRES_PASSWORD=")
    assert (len(password) >= 40, lines[1]) == (True, "OTHER=kept")
    assert (folder / "settings.env").stat().st_mode & 0o777 == 0o600
    alter, up = docker.acted
    assert alter[:4] == ("docker", "exec", "-i", "postgres")
    assert f"PASSWORD '{password}'".encode() in docker.stdin[docker.commands.index(alter)]
    assert up[-len(CLIENTS) :] == CLIENTS
    assert {"--no-deps", "--no-build"} <= set(up)
    assert STREAM not in up and "postgres" not in up

    docker.commands.clear()
    lab.hand_out_database()
    assert (folder / "settings.env").read_text().splitlines() == lines  # The same one.
    assert docker.acted[-1][-1] == STREAM
    assert all("--no-deps" in command for command in docker.acted[1:])
    assert knows_every_service(docker.acted[-1])
    assert not any("postgres" in command for command in docker.acted[1:])


def test_sessions_are_the_ones_of_the_service(docker: Docker, lab: StreamLab) -> None:
    docker.answer = b'[{"n": 2}]'
    assert lab.sessions(STREAM) == 2
    assert b"10.0.0.1'" in docker.stdin[-1]
    lab.close_sessions(STREAM)
    assert b"pg_terminate_backend" in docker.stdin[-1]
    assert b"10.0.0.1'" in docker.stdin[-1]
    # Between two starts it has no address, and so no session.
    docker.containers[STREAM]["NetworkSettings"]["Networks"]["net"]["IPAddress"] = ""
    docker.commands.clear()
    assert lab.sessions(STREAM) == 0
    assert docker.acted == []


def test_a_refused_client_is_told_from_another_failure(docker: Docker, lab: StreamLab) -> None:
    for answer, result in ((b'"1"', True), (b'["postgres_login"]', False)):
        docker.answer = answer
        assert lab.clients_log_in() is result
    docker.answer = b'["postgres_unavailable"]'
    with pytest.raises(StackError, match="does not answer"):
        lab.clients_log_in()


# --- What the stream and its hourly check say ----------------------------------------


def test_the_offsets_and_the_retention_are_read_per_topic(docker: Docker, lab: StreamLab) -> None:
    docker.answer = OFFSETS
    found = lab.first_offsets()
    assert (len(found), found[f"{READINGS}:0"], found[f"{READINGS}:1"]) == (8, 12, 0)
    docker.answer = CONFIGS
    assert lab.retention() == {topic: [7200000, 600000] for topic in TOPICS}
    lab.set_retention({READINGS: [5, 6]})
    assert docker.stdin[-1] == f"{READINGS} 5 6\n".encode()
    docker.answer = b""
    with pytest.raises(StackError, match="topics"):
        lab.retention()
    with pytest.raises(StackError, match="topics"):
        lab.first_offsets()


def test_the_newest_report_has_its_error_and_whether_it_was_stored(
    docker: Docker, lab: StreamLab, monkeypatch: pytest.MonkeyPatch
) -> None:
    line = b"[a] event=step_failed step=landing-report error_type=stream_stale message=x"
    monkeypatch.setattr(lab._logs, "read", lambda prefix: {"attempt=1.log": line})
    rows = iter((RUN, [{"task_id": "landing_report", "s": "failed", "t": 1, "q": "", "e": ""}]))
    monkeypatch.setattr(
        lab, "_rows", lambda database, select, first="": next(rows, [{"stored": True}])
    )
    began = "2027-01-01T10:00:00+00:00"
    assert lab.report() == Report("a_run", "failed", began, 1, "stream_stale", True)


@pytest.mark.parametrize("answer", [b"null", b'["2027-01-01T10:00:00.000Z", "a"]'])
def test_no_failure_and_no_progress_are_answers(
    docker: Docker, lab: StreamLab, answer: bytes
) -> None:
    docker.answer = answer
    assert lab.failure() == (None if answer == b"null" else ("2027-01-01T10:00:00.000Z", "a"))
