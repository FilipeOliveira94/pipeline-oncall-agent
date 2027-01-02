"""What the batch failures send to the stack, against a Docker that only answers questions."""

import inspect
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from evals.produce import stack as module
from evals.produce.lab import Lab, StatementEnded
from evals.produce.stack import PROJECT, Stack, StackError
from evals.settings import TELLING
from tests.lab_standin import CONTRACT, FILES, FakeLab
from tests.test_produce_stack import MARKER, REAL, WRONG, Docker, container, spoil

TABLE = "bronze.bioguardia_ops__planting_lots"
SERVICES = ("minio", "airflow-scheduler", "postgres", "trino")
# Every question and change of the lab, and an answer that the container could give.
CALLS: dict[str, tuple[Callable[[Lab], Any], Any]] = {
    "is_paused": (lambda lab: lab.is_paused("a_dag"), [{"is_paused": True}]),
    "unfinished": (lambda lab: lab.unfinished("a_dag"), [{"run_id": "a", "state": "queued"}]),
    "set_paused": (lambda lab: lab.set_paused("a_dag", True), [{"?column?": 1}]),
    "pause_during": (
        lambda lab: lab.pause_during("a_dag", "a_run", "a_task"),
        [{"state": "running", "held": True}],
    ),
    "tasks": (
        lambda lab: lab.tasks("a_dag", "a_run"),
        [{"task_id": "a", "s": "success", "t": 1, "q": "1", "e": "3"}],
    ),
    "run_state": (lambda lab: lab.run_state("a_dag", "a_run"), [{"state": "failed"}]),
    "runs_since": (lambda lab: lab.runs_since("a_dag", "2026-12-05"), [{"run_id": "a_run"}]),
    "log_is_saved": (lambda lab: lab.log_is_saved("a_dag", "a_run", "a_task"), []),
    "steps": (
        lambda lab: lab.steps("a_run"),
        [{"step": "bronze", "status": "ran", "error_type": None, "error_message": None}],
    ),
    "ran_since": (lambda lab: lab.ran_since("dbt-reconcile", "2026-12-05"), []),
    "good_builds": (lambda lab: lab.good_builds("a_schema", "a_mart"), [{"run_label": "a"}]),
    "expected_rows": (lambda lab: lab.expected_rows(TABLE), [{"rows": 5}]),
    "gold_waits": (lambda lab: lab.gold_waits(), []),
    "newest_execution": (lambda lab: lab.newest_execution(TABLE, "2026-12-05"), "2026-12-05-v1"),
    "count": (lambda lab: lab.count(TABLE, "2026-12-05-v1"), "5"),
    "remove_last": (lambda lab: lab.remove_last(TABLE, "2026-12-05-v1", 3), "3"),
    "repeat_first": (lambda lab: lab.repeat_first(TABLE, "2026-12-05-v1", 3), "3"),
    "repeated": (lambda lab: lab.repeated(TABLE, "2026-12-05-v1"), "3"),
    "snapshot": (lambda lab: lab.snapshot(TABLE), "12 11"),
    "roll_back": (lambda lab: lab.roll_back(TABLE, "11"), ""),
    "column_type": (lambda lab: lab.column_type(TABLE, "lot_id"), "varchar"),
    "contract_type": (
        lambda lab: lab.contract_type("bioguardia_ops", "planting_lots", "area_ha"),
        ["decimal", 8, 2],
    ),
    "failed_tests": (lambda lab: lab.failed_tests("a_run"), [["unique", ["a_schema.a_mart"]]]),
    "rows_of_sql": (lambda lab: lab.rows_of_sql("dbt/models/a/b.sql", b"select 1"), 5),
    "stop": (lambda lab: lab.stop("minio"), None),
    "start": (lambda lab: lab.start("minio"), None),
    "stopped_at": (lambda lab: lab.stopped_at("minio"), None),
    "logs_in": (lambda lab: lab.logs_in(), "1"),
    "rotate": (lambda lab: lab.rotate(), None),
    "hand_out_login": (lambda lab: lab.hand_out_login(), None),
}


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    for name, text in FILES.items():
        path = tmp_path / "stack/platform" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path / "stack"


@pytest.fixture
def docker(folder: Path) -> Docker:
    made = Docker(folder)
    made.containers = {service: container(service, folder) for service in SERVICES}
    for one in made.containers.values():
        one["State"] = {"Running": True, "FinishedAt": "", "Health": {"Status": "healthy"}}
    return made


def methods(kind: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(kind, callable) if not name.startswith("_")}


def test_the_stand_in_has_the_questions_and_changes_of_the_lab() -> None:
    assert methods(Lab) == set(CALLS) <= methods(FakeLab)
    for name in CALLS:
        real, fake = signatures(Lab, FakeLab, name)
        assert real == fake, name


def signatures(real: type, fake: type, name: str) -> list[list[str]]:
    return [list(inspect.signature(getattr(kind, name)).parameters) for kind in (real, fake)]


@pytest.mark.parametrize("how", [*REAL, *WRONG])
def test_nothing_is_done_in_a_stack_that_is_not_ours(
    docker: Docker, folder: Path, how: str
) -> None:
    for service in SERVICES:
        spoil(docker, how, service)
    lab = Lab(Stack(docker, folder))
    for name, (call, _) in CALLS.items():
        with pytest.raises(StackError):
            call(lab)
        assert docker.acted == [], name
    with pytest.raises(StackError):
        lab.files.write({CONTRACT: b""})
    assert (folder / "platform" / CONTRACT).read_text() == FILES[CONTRACT]


@pytest.mark.parametrize("name", CALLS)
def test_what_is_sent_is_neutral_and_a_statement_is_in_no_argument(
    docker: Docker, folder: Path, name: str
) -> None:
    call, answer = CALLS[name]
    docker.answer = b"[]\n" if name == "log_is_saved" else json.dumps(answer).encode()
    lab = Lab(Stack(docker, folder))
    call(lab)
    # Not the first word: the path of this repo's Python, which stays on the host.
    arguments = " ".join(word for command in docker.acted for word in command[1:])
    sent = b" ".join(docker.stdin).decode()
    assert not TELLING.search(arguments)
    assert not TELLING.search(sent)
    assert TELLING.search(f"{sent} injected")
    if sent.strip():
        assert not any(part in arguments for part in ("a_run", "planting_lots", "2026-12-05"))
    # A failing command repeats what the container printed: a row, a password.
    docker.fails = True
    if name != "stopped_at":
        with pytest.raises(StackError) as caught:
            call(lab)
        assert MARKER not in str(caught.value)


def test_a_refused_login_is_told_from_another_failure(docker: Docker, folder: Path) -> None:
    lab = Lab(Stack(docker, folder))
    for answer, result in (("1", True), (["trino_login"], False)):
        docker.answer = json.dumps(answer).encode()
        assert lab.logs_in() is result
    docker.answer = b'["trino_unavailable"]'
    with pytest.raises(StackError, match="does not answer"):
        lab.logs_in()
    for answer, kind in ((["a"], StackError), (["a", "from Trino"], StatementEnded)):
        docker.answer = json.dumps(answer).encode()
        with pytest.raises(StackError, match="statement failed") as caught:
            lab.count(TABLE)
        assert caught.type is kind


def test_a_resumed_dag_makes_no_new_run(docker: Docker, folder: Path) -> None:
    docker.answer = b"[1]"
    lab = Lab(Stack(docker, folder))
    for paused, sent in ((False, b"paused = False, is_draining = True"), (True, b"ing = False")):
        lab.set_paused("a_dag", paused)
        assert sent in docker.stdin[-1]
    docker.answer = b'[{"state": "running", "held": true}]'
    lab.pause_during("a_dag", "a_run", "a_task")
    assert b"is_paused = true, is_draining = false" in docker.stdin[-1]


def test_the_newest_try_of_a_task_counts(docker: Docker, folder: Path) -> None:
    lab = Lab(Stack(docker, folder))
    tries = [{"task_id": "a", "s": "failed", "t": n, "q": "1", "e": "2"} for n in (1, 2, 3)]
    docker.answer = json.dumps(tries).encode()
    assert lab.tasks("a_dag", "a_run")["a"].tries == 3
    assert docker.stdin[-1].count(b"ORDER BY try_number") == 1
    docker.answer = b'[{"state": "running", "held": true}, {"state": "failed", "held": true}]'
    assert lab.pause_during("a_dag", "a_run", "a_task") == (True, "running")
    assert b"ORDER BY try_number DESC" in docker.stdin[-1]


def test_a_quote_in_a_name_ends_no_statement(docker: Docker, folder: Path) -> None:
    docker.answer = b"[]"
    Lab(Stack(docker, folder)).steps("a'; DROP TABLE x; --")
    assert b"run_label = 'a''; DROP TABLE x; --'" in docker.stdin[-1]


def test_a_stopped_service_is_found_and_waited_for(
    docker: Docker, folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab, minio = Lab(Stack(docker, folder)), docker.containers["minio"]
    assert lab.stopped_at("minio") is None
    minio["State"] = {"Running": False, "FinishedAt": "10:00", "Health": {"Status": "starting"}}
    assert lab.stopped_at("minio") == "10:00"
    waits: list[float] = []

    def sleep(seconds: float) -> None:
        waits.append(seconds)
        minio["State"]["Health"]["Status"] = "healthy"

    monkeypatch.setattr(module.time, "sleep", sleep)
    lab.start("minio")
    assert (len(waits), docker.acted) == (1, [("docker", "container", "start", "minio")])
    minio["State"]["Health"]["Status"] = "starting"
    monkeypatch.setattr(module.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(module, "HEALTHY_SECONDS", -1)
    with pytest.raises(StackError, match="not healthy"):
        lab.start("minio")


def test_only_the_server_gets_a_new_password_and_none_is_shown(
    docker: Docker, folder: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    lab = Lab(Stack(docker, folder))
    lab.rotate()
    lab.hand_out_login()
    setup, server, both = docker.acted
    assert setup[1:] == ("-m", "open_data_platform.trino_auth", "setup", "--rotate", "odp")
    env = docker.environments[docker.commands.index(setup)]
    assert env["ODP_TRINO_SECRETS_DIR"] == str(folder / "trino")
    assert "/odp-auth/server" in server[-1]
    assert "/odp-auth/odp" not in server[-1]
    assert both[-1] == "trino-auth-init"  # With its own command, which copies both.
    for command in (server, both):
        assert command[:4] == ("docker", "compose", "--project-name", PROJECT)
        assert "--no-deps" in command
    assert "".join(capfd.readouterr()) == ""


def test_only_known_files_of_the_own_copy_are_written(docker: Docker, folder: Path) -> None:
    files = Lab(Stack(docker, folder)).files
    assert files.read("") == {name: text.encode() for name, text in FILES.items()}
    (folder / "platform/dbt/models/link.sql").symlink_to("/etc/hostname")
    other = folder / "platform/src/a.py"
    other.parent.mkdir()
    other.write_text("a")
    for name in ("src/a.py", "../trino/a", "dbt/models/new.sql", "dbt/models/link.sql"):
        with pytest.raises(StackError):
            files.write({CONTRACT: b"new", name: b"new"})
    with pytest.raises(StackError):
        files.write({CONTRACT: None})
    assert files.read(CONTRACT) == {CONTRACT: FILES[CONTRACT].encode()}
    files.write({CONTRACT: b"new"})
    assert files.read(CONTRACT) == {CONTRACT: b"new"}
