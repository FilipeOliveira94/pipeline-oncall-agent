"""The guard of the throwaway stack, against a Docker that only answers questions."""

import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from evals.produce import stack as module
from evals.produce.__main__ import main
from evals.produce.incident import Incidents
from evals.produce.stack import LABEL, PROJECT, LandingObjects, Stack, StackError
from evals.settings import TELLING
from evals.split import KEPT_ASIDE, PUBLIC, Places

MARKER = "leakword"  # As a password and in every error text of Docker.
ASKS = {"inspect", "ls"}  # Commands that change nothing.


class Docker:
    """Knows containers, volumes and networks by id. Records every command."""

    def __init__(self, folder: Path) -> None:
        self.volumes = {"data": volume()}
        self.containers = {
            service: container(service, folder) for service in ("minio", "airflow-scheduler")
        }
        self.networks: dict[str, Any] = {"net": {"Labels": labels()}}
        self.commands: list[tuple[str, ...]] = []
        self.environments: list[dict[str, str]] = []
        self.stdin: list[bytes] = []
        self.answer, self.fails = b"", False

    def __call__(self, command: tuple[str, ...], **options: Any) -> Any:
        self.commands.append(command)
        self.environments.append(options["env"])
        self.stdin.append(options["input"])
        out = self._answer(command[1:])
        code = 1 if self.fails and not ASKS & set(command[1:3]) else 0
        return subprocess.CompletedProcess(command, code, out, MARKER.encode())

    def _answer(self, words: tuple[str, ...]) -> bytes:
        if words[1] not in ASKS:
            return self.answer
        known = getattr(self, f"{words[0]}s")
        if words[1] == "inspect":
            return json.dumps([known[id_] for id_ in words[2:]]).encode()
        wanted = [w.removeprefix("label=").split("=") for w in words if w.startswith("label=")]
        found = [
            id_
            for id_, one in known.items()
            if all((one.get("Config") or one)["Labels"].get(k) == v for k, v in wanted)
        ]
        return "\n".join(found).encode()

    @property
    def acted(self) -> list[tuple[str, ...]]:
        return [command for command in self.commands if not ASKS & set(command[1:3])]


def labels(service: str = "", project: str = PROJECT, **others: str) -> dict[str, str]:
    compose = {"com.docker.compose.project": project, "com.docker.compose.service": service}
    return {**compose, LABEL: "yes", **others}


def volume(**changes: Any) -> dict[str, Any]:
    return {"Name": "data", "Labels": labels(), "Options": None, **changes}


def container(service: str, folder: Path, project: str = PROJECT, image: str = "x") -> dict:
    return {
        "Id": service,
        "Name": f"/{project}-{service}-1",
        "Config": {"Labels": labels(service, project), "Image": image},
        "Mounts": [
            {"Type": "volume", "Name": "data"},
            {"Type": "bind", "Source": str(folder / "platform/src")},
        ],
    }


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    return tmp_path / "stack"


@pytest.fixture
def docker(folder: Path) -> Docker:
    return Docker(folder)


def spoil(docker: Docker, how: str, service: str = "airflow-scheduler") -> None:
    one = docker.containers[service]
    if how == "no label":
        del one["Config"]["Labels"][LABEL]
    elif how == "a folder outside":
        one["Mounts"][1]["Source"] = "/home/someone/open-data-platform/src"
    elif how == "a volume bound to a folder":
        docker.volumes["data"] = volume(Options={"type": "none", "o": "bind", "device": "/data"})
    elif how == "a volume of another project":
        docker.volumes["data"] = volume(Labels=labels(project="odp-bioguardia-history"))
    else:
        one["Config"]["Labels"] = labels(service, project=how)


REAL = ["odp-bioguardia-history", "open-data-platform", "odp-221"]
WRONG = [
    "no label",
    "a folder outside",
    "a volume bound to a folder",
    "a volume of another project",
]


@pytest.mark.parametrize("how", [*REAL, *WRONG])
def test_nothing_is_done_on_a_stack_that_is_not_ours(
    docker: Docker, folder: Path, how: str
) -> None:
    spoil(docker, how)
    store = LandingObjects(Stack(docker, folder))
    for act in (lambda: store.read("a/"), lambda: store.write({"a": None})):
        with pytest.raises(StackError):
            act()
    assert docker.acted == []
    if how not in REAL:  # Another project's containers are not even found by `down`.
        with pytest.raises(StackError):
            Stack(docker, folder).down()
        assert docker.acted == []


def test_a_real_project_is_refused_even_if_docker_returns_it(docker: Docker, folder: Path) -> None:
    for project in REAL:
        with pytest.raises(StackError, match="not the throwaway"):
            Stack(docker, folder)._guard([container("minio", folder, project)])


def test_the_marked_stack_is_accepted_and_down_removes_only_its_own(
    docker: Docker, folder: Path
) -> None:
    other = container("minio", folder, "odp-bioguardia-history")
    docker.containers["other"] = other
    docker.volumes["history"] = volume(Labels=labels(project="odp-bioguardia-history"))
    docker.answer = b'[["a/b", 3], ["a/c", 2]]\nonetw'
    stack = Stack(docker, folder)
    assert LandingObjects(stack).read("a/") == {"a/b": b"one", "a/c": b"tw"}
    LandingObjects(stack).write({"a/b": b"row", "a/c": None})
    assert [command[:4] for command in docker.acted] == [
        ("docker", "exec", "-i", "airflow-scheduler")
    ] * 2
    head, _, body = docker.stdin[-1].partition(b"\n")
    request = {"bucket": "ODP_LANDING_BUCKET", "write": [["a/b", 3], ["a/c", None]]}
    assert (json.loads(head), body) == (request, b"row")
    # Neither a key nor a content is in an argument, and no word there tells what was done.
    assert not any("a/b" in word or "row" in word for command in docker.acted for word in command)
    assert not TELLING.search(" ".join(word for command in docker.acted for word in command))

    docker.commands.clear()
    folder.mkdir()
    stack.down()
    assert docker.acted == [
        ("docker", "container", "rm", "--force", "--volumes", "minio", "airflow-scheduler"),
        ("docker", "volume", "rm", "data"),
        ("docker", "network", "rm", "net"),
    ]
    assert not folder.exists()


@pytest.mark.parametrize("project", ["odp-221", "fix-odp-201"])
def test_up_refuses_beside_another_stack_of_the_platform(
    docker: Docker, folder: Path, project: str
) -> None:
    files = {"com.docker.compose.project.config_files": "/x/open-data-platform/compose.yml"}
    other = container("postgres", folder, project)
    other["Config"]["Labels"] |= files
    docker.containers = {"other": other}
    with pytest.raises(StackError, match="another stack"):
        Stack(docker, folder).up()
    assert docker.acted == []
    assert not folder.exists()


def test_up_refuses_a_second_stack(docker: Docker, folder: Path) -> None:
    with pytest.raises(StackError, match="already"):
        Stack(docker, folder).up()
    assert docker.acted == []


def test_no_variable_or_error_of_the_caller_gets_through(
    docker: Docker, folder: Path, monkeypatch: pytest.MonkeyPatch, capfd: Any, tmp_path: Path
) -> None:
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "odp-bioguardia-history")
    monkeypatch.setenv("COMPOSE_FILE", "/x/docker-compose.yml")
    monkeypatch.setenv("POSTGRES_PASSWORD", MARKER)
    stack = Stack(docker, folder)
    stack.generate(424242, "2026-12-01", "2026-12-02")
    command, env = docker.acted[-1], docker.environments[-1]
    assert command[1:4] == ("compose", "--project-name", PROJECT)
    assert not any("424242" in word for word in command)
    assert env.pop("ODP_BIOGUARDIA_SEED") == "424242"
    assert set(env) <= {*module._PASSED, "ODP_BIOGUARDIA_SCALE"}
    assert MARKER not in "".join(env.values())

    docker.fails = True
    places = Places(PUBLIC, KEPT_ASIDE, tmp_path / "private")
    incidents = Incidents(LandingObjects(stack), places, saved=tmp_path / "saved")
    assert main(["start", "INC-e967"], places, stack, incidents) == 1
    assert main(["down"], places, stack, incidents) == 1
    output = "".join(capfd.readouterr())
    assert output == "INC-e967: failed: a docker command failed\nfailed: a docker command failed\n"


def test_up_forgets_an_older_stack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Stack, "up", lambda self, commit: commit)
    places = Places(PUBLIC, KEPT_ASIDE, tmp_path / "private")
    incidents = Incidents({}, places, saved=tmp_path / "saved")
    (incidents.saved / "INC-e967").mkdir(parents=True)
    assert (main(["up"], places, incidents=incidents), incidents.saved.exists()) == (0, False)


def test_a_write_that_is_cut_off_writes_nothing(tmp_path: Path) -> None:
    """The program of the container, with a made-up boto3 that prints what is put."""
    client = "class client:\n __init__ = lambda *_, **__: None\n"
    put = " put_object = lambda _, Key, Body, **__: print(Key, Body.decode())\n"
    (tmp_path / "boto3.py").write_text(client + put)
    (tmp_path / "botocore").mkdir()
    (tmp_path / "botocore/config.py").write_text("Config = dict\n")
    env = dict.fromkeys([*re.findall(r'env\["(\w+)"\]', module._OBJECTS), "A_BUCKET", "HOME"], "x")
    request = b'{"bucket": "A_BUCKET", "write": [["a", 3], ["b", 2]]}\n'
    for sent, code, printed in ((b"onetw", 0, b"a one\nb tw\n"), (b"onet", 1, b"")):
        program = [sys.executable, "-c", module._OBJECTS]
        done = subprocess.run(program, input=request + sent, env=env, cwd=tmp_path, stdout=-1)  # noqa: S603
        assert (done.returncode, done.stdout) == (code, printed)


def test_the_settings_are_private_and_the_passwords_random(docker: Docker, folder: Path) -> None:
    texts = []
    for name in ("one", "two"):
        stack = Stack(docker, folder / name)
        stack.folder.mkdir(parents=True)
        stack._write_settings()
        path = stack.folder / "settings.env"
        assert path.stat().st_mode & 0o777 == 0o600
        texts.append(dict(line.split("=", 1) for line in path.read_text().split()))
    for name in module._SECRETS:
        assert len(texts[0][name]) >= 32
        assert texts[0][name] != texts[1][name]
        assert not any(texts[0][name] in word for command in docker.commands for word in command)


def test_every_service_and_volume_gets_the_label(docker: Docker, folder: Path) -> None:
    services = {"minio": {}, "trino": {}}
    docker.answer = json.dumps({"services": services, "volumes": {"data": {}}}).encode()
    folder.mkdir()
    Stack(docker, folder)._write_override()
    text = (folder / "override.yml").read_text()
    assert text.count(f'{LABEL}: "yes"') == 4
    assert text.count("mem_limit") == text.split("  trino:")[1].count("mem_limit: 4g") == 1
    assert "container_name: !reset null" in text
    assert "ports: !reset []" in text
