"""The throwaway stack of the Open Data Platform, and the guard in front of it.

The project name is fixed here. No argument, environment variable or ``.env`` file
can point these commands at another stack. It is also neutral, because container
names reach Java's error texts through reverse DNS.
"""

import json
import os
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

PROJECT = "odp-lab"
LABEL = "odp-lab.throwaway"
PLATFORM = Path.home() / "open-data-platform"
FOLDER = Path.home() / ".local/share/pipeline-oncall-agent/stack"
SERVICES = (
    *("postgres", "minio", "trino"),
    *("airflow-apiserver", "airflow-scheduler", "airflow-dag-processor"),
)
SCALE = "0.1"  # Of the simulator. The drops and the events have to be of the same world.
STREAM_SERVICES = ("kafka", "bioguardia-telemetry", "telemetry-bronze")
TRINO_MEMORY = "4g"  # Without a limit it sizes itself to the memory of the whole PC.
HEALTHY_SECONDS = 180
STORE_SERVICE = "airflow-scheduler"  # Has boto3 and the login of the object store.

_COMPOSE = "com.docker.compose"
# Compose refuses a service alone when one that it depends on is in another profile. With
# `--no-deps` this starts no other service.
_ALL_PROFILES = ("--profile", "*")
_PASSED = ("PATH", "HOME", "XDG_RUNTIME_DIR", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG")
_ACCOUNTS = ("POSTGRES", "MINIO_ROOT", "ODP_SOURCE_READER", "ODP_CDC", "AIRFLOW_ADMIN")
_SECRETS = (*(f"{name}_PASSWORD" for name in _ACCOUNTS), "AIRFLOW_JWT_SECRET")
# Runs in the container. What to read or write is on stdin, so no process list has it.
# The content types are the ones that the platform's simulator sets.
_OBJECTS = """
import io, json, os, sys, boto3
from botocore.config import Config
env, stdin, stdout = os.environ, sys.stdin.buffer, sys.stdout.buffer
request = json.loads(stdin.readline())
bucket = env[request["bucket"]]
s3 = boto3.client(
    "s3",
    endpoint_url=env["MINIO_ENDPOINT_URL"],
    region_name=env["MINIO_REGION"],
    aws_access_key_id=env["MINIO_ROOT_USER"],
    aws_secret_access_key=env["MINIO_ROOT_PASSWORD"],
    config=Config(s3={"addressing_style": "path"}),
)
if "read" in request:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=request["read"])
    keys = [one["Key"] for page in pages for one in page.get("Contents", ())]
    found = [s3.get_object(Bucket=bucket, Key=key)["Body"].read() for key in keys]
    stdout.write(json.dumps([[k, len(body)] for k, body in zip(keys, found)]).encode() + b"\\n")
    stdout.write(b"".join(found))
writes, content = request.get("write", ()), io.BytesIO(stdin.read())
if len(content.getbuffer()) != sum(size or 0 for _, size in writes):
    sys.exit(1)  # The request was cut off.
for key, size in writes:
    if size is None:
        s3.delete_object(Bucket=bucket, Key=key)
    else:
        kind = "application/gzip" if key.endswith(".gz") else "application/json"
        s3.put_object(Bucket=bucket, Key=key, Body=content.read(size), ContentType=kind)
"""
# As the platform's auth-init.sh copies them, but only the files of the Trino server.
_SERVER_LOGIN = """
set -eu
for src in /odp-auth/server/*; do
  name=$(basename "$src")
  install -m 600 -o 1000 -g 1000 "$src" "/out/server/.$name.tmp"
  mv -f "/out/server/.$name.tmp" "/out/server/$name"
done
"""

Run = Callable[..., subprocess.CompletedProcess[bytes]]


class StackError(RuntimeError):
    """Safe to print: a fixed text, and a service, project or commit at most."""


class Stack:
    def __init__(self, run: Run = subprocess.run, folder: Path = FOLDER) -> None:
        self._run = run
        self.folder = folder

    # --- What is there -----------------------------------------------------------

    def container(self, service: str) -> str:
        """The id of the running container, after the guard."""
        return self._container(service, "status=running")["Id"]

    def _container(self, service: str, *filters: str) -> dict[str, Any]:
        ids = self._ids("container", f"label={_COMPOSE}.service={service}", *filters)
        found = [
            one
            for one in self._inspect("container", ids)
            if one["Config"]["Labels"].get(f"{_COMPOSE}.oneoff", "False") == "False"
        ]
        if len(found) != 1:
            raise StackError(f"the throwaway stack has no {'running ' if filters else ''}{service}")
        self._guard(found, service)
        return found[0]

    def _guard(self, containers: Iterable[Mapping[str, Any]], service: str | None = None) -> None:
        """Refuse what is not ours: another project, no label, or data outside the stack."""
        volumes = set()
        for one in containers:
            labels = one["Config"]["Labels"] or {}
            if (
                labels.get(f"{_COMPOSE}.project") != PROJECT
                or labels.get(LABEL) != "yes"
                or (service and labels.get(f"{_COMPOSE}.service") != service)
            ):
                raise StackError("this is not the throwaway stack; nothing was done")
            for mount in one["Mounts"]:
                if mount["Type"] == "volume":
                    volumes.add(mount["Name"])
                elif not Path(mount["Source"]).is_relative_to(self.folder):
                    raise StackError("the stack uses a folder that is not its own; nothing done")
        self._guard_volumes(volumes)

    def _guard_volumes(self, names: Iterable[str]) -> None:
        for one in self._inspect("volume", sorted(names)):
            labels = one["Labels"] or {}
            if "com.docker.volume.anonymous" in labels and not one["Options"]:
                continue  # An image made it for one container.
            if labels.get(f"{_COMPOSE}.project") != PROJECT or labels.get(LABEL) != "yes":
                raise StackError("a volume is not of the throwaway stack; nothing was done")
            if one["Options"]:
                raise StackError("a volume is bound to a folder; nothing was done")

    def _ids(self, kind: str, *filters: str) -> list[str]:
        options = ["--all", "--no-trunc"] if kind == "container" else []
        for one in (f"label={_COMPOSE}.project={PROJECT}", *filters):
            options += ["--filter", one]
        return self._docker(kind, "ls", "--quiet", *options).decode().split()

    def _inspect(self, kind: str, ids: Sequence[str]) -> list[dict[str, Any]]:
        return json.loads(self._docker(kind, "inspect", *ids)) if ids else []

    # --- What a fault or the recorder does in it -----------------------------------

    def execute(self, service: str, *command: str, stdin: bytes = b"", timeout: int = 300) -> bytes:
        name = self.container(service)
        return self._docker("exec", "-i", name, *command, stdin=stdin, timeout=timeout)

    def generate(self, seed: int, first: str, last: str) -> None:
        """Publish the drops of these days. The seed goes only into the environment."""
        self.container("minio")
        env = {"ODP_BIOGUARDIA_SEED": str(seed), "ODP_BIOGUARDIA_SCALE": SCALE}
        command = ("export", "generate", "--start", first, "--end", last, "--workers", "4")
        self._compose("run", "--rm", "-T", "bioguardia-ops-export", *command, env=env)

    def start_stream(self, seed: int) -> None:
        """Kafka, its topics, the producer and the stream, beside a stack that is up."""
        store = (STORE_SERVICE, "python", "-m", "open_data_platform.lakehouse.medallion_build")
        self.execute(*store, "ensure-catalog", "--run-label", "stream-setup")
        # The files are in the stack's folder. Without the group's right to write, which is
        # the one of the host's user, `down` could not remove them.
        warm = "umask 0002; exec bash /opt/odp/spark/warm_ivy.sh"
        self.execute(STORE_SERVICE, "bash", "-c", warm, timeout=900)
        env = {"ODP_BIOGUARDIA_SEED": str(seed), "ODP_BIOGUARDIA_SCALE": SCALE}
        self._compose("up", "-d", "--no-build", "--wait", *STREAM_SERVICES, env=env, timeout=900)
        for service in STREAM_SERVICES:
            self.container(service)

    def stop(self, service: str) -> None:
        """Also one that waits to start again after a failure. Docker leaves it stopped."""
        self._docker("container", "stop", self._container(service)["Id"])

    def kill(self, service: str) -> None:
        self._docker("container", "kill", "--signal", "KILL", self._container(service)["Id"])

    def start(self, service: str, wait: bool = True) -> None:
        """Also when it runs already. Returns when the service is healthy."""
        self._docker("container", "start", self._container(service)["Id"])
        if not wait:
            return
        end = time.monotonic() + HEALTHY_SECONDS
        while self._container(service)["State"]["Health"]["Status"] != "healthy":
            if time.monotonic() > end:
                raise StackError(f"{service} is not healthy")
            time.sleep(1)

    def stopped_at(self, service: str) -> str | None:
        state = self._container(service)["State"]
        return None if state["Running"] else state["FinishedAt"]

    def exit_code(self, service: str) -> int | None:
        """None while it runs, or waits to start again."""
        state = self._container(service)["State"]
        return None if state["Running"] or state["Restarting"] else state["ExitCode"]

    def running(self) -> dict[str, list[str]]:
        """The container and the start time of each service that runs, or waits to start again."""
        found = self._inspect("container", self._ids("container"))
        self._guard(found)
        return {
            one["Config"]["Labels"][f"{_COMPOSE}.service"]: [one["Id"], one["State"]["StartedAt"]]
            for one in found
            if (one["State"]["Running"] or one["State"]["Restarting"])
            and one["Config"]["Labels"].get(f"{_COMPOSE}.oneoff", "False") == "False"
        }

    def address(self, service: str) -> str | None:
        """Inside the stack. None while it does not run."""
        networks = self._container(service)["NetworkSettings"]["Networks"].values()
        return next((one["IPAddress"] for one in networks if one["IPAddress"]), None)

    def run_once(self, service: str, *command: str) -> None:
        """Another mode of a service that is stopped. Starts no other service."""
        self._container(service)
        command = ("run", "--rm", "--no-deps", "-T", service, *command)
        self._compose(*_ALL_PROFILES, *command, timeout=3600)

    def recreate(self, *services: str, wait: bool = True) -> None:
        """With the settings as they are now. Only these services, not what they depend on."""
        for service in services:
            self._container(service)
        waits = ("--wait",) if wait else ()
        self._compose(*_ALL_PROFILES, "up", "-d", "--no-deps", "--no-build", *waits, *services)

    def database_password(self, new: bool = False) -> str:
        """The one in the settings. No service gets a new one before it is created again."""
        self.container("postgres")
        settings, name = self.folder / "settings.env", "POSTGRES_PASSWORD="
        lines = settings.read_text().splitlines()
        (at,) = (number for number, line in enumerate(lines) if line.startswith(name))
        if new:
            lines[at] = name + secrets.token_hex(20)
            changed = settings.with_suffix(".new")
            changed.touch(mode=0o600)
            changed.write_text("\n".join([*lines, ""]))
            changed.replace(settings)
        return lines[at].removeprefix(name)

    def rotate_login(self) -> None:
        """A new Trino password on the host and in the server. Its clients keep the old one."""
        self.container("trino")
        self._trino_auth("setup", "--rotate", "odp")
        copy = ("--entrypoint", "/bin/sh", "trino-auth-init", "-c", _SERVER_LOGIN)
        self._compose("run", "--rm", "--no-deps", "-T", *copy)

    def hand_out_login(self) -> None:
        """The platform's own step: the server and the clients get the password of the host."""
        self.container("trino")
        self._compose("run", "--rm", "--no-deps", "-T", "trino-auth-init")

    # --- Up and down -----------------------------------------------------------------

    def up(self, commit: str = "origin/main", services: Sequence[str] = SERVICES) -> str:
        """Start a fresh stack on a commit of the platform. Returns the commit."""
        self._refuse_beside_another()
        if self.folder.exists() or self._ids("container") or self._ids("volume"):
            raise StackError("there is a throwaway stack already; take it down first")
        found = self._command(
            "git", "-C", str(PLATFORM), "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}"
        )
        sha = found.decode().strip()
        self.folder.mkdir(parents=True, mode=0o700)
        try:
            self._unpack(sha)
            self._write_settings()
            self._write_override()
        except BaseException:
            shutil.rmtree(self.folder)  # Made a moment ago, and nothing runs on it.
            raise
        self._compose("up", "-d", "--no-build", "--wait", *services, timeout=900)
        for service in services:
            self.container(service)
        return sha

    def _refuse_beside_another(self) -> None:
        running = self._docker("container", "ls", "--quiet").decode().split()
        for one in self._inspect("container", running):
            labels = one["Config"]["Labels"] or {}
            project = labels.get(f"{_COMPOSE}.project", "")
            files = labels.get(f"{_COMPOSE}.project.config_files", "")
            names = (project, one["Name"].lstrip("/"), one["Config"]["Image"])
            if project != PROJECT and (
                "open-data-platform" in files or any(name.startswith("odp") for name in names)
            ):
                raise StackError("another stack of the platform is running; it has its turn")

    def _unpack(self, sha: str) -> None:
        platform = self.folder / "platform"
        with tempfile.TemporaryFile() as archive:
            archive.write(self._command("git", "-C", str(PLATFORM), "archive", sha))
            archive.seek(0)
            with tarfile.open(fileobj=archive) as tar:
                tar.extractall(platform, filter="data")
        # Docker would create these as root. The containers write with the host user's group.
        for name in ("data/raw", ".local/spark-ivy"):
            (platform / name).mkdir(parents=True, exist_ok=True)
            (platform / name).chmod(0o775)

    def _write_settings(self) -> None:
        trino = self._trino_auth("setup")
        # Random and long, so that a search for them in a recording proves something.
        lines = [f"{name}={secrets.token_hex(20)}" for name in _SECRETS]
        settings = self.folder / "settings.env"
        settings.touch(mode=0o600)
        settings.write_text("\n".join([*lines, f"ODP_TRINO_SECRETS_DIR={trino}", ""]))

    def _trino_auth(self, *command: str) -> Path:
        """The platform's own command. It prints names, and no password."""
        trino = self.folder / "trino"
        env = {"ODP_TRINO_SECRETS_DIR": str(trino), "PYTHONPATH": str(self.folder / "platform/src")}
        self._command(sys.executable, "-m", "open_data_platform.trino_auth", *command, env=env)
        return trino

    def _write_override(self) -> None:
        """Every service and volume gets the label. No fixed container name, no host port."""
        config = json.loads(
            self._compose(*_ALL_PROFILES, "config", "--format", "json", override=False)
        )
        lines = ["services:"]
        for name in config["services"]:
            lines += [
                f"  {name}:",
                "    container_name: !reset null",
                "    ports: !reset []",
                f'    labels: {{{LABEL}: "yes"}}',
                *([f"    mem_limit: {TRINO_MEMORY}"] if name == "trino" else []),
            ]
        lines.append("volumes:")
        lines += [f'  {name}: {{labels: {{{LABEL}: "yes"}}}}' for name in config["volumes"]]
        lines += ["networks:", f'  default: {{labels: {{{LABEL}: "yes"}}}}', ""]
        (self.folder / "override.yml").write_text("\n".join(lines))

    def down(self) -> None:
        """Remove the stack and its data: only what has the project's name and the label."""
        containers, volumes, networks = map(self._ids, ("container", "volume", "network"))
        self._guard(self._inspect("container", containers))
        self._guard_volumes(volumes)
        for one in self._inspect("network", networks):
            if one["Labels"].get(LABEL) != "yes":
                raise StackError("a network is not of the throwaway stack; nothing was done")
        for command, ids in (
            (("container", "rm", "--force", "--volumes"), containers),
            (("volume", "rm"), volumes),
            (("network", "rm"), networks),
        ):
            if ids:
                self._docker(*command, *ids)
        if self.folder.exists():
            try:
                shutil.rmtree(self.folder)
            except OSError:
                raise StackError("the stack is gone, but its folder cannot be removed") from None

    # --- Commands --------------------------------------------------------------------

    def _compose(
        self,
        *command: str,
        env: Mapping[str, str] | None = None,
        override: bool = True,
        timeout: int = 600,
    ) -> bytes:
        files = [self.folder / "platform/docker-compose.yml"]
        if override:
            files.append(self.folder / "override.yml")
        return self._docker(
            *("compose", "--project-name", PROJECT),
            *("--env-file", str(self.folder / "settings.env")),
            *(part for file in files for part in ("--file", str(file))),
            *command,
            env=env,
            timeout=timeout,
        )

    def _docker(self, *arguments: str, **options: Any) -> bytes:
        return self._command("docker", *arguments, **options)

    def _command(
        self,
        *command: str,
        stdin: bytes = b"",
        env: Mapping[str, str] | None = None,
        timeout: int = 300,
    ) -> bytes:
        """What it prints on failure is not repeated: it can hold a password or a row."""
        # Not the caller's environment: a variable there wins over the settings file.
        clean = {name: os.environ[name] for name in _PASSED if name in os.environ}
        try:
            done = self._run(
                command,
                input=stdin,
                env={**clean, **(env or {})},
                capture_output=True,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            done = None
        if done is None or done.returncode != 0:
            raise StackError(f"a {Path(command[0]).name} command failed")
        return done.stdout


class LandingObjects:
    """The objects of the landing bucket, read and written from inside the stack.

    ``bucket`` is the variable of the container that has the bucket's name.
    """

    def __init__(self, stack: Stack, bucket: str = "ODP_LANDING_BUCKET") -> None:
        self._stack = stack
        self._bucket = bucket

    def read(self, prefix: str) -> dict[str, bytes]:
        head, _, bodies = self._ask({"read": prefix}).partition(b"\n")
        found, start = {}, 0
        for key, size in json.loads(head):
            found[key] = bodies[start : start + size]
            start += size
        return found

    def write(self, changes: Mapping[str, bytes | None]) -> None:
        sizes = [(key, None if body is None else len(body)) for key, body in changes.items()]
        self._ask({"write": sizes}, b"".join(body or b"" for body in changes.values()))

    def _ask(self, request: Mapping[str, Any], content: bytes = b"") -> bytes:
        stdin = json.dumps({"bucket": self._bucket, **request}).encode() + b"\n" + content
        return self._stack.execute(STORE_SERVICE, "python", "-c", _OBJECTS, stdin=stdin)
