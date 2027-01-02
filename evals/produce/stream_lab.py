"""What the failures of the stream read and change in the throwaway stack.

As in ``lab.py``, what is sent goes in on stdin, and what comes back is a count, a
time, a state or a type, never a value of a row.
"""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass

from evals.produce.lab import _STATE, Lab, _text
from evals.produce.stack import SERVICES, StackError

KAFKA = "kafka"
STREAM = "telemetry-bronze"
CLIENTS = tuple(name for name in SERVICES if name not in ("postgres", "minio"))
DATASETS = ("readings", "health", "alerts", "gateway")
TOPICS = tuple(f"bioguardia.telemetry.{name}.v1" for name in DATASETS)
HOURLY, REPORT = "telemetry_bronze_hourly", "landing_report"

# The tools take the heap of the server from the environment, which is 1 GB.
_KAFKA = "set -eu; export KAFKA_HEAP_OPTS=-Xmx256m; cd /opt/kafka/bin; "
_SERVER = "--bootstrap-server localhost:9092"
_FIRST_OFFSETS = (
    f"{_KAFKA} exec ./kafka-get-offsets.sh {_SERVER} --time earliest "
    r"--topic 'bioguardia\.telemetry\..*'"
)
_RETENTION = f"{_KAFKA} exec ./kafka-configs.sh {_SERVER} --describe --entity-type topics"
_SET_RETENTION = (
    f"{_KAFKA} while read -r topic kept segment; do "
    r"printf 'retention.ms=%s\nsegment.ms=%s\n' $kept $segment | "
    f"./kafka-configs.sh {_SERVER} --alter --entity-type topics --entity-name $topic "
    "--add-config-file /dev/stdin; done"
)
# These run in the scheduler's container.
_PROGRESS = """
import json, os, sys
from pathlib import Path
root = Path(os.environ.get("ODP_STREAM_CHECKPOINT_ROOT", "/opt/odp/checkpoints"))
files = [root / "bronze/progress" / (name + ".json") for name in sys.stdin.read().split()]
found = [json.loads(one.read_text())["written_at"] for one in files if one.is_file()]
print(json.dumps(min(found) if len(found) == len(files) else None))
"""
_FAILURE = r"""
import json, os, re, boto3
from botocore.config import Config
env, bucket = os.environ, os.environ.get("ODP_SERVICE_LOG_BUCKET") or "odp-service-logs"
s3 = boto3.client(
    "s3",
    endpoint_url=env["MINIO_ENDPOINT_URL"],
    region_name=env["MINIO_REGION"],
    aws_access_key_id=env["MINIO_ROOT_USER"],
    aws_secret_access_key=env["MINIO_ROOT_PASSWORD"],
    config=Config(s3={"addressing_style": "path"}),
)
pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="telemetry-bronze/")
found = None
for key in sorted((one["Key"] for page in pages for one in page.get("Contents", ())), reverse=True):
    text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode(errors="replace")
    lines = re.findall(r"(?m)^(\S+Z) event=step_failed .*?error_type=(\w+)", text)
    if lines:
        found = lines[-1]
        break
print(json.dumps(found))
"""
# PostgreSQL as Airflow logs in, and then the catalog as Trino does.
_CLIENTS_LOG_IN = """
import json, os, psycopg
from open_data_platform.lakehouse.medallion_build import trino_scalar
from open_data_platform.step_failure import describe
env = os.environ
try:
    psycopg.connect(
        host=env["POSTGRES_HOST"],
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
        dbname=env["AIRFLOW_DB"],
        connect_timeout=10,
    ).close()
    trino_scalar("SELECT count(*) FROM iceberg.information_schema.schemata", env)
    answer = "1"
except Exception as error:
    answer = [describe(error, env).error_type]
print(json.dumps(answer))
"""


@dataclass(frozen=True, slots=True)
class Report:
    """A run of the hourly check. ``stored``: it logged in and wrote the offsets."""

    run: str
    state: str
    began: str
    tries: int
    error: str | None
    stored: bool


class StreamLab(Lab):
    # --- Services --------------------------------------------------------------------

    def kill(self, service: str) -> None:
        self._stack.kill(service)

    def start_unhealthy(self, service: str) -> None:
        """Without the wait, for a service that will fail or has a lot to catch up on."""
        self._stack.start(service, wait=False)

    def exit_code(self, service: str) -> int | None:
        return self._stack.exit_code(service)

    def running(self) -> dict[str, list[str]]:
        return self._stack.running()

    # --- The stream and its hourly check -----------------------------------------------

    def any_unfinished(self) -> bool:
        select = "SELECT 1 FROM dag_run WHERE state IN ('queued', 'running')"
        return bool(self._rows("airflow", select))

    def last_progress(self) -> str | None:
        """When the query that is furthest behind last read. None before each has read once."""
        return json.loads(self._program(_PROGRESS, " ".join(DATASETS)))

    def failure(self) -> tuple[str, str] | None:
        """The time and the type of the newest failure in the log of the stream."""
        found = json.loads(self._program(_FAILURE, ""))
        return (found[0], found[1]) if found else None

    def report(self) -> Report | None:
        """The newest run of the hourly check that has started."""
        found = self._rows(
            "airflow",
            "SELECT run_id, state, start_date AS began FROM dag_run "  # noqa: S608
            f"WHERE dag_id = {_text(HOURLY)} AND start_date IS NOT NULL "
            "ORDER BY start_date DESC LIMIT 1",
        )
        if not found:
            return None
        run, state, began = found[0].values()
        task = self.tasks(HOURLY, run).get(REPORT)
        logs = self._logs.read(f"task-logs/dag_id={HOURLY}/run_id={run}/task_id={REPORT}/")
        text = b"\n".join(logs.values()).decode(errors="replace")
        errors = re.findall(r"event=step_failed .*?error_type=(\w+)", text)
        stored = self._rows(
            "iceberg",
            f"SELECT EXISTS (SELECT 1 FROM {_STATE}.telemetry_offsets "  # noqa: S608
            f"WHERE observed_at >= {_text(began)}) AS stored",
        )
        tries = task.tries if task else 0
        return Report(run, state, began, tries, errors[-1] if errors else None, stored[0]["stored"])

    # --- Kafka -----------------------------------------------------------------------

    def _kafka(self, script: str, stdin: str = "") -> str:
        return self._stack.execute(KAFKA, "bash", "-c", script, stdin=stdin.encode()).decode()

    def first_offsets(self) -> dict[str, int]:
        """Per ``topic:partition``, the oldest event that Kafka still has."""
        lines = [line.rsplit(":", 1) for line in self._kafka(_FIRST_OFFSETS).split()]
        return _all_topics({name: int(offset) for name, offset in lines})

    def saved_offsets(self) -> dict[str, int]:
        """Per ``topic:partition``, the newest event in Bronze. A partition can have none."""
        parts = " UNION ALL ".join(
            "SELECT topic, kafka_partition, max(kafka_offset) AS newest "  # noqa: S608
            f"FROM iceberg.bronze.bioguardia_telemetry__{name} GROUP BY 1, 2"
            for name in DATASETS
        )
        # In one piece: the platform writes the key like this too, and the recorder takes a
        # piece without a SELECT for a sentence of ours.
        select = (
            "SELECT json_format(CAST(map_agg("  # noqa: S608
            "topic || ':' || CAST(kafka_partition AS varchar), newest) AS json)) "
            f"FROM ({parts}) t"
        )
        return json.loads(self._trino(select) or "{}")

    def retention(self) -> dict[str, list[int]]:
        """Per topic, for how long it keeps an event and a segment stays open, in ms."""
        found = {}
        for part in self._kafka(_RETENTION).split("Dynamic configs for topic ")[1:]:
            kept = re.search(r"(?m)^\s*retention\.ms=(\d+)", part)
            segment = re.search(r"(?m)^\s*segment\.ms=(\d+)", part)
            if (topic := part.split()[0]) in TOPICS and kept and segment:
                found[topic] = [int(kept[1]), int(segment[1])]
        return _all_topics(found)

    def set_retention(self, kept: Mapping[str, list[int]]) -> None:
        lines = (f"{topic} {ms} {segment}\n" for topic, (ms, segment) in kept.items())
        self._kafka(_SET_RETENTION, "".join(lines))

    def drain(self) -> None:
        """The platform's own step after a loss. The stream has to be stopped."""
        self._stack.run_once(STREAM, "drain", "--allow-data-loss")

    # --- The database's password -------------------------------------------------------

    def clients_log_in(self) -> bool:
        answer = json.loads(self._program(_CLIENTS_LOG_IN, ""))
        if answer not in ("1", ["postgres_login"]):
            raise StackError("PostgreSQL or Trino does not answer")
        return answer == "1"

    def sessions(self, service: str) -> int:
        """That have logged in. One that is still trying has no user yet."""
        address = self._stack.address(service)
        select = (
            "SELECT count(*) AS n FROM pg_stat_activity "
            "WHERE usesysid IS NOT NULL AND client_addr = "
        )
        return self._rows("postgres", select + _text(address))[0]["n"] if address else 0

    def close_sessions(self, service: str) -> None:
        if address := self._stack.address(service):
            select = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE client_addr = "
            self._rows("postgres", select + _text(address))

    def rotate_database(self) -> None:
        """A new password for all but the stream, which keeps the one it started with."""
        self._set_password(new=True)
        self._stack.recreate(*CLIENTS)

    def hand_out_database(self) -> None:
        """Can be repeated, and after a rotation that stopped halfway."""
        self._set_password(new=False)
        self._stack.recreate(*CLIENTS)
        self._stack.recreate(STREAM, wait=False)

    def _set_password(self, new: bool) -> None:
        # Inside its container PostgreSQL asks for no password.
        change = f"ALTER ROLE CURRENT_USER PASSWORD {_text(self._stack.database_password(new))};"
        self._psql("postgres", change)


def _all_topics[T](found: dict[str, T]) -> dict[str, T]:
    if {name.partition(":")[0] for name in found} != set(TOPICS):
        raise StackError("Kafka does not have the four topics")
    return found
