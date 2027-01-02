"""What the failures of the batch steps read and change in the throwaway stack.

Every statement goes in on stdin, so no process list has it. What comes back is a
count, a state, a type or the name of an export, never a value of a row.
"""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from evals.produce.files import Objects
from evals.produce.stack import STORE_SERVICE, LandingObjects, Stack, StackError

_PSQL = 'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$0"'
_STATE = "lakehouse_state"
# These run in the scheduler's container, with the platform's own code.
_TRINO = """
import json, os, sys
from open_data_platform.lakehouse.medallion_build import MedallionBuildError, trino_scalar
try:
    answer = trino_scalar(sys.stdin.read(), os.environ)
except MedallionBuildError as error:
    answer = [error.failure_type]
    if hasattr(error, "error_name"):
        answer.append("from Trino")
print(json.dumps(answer))
"""
_CONTRACT = """
import json, sys
from open_data_platform.contracts.load import load_contracts
source, table, column = json.load(sys.stdin)
for one in load_contracts():
    for field in one.fields if (one.source_id, one.dataset) == (source, table) else ():
        if field.name == column:
            print(json.dumps([field.field_type, field.precision, field.scale]))
"""
_FAILED_TESTS = """
import json, os, sys
from open_data_platform.lakehouse.medallion_build import run_dir
target = run_dir(os.environ["ODP_WORK_ROOT"], sys.stdin.read()) / "dbt-target"
nodes = json.loads((target / "manifest.json").read_text())["nodes"]
found = []
for one in json.loads((target / "run_results.json").read_text())["results"]:
    if one["status"] in ("error", "fail", "runtime error"):
        node = nodes[one["unique_id"]]
        read = [nodes[name] for name in node["depends_on"]["nodes"] if name in nodes]
        kind = (node.get("test_metadata") or {}).get("name", node["resource_type"])
        found.append([kind, [part["schema"] + "." + part["name"] for part in read]])
print(json.dumps(found))
"""
_ROWS_OF_SQL = """
import os, shutil, subprocess, sys, tempfile
from pathlib import Path
from open_data_platform.lakehouse import medallion_build as platform
path, sql = sys.stdin.read().split("\\n", 1)
with tempfile.TemporaryDirectory() as folder:
    repo = os.environ.get("ODP_REPO", platform.DEFAULT_REPO)
    shutil.copytree(repo + "/dbt", folder + "/dbt", copy_function=shutil.copyfile)
    Path(folder, path).write_text(sql)
    env = {**os.environ, "ODP_REPO": folder}
    command = platform.dbt_command(
        "build",
        Path(folder),
        env,
        [Path(path).stem],
        telemetry_checked=platform.telemetry_checked(env),
        telemetry_tables=platform.telemetry_mart_tables(env),
    )
    command[command.index("build")] = "compile"
    done = subprocess.run([*command, "--full-refresh"], env=platform.dbt_env(env), stdout=2)
    if done.returncode:
        sys.exit(1)
    (compiled,) = Path(folder, "dbt-target/compiled").glob("*/" + path.removeprefix("dbt/"))
    query = "SELECT count(*) FROM (\\n" + compiled.read_text() + "\\n) t"
    print(platform.trino_scalar(query, env))
"""


class StatementEnded(StackError):
    """Trino itself says that the statement failed, so it changes nothing later."""


@dataclass(frozen=True, slots=True)
class Task:
    state: str | None
    tries: int
    queued: str | None
    end: str | None


@dataclass(frozen=True, slots=True)
class Step:
    step: str
    status: str
    error: str | None
    message: str | None


class PlatformFiles:
    """The contracts and dbt models in the stack's own copy of the platform."""

    ROOTS = ("config/contracts/", "dbt/models/")

    def __init__(self, stack: Stack) -> None:
        self._stack = stack

    def _all(self) -> Iterator[tuple[str, Path]]:
        platform = self._stack.folder / "platform"
        for root in self.ROOTS:
            for path in sorted((platform / root).rglob("*")):
                if path.is_file() and not path.is_symlink():
                    yield str(path.relative_to(platform)), path

    def read(self, prefix: str) -> dict[str, bytes]:
        return {name: path.read_bytes() for name, path in self._all() if name.startswith(prefix)}

    def write(self, changes: Objects) -> None:
        """Only files that are there. In place, because the containers see the folder."""
        self._stack.container(STORE_SERVICE)
        known = dict(self._all())
        if any(name not in known or content is None for name, content in changes.items()):
            raise StackError("this is not a file of the stack's own copy; nothing was done")
        for name, content in changes.items():
            known[name].write_bytes(content or b"")


class Lab:
    def __init__(self, stack: Stack) -> None:
        self._stack = stack
        self.files = PlatformFiles(stack)
        self._logs = LandingObjects(stack, "ODP_AIRFLOW_LOG_BUCKET")

    # --- Airflow ---------------------------------------------------------------------

    def _rows(self, database: str, select: str, first: str = "") -> list[dict[str, Any]]:
        statement = f"{first} SELECT coalesce(json_agg(t), '[]') FROM ({select}) t;"  # noqa: S608
        return json.loads(self._psql(database, statement))

    def _psql(self, database: str, statement: str) -> bytes:
        command = ("postgres", "sh", "-c", _PSQL, database)
        return self._stack.execute(*command, stdin=statement.encode())

    def is_paused(self, dag: str) -> bool:
        found = self._rows("airflow", f"SELECT is_paused FROM dag WHERE dag_id = {_text(dag)}")  # noqa: S608
        return bool(found) and found[0]["is_paused"]

    def unfinished(self, dag: str) -> dict[str, str]:
        """The state of each run that waits or runs."""
        found = self._rows(
            "airflow",
            "SELECT run_id, state FROM dag_run WHERE state IN ('queued', 'running') "  # noqa: S608
            f"AND dag_id = {_text(dag)}",
        )
        return {one["run_id"]: one["state"] for one in found}

    def set_paused(self, dag: str, paused: bool) -> None:
        """Resumed, a DAG only drains: Airflow ends the runs that it has, makes no new one
        and then pauses it. Otherwise an ingestion would first catch up on each day.
        """
        change = (
            f"UPDATE dag SET is_paused = {paused}, is_draining = {not paused} "  # noqa: S608
            f"WHERE dag_id = {_text(dag)} RETURNING 1"
        )
        if len(self._rows("airflow", "SELECT * FROM done", f"WITH done AS ({change})")) != 1:
            raise StackError("the stack has no such DAG")

    def pause_during(self, dag: str, run: str, task: str) -> tuple[bool, str | None]:
        """Pause the DAG if the task waits for its process or runs. One statement."""
        of_task = f"{_of_run(dag, run)} AND task_id = {_text(task)}"
        change = (
            "UPDATE dag SET is_paused = true, is_draining = false "  # noqa: S608
            f"WHERE dag_id = {_text(dag)} AND EXISTS (SELECT 1 FROM task_instance "
            f"WHERE {of_task} AND state IN ('queued', 'running')) RETURNING 1"
        )
        found = self._rows(
            "airflow",
            "SELECT state, EXISTS (SELECT 1 FROM done) AS held FROM task_instance "  # noqa: S608
            f"WHERE {of_task} ORDER BY try_number DESC",
            f"WITH done AS ({change})",
        )
        return (found[0]["held"], found[0]["state"]) if found else (False, None)

    def tasks(self, dag: str, run: str) -> dict[str, Task]:
        """The newest try of each task. Airflow has a row for every try."""
        found = self._rows(
            "airflow",
            "SELECT task_id, state, try_number, queued_dttm, end_date "  # noqa: S608
            f"FROM task_instance WHERE {_of_run(dag, run)} ORDER BY try_number",
        )
        return {name: Task(*rest) for name, *rest in (one.values() for one in found)}

    def run_state(self, dag: str, run: str) -> str | None:
        found = self._rows("airflow", f"SELECT state FROM dag_run WHERE {_of_run(dag, run)}")  # noqa: S608
        return found[0]["state"] if found else None

    def runs_since(self, dag: str, since: str) -> list[str]:
        found = self._rows(
            "airflow",
            f"SELECT run_id FROM dag_run WHERE dag_id = {_text(dag)} "  # noqa: S608
            f"AND start_date > {_text(since)} ORDER BY start_date",
        )
        return [one["run_id"] for one in found]

    def log_is_saved(self, dag: str, run: str, task: str) -> bool:
        return bool(self._logs.read(f"task-logs/dag_id={dag}/run_id={run}/task_id={task}/"))

    # --- The platform's records --------------------------------------------------------

    def steps(self, run: str) -> list[Step]:
        found = self._rows(
            "iceberg",
            f"SELECT step, status, error_type, error_message FROM {_STATE}.step_runs "  # noqa: S608
            f"WHERE run_label = {_text(run)} ORDER BY started_at",
        )
        return [Step(*one.values()) for one in found]

    def ran_since(self, step: str, since: str) -> bool:
        found = self._rows(
            "iceberg",
            f"SELECT 1 FROM {_STATE}.step_runs "  # noqa: S608
            f"WHERE step = {_text(step)} AND started_at > {_text(since)}",
        )
        return bool(found)

    def good_builds(self, schema: str, model: str, run: str | None = None) -> int:
        """Builds of this mart that passed all their tests."""
        found = self._rows(
            "iceberg",
            f"SELECT DISTINCT run_label FROM {_STATE}.dataset_runs d "  # noqa: S608
            f"JOIN {_STATE}.step_runs s USING (run_label) WHERE d.layer = 'gold' "
            f"AND d.source_id = {_text(schema)} AND d.dataset = {_text(model)} "
            "AND d.status = 'ran' AND s.step = 'dbt-build' AND s.status = 'ran'",
        )
        return len([one for one in found if run in (None, one["run_label"])])

    def expected_rows(self, table: str) -> int | None:
        """What the open check of this table expects. None when no check is open."""
        layer, _, name = table.partition(".")
        source, _, dataset = name.partition("__")
        found = self._rows(
            "iceberg",
            f"SELECT coalesce(expected_rows, 0) AS rows FROM {_STATE}.layer_checks "  # noqa: S608
            f"WHERE layer = {_text(layer)} AND source_id = {_text(source)} "
            f"AND dataset = {_text(dataset)} AND status <> 'passed'",
        )
        return found[0]["rows"] if found else None

    def gold_waits(self) -> bool:
        select = f"SELECT 1 FROM {_STATE}.pending_layers WHERE layer = 'gold'"  # noqa: S608
        return bool(self._rows("iceberg", select))

    # --- Tables ----------------------------------------------------------------------

    def _program(self, program: str, stdin: str) -> str:
        done = self._stack.execute(STORE_SERVICE, "python", "-c", program, stdin=stdin.encode())
        return done.decode().strip()

    def _trino(self, statement: str) -> str:
        answer = json.loads(self._program(_TRINO, statement))
        if isinstance(answer, list):
            kind = StatementEnded if len(answer) == 2 else StackError
            raise kind("a Trino statement failed")
        return answer

    def newest_execution(self, table: str, day: str) -> str | None:
        """Exports are named by day and version: 2026-12-02-v1."""
        version = "CAST(split_part(execution_id, '-v', 2) AS bigint)"
        found = self._trino(
            f"SELECT max_by(execution_id, {version}) FROM iceberg.{table} "  # noqa: S608
            f"WHERE execution_id LIKE {_text(f'{day}-v%')}"
        )
        return found or None

    def count(self, table: str, execution: str | None = None) -> int:
        where = f" WHERE execution_id = {_text(execution)}" if execution else ""
        return int(self._trino(f"SELECT count(*) FROM iceberg.{table}{where}"))  # noqa: S608

    def remove_last(self, table: str, execution: str, number: int) -> None:
        own = f"execution_id = {_text(execution)}"
        self._trino(
            f"DELETE FROM iceberg.{table} WHERE {own} AND (raw_object_key, record_index) IN ("  # noqa: S608
            f"SELECT raw_object_key, record_index FROM iceberg.{table} WHERE {own} "
            f"ORDER BY raw_object_key DESC, CAST(record_index AS bigint) DESC LIMIT {number:d})"
        )

    def repeat_first(self, table: str, execution: str, number: int) -> None:
        self._trino(
            f"INSERT INTO iceberg.{table} SELECT * FROM iceberg.{table} "  # noqa: S608
            f"WHERE execution_id = {_text(execution)} "
            f"ORDER BY raw_object_key, CAST(record_index AS bigint) LIMIT {number:d}"
        )

    def repeated(self, table: str, execution: str) -> int:
        return int(
            self._trino(
                f"SELECT count(*) FROM (SELECT 1 FROM iceberg.{table} "  # noqa: S608
                f"WHERE execution_id = {_text(execution)} "
                "GROUP BY raw_object_key, record_index HAVING count(*) = 2) t"
            )
        )

    def snapshot(self, table: str) -> tuple[str, str]:
        """The table's current snapshot and the one before it."""
        layer, _, name = table.partition(".")
        found = self._trino(
            "SELECT concat_ws(' ', CAST(s.snapshot_id AS varchar), "  # noqa: S608
            "coalesce(CAST(s.parent_id AS varchar), '-')) "
            f'FROM iceberg.{layer}."{name}$refs" r JOIN iceberg.{layer}."{name}$snapshots" s '
            "ON s.snapshot_id = r.snapshot_id WHERE r.name = 'main'"
        )
        current, parent = found.split()
        return current, parent

    def roll_back(self, table: str, snapshot: str) -> None:
        self._trino(f"ALTER TABLE iceberg.{table} EXECUTE rollback_to_snapshot({int(snapshot)})")

    def column_type(self, table: str, column: str) -> str | None:
        layer, _, name = table.partition(".")
        found = self._trino(
            "SELECT data_type FROM iceberg.information_schema.columns "  # noqa: S608
            f"WHERE table_schema = {_text(layer)} AND table_name = {_text(name)} "
            f"AND column_name = {_text(column)}"
        )
        return found or None

    def contract_type(self, source: str, table: str, column: str) -> str | None:
        """As the platform's own loader reads it. It refuses a contract that is not sound."""
        found = self._program(_CONTRACT, json.dumps([source, table, column]))
        if not found:
            return None
        kind, precision, scale = json.loads(found)
        return kind if precision is None else f"{kind}({precision},{scale})"

    def failed_tests(self, run: str) -> list[tuple[str, list[str]]]:
        """What failed in the last dbt build of the run: the kind of test, and its marts."""
        return [(kind, marts) for kind, marts in json.loads(self._program(_FAILED_TESTS, run))]

    def rows_of_sql(self, path: str, sql: bytes) -> int:
        """How many rows this SQL of a model gives now. Compiled in a temporary copy."""
        return int(self._program(_ROWS_OF_SQL, f"{path}\n{sql.decode()}").splitlines()[-1])

    # --- Services --------------------------------------------------------------------

    def stop(self, service: str) -> None:
        self._stack.stop(service)

    def start(self, service: str) -> None:
        self._stack.start(service)

    def stopped_at(self, service: str) -> str | None:
        return self._stack.stopped_at(service)

    def logs_in(self) -> bool:
        """Whether Trino accepts the password that its clients have."""
        answer = json.loads(self._program(_TRINO, "SELECT 1"))
        if answer not in ("1", ["trino_login"]):
            raise StackError("Trino does not answer")
        return answer == "1"

    def rotate(self) -> None:
        self._stack.rotate_login()

    def hand_out_login(self) -> None:
        self._stack.hand_out_login()


def _text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _of_run(dag: str, run: str) -> str:
    return f"dag_id = {_text(dag)} AND run_id = {_text(run)}"
