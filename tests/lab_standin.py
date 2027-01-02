"""A stand-in for the lab: a refresh that moves on with each question, and small tables."""

import copy
from typing import Any

from evals.produce.lab import Step, Task
from tests.produce_standin import ROW, Bucket

REFRESH = "transform_lakehouse"
TASKS = {
    REFRESH: (
        *("bronze", "bronze_checks", "silver", "silver_scd2"),
        *("silver_checks", "stage_quarantine", "dbt_build"),
    ),
    "ingest_bioguardia_ops": ("wait_for_drop", "land_drop"),
}
LOTS, PAYMENTS = "bioguardia_ops__planting_lots", "bioguardia_finance__fine_payments"
CONTRACT = "config/contracts/bioguardia_ops/planting_lots.yaml"
SQL = "dbt/models/some_schema/some_mart.sql"
MART = "dbt/models/some_schema/schema.yml"
FILES = {
    CONTRACT: """source_id: bioguardia_ops
dataset: planting_lots
fields:
  - name: lot_id
    type: string
    references:
      dataset: zones
      field: zone_id
    nullable: false
  - name: area_ha
    type: decimal
    precision: 8
    scale: 2
    minimum: 0.01
    nullable: false
    description: "Planted area."
  - name: planted_on
    type: date
""",
    "config/contracts/bioguardia_finance/fine_payments.yaml": "fields:\n  - name: a\n",
    # The platform's own files have words such as "simulator": only new text is ours.
    SQL: "-- from the simulator\nselect * from a left join b using (lot_id)\n",
    MART: """models:
- name: other_mart
  data_tests:
  - column_types:
      arguments:
        expected:
          area_ha: decimal(8,2)
- name: some_mart
  data_tests:
  - column_types:
      arguments:
        exact: true
        expected:
          lot_id: varchar
          area_ha: decimal(8,2)
  columns:
  - name: area_ha
""",
}


class FakeLab:
    """Dies before change number ``limit``, and then answers nothing until ``revive``."""

    def __init__(self) -> None:
        self.files = Bucket({name: text.encode() for name, text in FILES.items()})
        self.files_write = self.files.write
        self.files.write = lambda changes: self._change("files") or self.files_write(changes)
        self.waiting = {dag: {"a_run": "queued"} for dag in TASKS}
        self.paused = dict.fromkeys(TASKS, True)
        self.at: dict[str, tuple[int, str]] = dict.fromkeys(TASKS, (0, "scheduled"))
        self.outcomes: dict[str, str] = {}  # Of the task that ends in another way.
        self.states: dict[str, str] = {}  # Of the runs that ended.
        self.said: dict[str, list[Step]] = {}
        self.broken: list[tuple[str, list[str]]] = []  # The dbt tests that failed.
        self.later_runs: list[str] = []
        self.builds: list[str] = ["an_old_run"]
        day = [("2026-12-05-v1", n) for n in range(5)] + [("2026-12-05-v2", n) for n in range(9)]
        rows = [("2026-12-04-v1", 0), *day]
        self.rows = {f"{layer}.{LOTS}": list(rows) for layer in ("bronze", "silver")}
        self.now: dict[str, int] = dict.fromkeys(self.rows, 100)
        self.history = {(table, 100): (99, list(rows)) for table in self.rows}
        self.open = {f"{layer}.{LOTS}": len(rows) for layer in ("bronze", "silver")}
        self.server = self.client = self.host = "first"
        self.down_since: dict[str, str] = {}
        self.old_sql_rows, self.mart_rows, self.waits = 10, 10, False
        self.reconciled, self.logs_saved = False, True
        self.not_built: set[str] = set()
        self.limit: int | None = None
        self.changes: list[str] = []
        self.dead = False

    # --- What a test does ------------------------------------------------------------

    def state(self) -> Any:
        """What an undo has to put back."""
        rows = {table: sorted(found) for table, found in self.rows.items()}
        return copy.deepcopy(
            (dict(self.files), self.paused, rows, self.server == self.client, self.down_since)
        )

    def revive(self) -> None:
        self.limit, self.dead = None, False

    def end(self, state: str, *steps: Step, run: str = "a_run") -> None:
        self.states[run] = state
        self.said[run] = list(steps)

    def _change(self, what: str) -> None:
        if self.dead or self.limit == len(self.changes):
            self.dead = True
            raise ConnectionError(ROW)
        self.changes.append(what)

    # --- Airflow ---------------------------------------------------------------------

    def _move_on(self, dag: str) -> None:
        """A paused DAG finishes its task and gets no new one."""
        if self.dead:
            raise ConnectionError(ROW)
        number, state = self.at[dag]
        if state == "queued":
            self.at[dag] = number, "running"
        elif state == "running":
            self.at[dag] = number, self.outcomes.get(TASKS[dag][number], "success")
        elif not self.paused[dag]:
            if state == "scheduled":
                self.at[dag] = number, "queued"
            elif number + 1 < len(TASKS[dag]) and state in ("success", "skipped"):
                self.at[dag] = number + 1, "queued"

    def is_paused(self, dag: str) -> bool:
        return self.paused[dag]

    def unfinished(self, dag: str) -> dict[str, str]:
        if self.dead:
            raise ConnectionError(ROW)
        return self.waiting[dag]

    def set_paused(self, dag: str, paused: bool) -> None:
        self._change("paused" if paused else "resumed")
        self.paused[dag] = paused

    def pause_during(self, dag: str, run: str, task: str) -> tuple[bool, str | None]:
        self._move_on(dag)
        state = self.tasks(dag, run)[task].state
        if state not in ("queued", "running"):
            return False, state
        self._change("held")
        self.paused[dag] = True
        return True, state

    def tasks(self, dag: str, run: str) -> dict[str, Task]:
        self._move_on(dag)
        number, state = self.at[dag]
        made = {}
        for n, name in enumerate(TASKS[dag]):
            now = "success" if n < number else state if n == number else None
            queued = f"{n}0" if now and now != "scheduled" else None
            made[name] = Task(now, 3 if now == "failed" else 1, queued, f"{n}2")
        return made

    def run_state(self, dag: str, run: str) -> str | None:
        if self.dead:
            raise ConnectionError(ROW)
        return self.states.get(run, "running")

    def runs_since(self, dag: str, since: str) -> list[str]:
        return self.later_runs

    def log_is_saved(self, dag: str, run: str, task: str) -> bool:
        return self.logs_saved

    # --- The platform's records --------------------------------------------------------

    def steps(self, run: str) -> list[Step]:
        return self.said.get(run, [])

    def ran_since(self, step: str, since: str) -> bool:
        return self.reconciled

    def good_builds(self, schema: str, model: str, run: str | None = None) -> int:
        return len([one for one in self.builds if run in (None, one)])

    def expected_rows(self, table: str) -> int | None:
        return self.open.get(table)

    def gold_waits(self) -> bool:
        return self.waits

    # --- Tables ----------------------------------------------------------------------

    def _write(self, table: str, rows: list[Any]) -> None:
        self._change(f"wrote {table}")
        new = max(number for _, number in self.history) + 1
        self.history[table, new] = (self.now[table], rows)
        self.now[table], self.rows[table] = new, rows

    def newest_execution(self, table: str, day: str) -> str | None:
        return max((e for e, _ in self.rows[table] if e.startswith(day)), default=None)

    def count(self, table: str, execution: str | None = None) -> int:
        if table == "some_schema.some_mart":
            return self.mart_rows
        return len([e for e, _ in self.rows[table] if execution in (None, e)])

    def remove_last(self, table: str, execution: str, number: int) -> None:
        gone = sorted(row for row in self.rows[table] if row[0] == execution)[-number:]
        self._write(table, [row for row in self.rows[table] if row not in gone])

    def repeat_first(self, table: str, execution: str, number: int) -> None:
        more = sorted(row for row in self.rows[table] if row[0] == execution)[:number]
        self._write(table, self.rows[table] + more)

    def repeated(self, table: str, execution: str) -> int:
        return len(self.rows[table]) - len(set(self.rows[table]))

    def snapshot(self, table: str) -> tuple[str, str]:
        if self.dead:
            raise ConnectionError(ROW)
        return str(self.now[table]), str(self.history[table, self.now[table]][0])

    def roll_back(self, table: str, snapshot: str) -> None:
        self._change("rolled back")
        self.now[table] = int(snapshot)
        self.rows[table] = list(self.history[table, int(snapshot)][1])

    def column_type(self, table: str, column: str) -> str | None:
        types = {"area_ha": "decimal(8,2)", "lot_id": "varchar"}
        return None if table in self.not_built else types.get(column)

    def contract_type(self, source: str, table: str, column: str) -> str | None:
        lines = self.files[CONTRACT].decode().split(f"name: {column}\n")[1].splitlines()
        found = dict(line.strip().split(": ") for line in lines[:3] if ": " in line)
        size = f"({found['precision']},{found['scale']})" if "precision" in found else ""
        return found["type"] + size

    def failed_tests(self, run: str) -> list[tuple[str, list[str]]]:
        return self.broken

    def rows_of_sql(self, path: str, sql: bytes) -> int:
        assert sql == FILES[SQL].encode()  # The old text, not the one that is there now.
        return self.old_sql_rows

    # --- Services --------------------------------------------------------------------

    def stop(self, service: str) -> None:
        self._change("stopped")
        self.down_since[service] = "10:00"

    def start(self, service: str) -> None:
        self._change("started")
        self.down_since.pop(service, None)

    def stopped_at(self, service: str) -> str | None:
        return self.down_since.get(service)

    def logs_in(self) -> bool:
        if self.dead:
            raise ConnectionError(ROW)
        return self.server == self.client

    def rotate(self) -> None:
        self._change("new password")
        self.host = "second"
        self._change("given to the server")
        self.server = self.host

    def hand_out_login(self) -> None:
        self._change("given to both")
        self.server = self.client = self.host
