"""Runs and task states from Airflow's API (3.4). It sends GET requests, and one login."""

import json
from collections.abc import Iterator, Mapping
from typing import Any
from urllib.parse import quote

import httpx2

from pipeline_oncall_agent.collectors.errors import SourceError, without_login
from pipeline_oncall_agent.evidence import AirflowRun, AirflowTask
from pipeline_oncall_agent.gate import Gate, Source
from pipeline_oncall_agent.schema import Strict, parse

PAGE = 50


class AirflowApi:
    def __init__(
        self,
        gate: Gate,
        address: str,
        user: str,
        password: str,
        transport: httpx2.BaseTransport | None = None,
    ) -> None:
        self.address = without_login(address).rstrip("/")  # It becomes a part of every link.
        self._gate = gate
        self._login = {"username": user, "password": password}
        self._token = ""
        # No proxy, no netrc and no redirect: the login goes to one address.
        self._client = httpx2.Client(
            trust_env=False, follow_redirects=False, timeout=30, transport=transport
        )

    def runs(self, dag_id: str | None, state: str | None) -> tuple[int, Iterator[AirflowRun]]:
        """How many there are, and the runs, newest first. A page is asked for when needed."""
        name = f"api/v2/dags/{'~' if dag_id is None else dag_id}/dagRuns"
        # As in a recording: Postgres puts the runs that have not started first.
        params: dict[str, Any] = {"order_by": ["-start_date", "-id"]}
        if state is not None:
            params["state"] = state
        first = self._page(name, "dag_runs", params, 0)
        return first[0], self._runs(name, params, first)

    def _runs(
        self, name: str, params: Mapping[str, Any], page: tuple[int, list[Any]]
    ) -> Iterator[AirflowRun]:
        seen: set[tuple[str, str]] = set()
        read = 0
        while page[1]:
            for row in page[1]:
                run = _pick(AirflowRun, row, run_id="dag_run_id")
                # A run that starts meanwhile moves the others to the next page.
                if (run.dag_id, run.run_id) not in seen:
                    seen.add((run.dag_id, run.run_id))
                    yield run
            read += len(page[1])
            if read >= page[0]:
                return
            page = self._page(name, "dag_runs", params, read)

    def tasks(self, dag_id: str, run_id: str) -> tuple[list[AirflowTask], int]:
        """Every attempt of every task, and how many mapped ones were left out."""
        name = f"api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances"
        rows: list[Any] = []
        while True:
            total, page = self._page(name, "task_instances", {}, len(rows))
            rows += page
            if not page or len(rows) >= total:
                break
        tasks: list[AirflowTask] = []
        # The format has no place for the parts of a mapped task, and the platform has none.
        single = [row for row in rows if _field(row, "map_index") == -1]
        for row in single:
            task = _pick(AirflowTask, row, run_id="dag_run_id")
            tries = [row]
            if task.try_number > 1:  # The list has only the last attempt.
                _, tries = self._page(f"{name}/{task.task_id}/tries", "task_instances", None, 0)
            tasks += [_pick(AirflowTask, row, run_id="dag_run_id") for row in tries or [row]]
        return tasks, len(rows) - len(single)

    def _page(
        self, name: str, key: str, params: Mapping[str, Any] | None, offset: int
    ) -> tuple[int, list[Any]]:
        """The total and one page. Nothing when Airflow does not know the DAG or the run."""
        paging = {} if params is None else {**params, "limit": PAGE, "offset": offset}
        answer = self._get(name, paging)
        if answer is None:
            return 0, []
        total, rows = _field(answer, "total_entries"), _field(answer, key)
        if not isinstance(total, int) or not isinstance(rows, list):
            raise SourceError("Airflow: the answer has an unknown form")
        return total, rows

    def _get(self, name: str, params: Mapping[str, Any]) -> object | None:
        name = self._gate.check(Source.AIRFLOW, name)
        if not self._token:
            # The one request that is not a GET, and not evidence.
            answer = self._send("POST", "auth/token", json=self._login)
            token = _field(self._json(answer), "access_token")
            if not isinstance(token, str) or not token.isascii():
                raise SourceError("Airflow: the answer to the login has an unknown form")
            self._token = token
        headers = {"Authorization": f"Bearer {self._token}"}
        answer = self._send("GET", name, params=params, headers=headers)
        return None if answer.status_code == 404 else self._json(answer)

    def _send(self, method: str, name: str, **options: Any) -> httpx2.Response:
        url = f"{self.address}/{quote(name, safe='/~')}"
        try:
            return self._client.request(method, url, **options)
        except (httpx2.HTTPError, httpx2.InvalidURL, ValueError):
            pass
        # Outside the except block: the original error, which has the request, is not chained.
        raise SourceError("Airflow: does not answer")

    def _json(self, answer: httpx2.Response) -> object:
        if answer.status_code in (401, 403):
            raise SourceError("Airflow: refused the login or the read")
        if not answer.is_success:
            raise SourceError(f"Airflow: answered with status {answer.status_code}")
        try:
            return answer.json()
        except (ValueError, RecursionError):
            pass
        raise SourceError("Airflow: the answer is not JSON")


def _field(row: object, name: str) -> object:
    return row.get(name) if isinstance(row, dict) else None


def _pick[M: Strict](model: type[M], row: object, **renamed: str) -> M:
    """Only the fields of the format. A row also has the run's settings, notes and names."""
    picked = {name: _field(row, renamed.get(name, name)) for name in model.model_fields}
    return parse(model, json.dumps(picked), "Airflow's answer")
