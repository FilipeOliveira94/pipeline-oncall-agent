"""Airflow and MinIO without a network, filled from a recorded incident.

Airflow's answers follow the description of its API at 3.4.0, with a planted value in
every field that the agent may not take.
"""

import io
import json
from collections.abc import Mapping
from datetime import UTC, datetime
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

import httpx2
from botocore.awsrequest import AWSResponse

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.live import Live
from pipeline_oncall_agent.evidence import Evidence, TaskSource
from pipeline_oncall_agent.gate import Gate

AIRFLOW, MINIO = "http://airflow.test:8080", "http://minio.test:9000"
PLANTED = "CANARY-planted"
PASSWORD = "CANARY-password"  # noqa: S105
_PLANTED_FIELDS = {
    "conf": {"password": PLANTED},
    "note": PLANTED,
    "triggering_user_name": PLANTED,
    "rendered_fields": {"op_args": [PLANTED]},
    "executor_config": PLANTED,
    "hostname": PLANTED,
    "unixname": PLANTED,
}


class Platform:
    def __init__(self, evidence: Evidence) -> None:
        self.runs = [self._row(run) for run in evidence.airflow_runs]
        self.attempts = [self._row(task) | {"map_index": -1} for task in evidence.airflow_tasks]
        self.objects: dict[str, bytes] = {}
        for log in evidence.logs:
            source = log.source
            if isinstance(source, TaskSource):
                name = (
                    f"odp-airflow-logs/task-logs/dag_id={source.dag_id}/run_id={source.run_id}"
                    f"/task_id={source.task_id}/attempt={source.try_number}.log"
                )
            else:
                start = source.started_at.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
                name = f"odp-service-logs/{source.service}/{start}/20261221T10.log"
            text = "".join(f"{line}\n" for line in evidence.log_lines[log.name])
            self.objects[name] = text.encode()
        # Every request, as "GET airflow:<path>" and "GET buckets:<bucket>/<key>".
        self.requests: list[str] = []
        self.page = 1000  # Of a listing.
        # What comes instead of an answer: a status, a text, or an error to raise.
        self.airflow_fails: int | str | Exception | None = None
        self.minio_fails: tuple[int, str] | str | Exception | None = None

    def _row(self, record: object) -> dict[str, object]:
        row = record.model_dump(mode="json")
        return {**row, "dag_run_id": row.pop("run_id"), **_PLANTED_FIELDS}

    def live(self, gate: Gate) -> Live:
        airflow = AirflowApi(
            gate, AIRFLOW, "viewer", PASSWORD, httpx2.MockTransport(self.answer_airflow)
        )
        buckets = Buckets(gate, MINIO, "key", PASSWORD)
        buckets._client.meta.events.register("before-send.s3", self.answer_minio)
        return Live(airflow, buckets)

    # Airflow

    def answer_airflow(self, request: httpx2.Request) -> httpx2.Response:
        path = unquote(request.url.raw_path.decode().split("?")[0]).removeprefix("/")
        self.requests.append(f"{request.method} airflow:{path}")
        if isinstance(self.airflow_fails, Exception):
            raise self.airflow_fails
        if isinstance(self.airflow_fails, str):
            return httpx2.Response(200, text=self.airflow_fails)
        if self.airflow_fails:
            return httpx2.Response(self.airflow_fails, json={"detail": PLANTED})
        if (request.method, path) == ("POST", "auth/token"):
            assert json.loads(request.content) == {"username": "viewer", "password": PASSWORD}
            return httpx2.Response(201, json={"access_token": "a.b.c"})
        assert request.method == "GET", "the agent only reads"
        assert request.headers["authorization"] == "Bearer a.b.c"
        query = parse_qs(request.url.query.decode())
        match path.split("/")[3:]:
            case [dag, "dagRuns"]:
                assert query["order_by"] == ["-run_after", "-id"]
                rows = [row for row in self.runs if dag in ("~", row["dag_id"])]
                rows = [row for row in rows if row["state"] in query.get("state", [row["state"]])]
                rows.sort(key=lambda row: row["start_date"] or "9", reverse=True)
                return self._page("dag_runs", rows, query)
            case [dag, "dagRuns", run, "taskInstances", *rest]:
                rows = [r for r in self.attempts if (r["dag_id"], r["dag_run_id"]) == (dag, run)]
                if rest:
                    rows = [row for row in rows if row["task_id"] == rest[0]]
                    return httpx2.Response(
                        200, json={"task_instances": rows, "total_entries": len(rows)}
                    )
                last = {(row["task_id"], row["map_index"]): row for row in rows}
                if rows:
                    return self._page("task_instances", list(last.values()), query)
        return httpx2.Response(404, json={"detail": PLANTED})

    def _page(self, key: str, rows: list, query: Mapping[str, list[str]]) -> httpx2.Response:
        start, limit = int(query["offset"][0]), int(query["limit"][0])
        assert limit <= 100, "Airflow's own maximum"
        return httpx2.Response(
            200, json={key: rows[start : start + limit], "total_entries": len(rows)}
        )

    # MinIO

    def answer_minio(self, request: object, **_: object) -> AWSResponse:
        url = urlsplit(request.url)
        name = unquote(url.path).removeprefix("/")
        query = parse_qs(url.query)
        if "list-type" in query:
            name = f"{name.rstrip('/')}/{query['prefix'][0]}"
        self.requests.append(f"{request.method} buckets:{name}")
        assert request.method in ("GET", "HEAD"), "the agent only reads"
        if isinstance(self.minio_fails, Exception):
            raise self.minio_fails
        if isinstance(self.minio_fails, str):
            return self._xml(200, self.minio_fails)
        if self.minio_fails:
            status, code = self.minio_fails
            return self._xml(
                status, f"<Error><Code>{code}</Code><Message>{PLANTED}</Message></Error>"
            )
        if "list-type" in query:
            return self._listing(name, int(query.get("continuation-token", ["0"])[0]))
        if name not in self.objects:
            return self._xml(404, "<Error><Code>NoSuchKey</Code></Error>")
        body = self.objects[name] if request.method == "GET" else b""
        return _answer(200, body, len(self.objects[name]))

    def _listing(self, prefix: str, start: int) -> AWSResponse:
        bucket = prefix.split("/")[0]
        names = sorted(name for name in self.objects if name.startswith(prefix))
        keys = [name.removeprefix(f"{bucket}/") for name in names[start : start + self.page]]
        contents = "".join(f"<Contents><Key>{escape(key)}</Key></Contents>" for key in keys)
        end = start + self.page
        more = f"<NextContinuationToken>{end}</NextContinuationToken>" if end < len(names) else ""
        inside = f"<Name>{bucket}</Name>{contents}{more}"
        return self._xml(200, f"<ListBucketResult>{inside}</ListBucketResult>")

    def _xml(self, status: int, text: str) -> AWSResponse:
        return _answer(status, text.encode(), len(text.encode()))


def _answer(status: int, body: bytes, length: int) -> AWSResponse:
    class Raw(io.BytesIO):
        def stream(self, *_: object, **__: object):
            yield self.read()

    headers = {"Content-Length": str(length), "Date": datetime.now(UTC).isoformat()}
    return AWSResponse(MINIO, status, headers, Raw(body))
