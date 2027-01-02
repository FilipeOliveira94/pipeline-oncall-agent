"""The platform's servers without a network, filled from a recorded incident.

Airflow's answers follow the description of its API at 3.4.0, with a planted value in
every field that the agent may not take.
"""

import io
import json
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

import httpx2
from botocore.awsrequest import AWSResponse
from database_standin import PostgresStandin, TrinoStandin

from pipeline_oncall_agent.collectors.airflow import AirflowApi
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.lineage import run_in_key
from pipeline_oncall_agent.collectors.live import LINEAGE, MANIFEST, Live
from pipeline_oncall_agent.collectors.postgres import Postgres
from pipeline_oncall_agent.collectors.tables import TABLES
from pipeline_oncall_agent.collectors.trino import Trino
from pipeline_oncall_agent.evidence import Evidence, FindingCount, LineageEvent, TaskSource
from pipeline_oncall_agent.gate import FINDING_TABLES, Gate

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


OPEN = "bioguardia_operations.fct_bioguardia_operations_quality_findings"


def finding(table: str, count: FindingCount | None = None, **more: object) -> dict[str, object]:
    """A row of a finding table, with a planted value in each column that is not counted."""
    row: dict[str, object] = {"finding_id": PLANTED, "business_key": PLANTED, "detail": PLANTED}
    stream = "stream_findings" in table
    check = "check_name" if stream or "reconciliation_findings" in table else "issue_class"
    row |= {check: count and count.check, "reason": count and count.reason}
    row |= {"source_dataset": count and count.table, "records": 1000}
    # The stream table has no `field`, and it has a column that the others do not.
    row["day_build_id" if stream else "field"] = PLANTED
    if "fct_bioguardia_reconciliation_findings" in table:
        row["export_date"] = "2026-12-19"
    if stream:
        row["utc_date"] = "2026-12-18"
    return row | more


def _manifest(evidence: Evidence) -> str:
    """A raw dbt manifest: more fields than the agent may take, with a planted value in each."""
    groups: dict[str, dict[str, object]] = {"nodes": {}, "sources": {}}
    for node in evidence.manifest_nodes:
        raw = node.model_dump(mode="json", by_alias=True)
        raw["depends_on"] = {"nodes": raw["depends_on"], "macros": [PLANTED]}
        raw["columns"] = {name: {"name": name, "description": PLANTED} for name in raw["columns"]}
        raw |= {"raw_code": PLANTED, "compiled_code": PLANTED, "description": PLANTED}
        groups["sources" if node.resource_type == "source" else "nodes"][node.unique_id] = raw
    return json.dumps(groups | {"metadata": {"env": PLANTED}})


def _dataset(name: str, side: str) -> dict[str, object]:
    """An input or output as the platform's own code wrote it on 2027-01-01 (8191a09)."""
    facets: dict[str, object] = {"sql": PLANTED}
    if name.startswith("odp-landing/"):
        namespace, name = "s3://odp-landing", name.removeprefix("odp-landing/")
    elif "/" in name:
        namespace, (name, _, part) = "s3://odp-raw", name.partition("/dt=")
        if part:
            condition = {"locations": [f"dt={part}"], "type": "location"}
            facets["subset"] = {"_producer": PLANTED, f"{side}Condition": condition}
    else:
        namespace, name = "trino://trino:8443", f"iceberg.{name}"
    return {
        "namespace": namespace,
        "name": name,
        "facets": {"documentation": PLANTED},
        f"{side}Facets": facets,
    }


def raw_event(event: LineageEvent) -> dict[str, object]:
    """With a planted value in each field that the agent may not take."""
    ours = event.model_dump(mode="json", exclude={"attempt_started_at", "inputs", "outputs"})
    kind, time = ours.pop("event_type"), ours.pop("event_time")
    ours = {name: value or "" for name, value in ours.items()} | {"layer": PLANTED}
    return {
        "eventType": kind,
        "eventTime": time,
        "run": {
            "runId": PLANTED,
            "facets": {"odp_run": ours, "parent": PLANTED, "errorMessage": {"message": PLANTED}},
        },
        "job": {"namespace": "odp", "name": PLANTED, "facets": {"sourceCode": PLANTED}},
        "inputs": [_dataset(name, "input") for name in event.inputs],
        "outputs": [_dataset(name, "output") for name in event.outputs],
        "producer": PLANTED,
        "schemaURL": PLANTED,
    }


def lineage_objects(events: Sequence[LineageEvent]) -> dict[str, bytes]:
    """By key. The events of an attempt are numbered in their order, as on the platform."""
    numbers: Counter[str] = Counter()
    objects = {}
    for event in events:
        start = event.attempt_started_at.astimezone(UTC).isoformat(timespec="milliseconds")
        run = f"{event.dag_id}/{run_in_key(event.run_id)}/{event.step}"
        folder = f"{LINEAGE}{run}/{start.replace('+00:00', 'Z')}"
        numbers[folder] += 1
        name = ".".join(
            filter(None, (event.step, event.dataset and event.source_id, event.dataset))
        )
        key = f"{folder}/{numbers[folder]:04d}-{event.event_type}-{name}.json"
        objects[key] = json.dumps(raw_event(event)).encode()
    return objects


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
        self.now = evidence.info.recorded_at
        self.objects[MANIFEST] = _manifest(evidence).encode()
        self.objects |= lineage_objects(evidence.lineage)
        self.postgres = PostgresStandin(["lakehouse_state", "ingestion_state"])
        for kind in TABLES:
            self.fill(kind, [dict(row) for row in getattr(evidence, kind)])
        self.trino = TrinoStandin({name.split(".")[0] for name in FINDING_TABLES}, PASSWORD)
        for table in FINDING_TABLES:
            self.trino.fill(table, finding(table), [])
        rows = [finding(OPEN, one) for one in evidence.finding_counts for _ in range(one.count)]
        self.trino.fill(OPEN, finding(OPEN), rows)
        # Every request, as "GET airflow:<path>" and "GET buckets:<bucket>/<key>".
        self.requests: list[str] = []
        self.page = 1000  # Of a listing.
        # What comes instead of an answer: a status, a text, or an error to raise.
        self.airflow_fails: int | str | Exception | None = None
        self.minio_fails: tuple[int, str] | str | Exception | None = None

    def fill(self, kind: str, rows: list[dict[str, object]]) -> None:
        columns = [*TABLES[kind].model.model_fields, "extra"]
        rows = [row | {"extra": PLANTED} for row in rows]
        self.postgres.fill(TABLES[kind].name, columns, rows)

    def _row(self, record: object) -> dict[str, object]:
        row = record.model_dump(mode="json")
        return {**row, "dag_run_id": row.pop("run_id"), **_PLANTED_FIELDS}

    def live(self, gate: Gate) -> Live:
        airflow = AirflowApi(
            gate, AIRFLOW, "viewer", PASSWORD, httpx2.MockTransport(self.answer_airflow)
        )
        buckets = Buckets(gate, MINIO, "key", PASSWORD)
        buckets._client.meta.events.register("before-send.s3", self.answer_minio)
        postgres = Postgres(
            gate, "postgres.test:5432/odp", "viewer", PASSWORD, self.postgres.connect
        )
        trino = Trino(
            gate, TrinoStandin.address, "viewer", PASSWORD,
            transport=httpx2.MockTransport(self.trino.answer),
        )  # fmt: skip
        return Live(airflow, buckets, postgres, trino, lambda: self.now)

    # Airflow

    def answer_airflow(self, request: httpx2.Request) -> httpx2.Response:
        path = unquote(request.url.raw_path.decode().split("?")[0]).removeprefix("/")
        self.requests.append(f"{request.method} airflow:{path}")
        if isinstance(self.airflow_fails, Exception):
            raise self.airflow_fails
        if isinstance(self.airflow_fails, str):
            return httpx2.Response(200, text=self.airflow_fails)
        if self.airflow_fails:
            return httpx2.Response(
                self.airflow_fails, json={"detail": PLANTED}, headers={"location": AIRFLOW}
            )
        if (request.method, path) == ("POST", "auth/token"):
            assert json.loads(request.content) == {"username": "viewer", "password": PASSWORD}
            return httpx2.Response(201, json={"access_token": "a.b.c"})
        assert request.method == "GET", "the agent only reads"
        assert request.headers["authorization"] == "Bearer a.b.c"
        query = parse_qs(request.url.query.decode())
        match path.split("/")[3:]:
            case [dag, "dagRuns"]:
                assert query["order_by"] == ["-start_date", "-id"]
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
        assert request.method == "GET", "the agent only reads"
        if isinstance(self.minio_fails, Exception):
            raise self.minio_fails
        if isinstance(self.minio_fails, str):
            return _answer(200, self.minio_fails.encode())
        status, code = self.minio_fails or (404, "NoSuchKey")
        if self.minio_fails or ("list-type" not in query and name not in self.objects):
            text = f"<Error><Code>{code}</Code><Message>{PLANTED}</Message></Error>"
            return _answer(status, text.encode())
        if "list-type" in query:
            return self._listing(name, int(query.get("continuation-token", ["0"])[0]))
        return _answer(200, self.objects[name])

    def _listing(self, prefix: str, start: int) -> AWSResponse:
        bucket = prefix.split("/")[0]
        names = sorted(name for name in self.objects if name.startswith(prefix))
        keys = [name.removeprefix(f"{bucket}/") for name in names[start : start + self.page]]
        contents = "".join(f"<Contents><Key>{escape(key)}</Key></Contents>" for key in keys)
        end = start + self.page
        more = f"<NextContinuationToken>{end}</NextContinuationToken>" if end < len(names) else ""
        inside = f"<Name>{bucket}</Name>{contents}{more}"
        return _answer(200, f"<ListBucketResult>{inside}</ListBucketResult>".encode())


def _answer(status: int, body: bytes) -> AWSResponse:
    class Raw(io.BytesIO):
        def stream(self, *_: object, **__: object):
            yield self.read()

    return AWSResponse(MINIO, status, {"Content-Length": str(len(body))}, Raw(body))
