"""The interface of the collectors, over a recording."""

import datetime as dt
import json
import random
import shutil
from collections.abc import Callable, Sequence
from pathlib import Path

import pytest
from test_redact import CPF, GENERATED, VALUES

from pipeline_oncall_agent.collectors.base import MAX_TEXT, Collectors, Found, RawLine
from pipeline_oncall_agent.collectors.items import Limits, LogResult, Record, Result, Row
from pipeline_oncall_agent.collectors.lineage import EventKey
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.collectors.tables import TABLES
from pipeline_oncall_agent.conversation import Conversation
from pipeline_oncall_agent.evidence import ServiceSource, TaskSource
from pipeline_oncall_agent.gate import Gate, Refused

FIXTURES = Path(__file__).parent / "fixtures"
TRANSFORM = "transform_lakehouse"
RUN = "asset_triggered__2026-12-20T05:20:00+00:00"
DBT = TaskSource(kind="task", dag_id=TRANSFORM, run_id=RUN, task_id="dbt_build", try_number=1)
STREAM = ServiceSource.model_validate_json(
    '{"kind": "service", "service": "telemetry-bronze", "started_at": "2026-12-18T08:00:00Z"}'
)
COVERAGE = "bioguardia_operations.mart_bioguardia_patrol_coverage"
SECRET = "CANARY-value"  # noqa: S105


def recorded(incident_id: str, root: Path = FIXTURES, **options: object) -> Collectors:
    return Collectors(Recorded(Gate(root, incident_id)), **options)


@pytest.fixture
def incidents(tmp_path: Path) -> Path:
    shutil.copytree(FIXTURES / "incidents", tmp_path / "incidents")
    return tmp_path


def edit(root: Path, incident_id: str, file: str, change: Callable[[str], str]) -> None:
    path = root / "incidents" / incident_id / "evidence" / file
    path.write_text(change(path.read_text()))


def test_runs_come_newest_first_with_an_id_and_a_link(incidents: Path) -> None:
    result = recorded("INC-0001").list_runs()
    assert [run.id for run in result.items] == ["airflow_runs:2", "airflow_runs:1"]
    assert result.items[0].link == "incidents/INC-0001/evidence/airflow_runs.jsonl:2"
    assert result.items[0].fields["state"] == "failed"
    assert result.items[0].fields["start_date"] == "2026-12-20T05:20:00Z"
    assert (result.left_out, result.missing) == ((), None)

    def add_queued(text: str) -> str:
        queued = {"state": "queued", "start_date": None, "end_date": None}
        return text + json.dumps(json.loads(text.splitlines()[0]) | queued) + "\n"

    edit(incidents, "INC-0001", "airflow_runs.jsonl", add_queued)
    ids = [run.id for run in recorded("INC-0001", incidents).list_runs().items]
    assert ids == ["airflow_runs:3", "airflow_runs:2", "airflow_runs:1"]


def test_runs_can_be_narrowed_and_none_is_said() -> None:
    collectors = recorded("INC-0001")
    assert [r.id for r in collectors.list_runs(dag_id=TRANSFORM).items] == ["airflow_runs:2"]
    assert [r.id for r in collectors.list_runs(state="success").items] == ["airflow_runs:1"]
    none = collectors.list_runs(dag_id=TRANSFORM, state="success")
    assert (none.items, none.missing) == ((), "the recording has no such run")


def test_run_states_say_which_attempt_has_a_log() -> None:
    result = recorded("INC-0001").run_states(TRANSFORM, RUN)
    assert [(t.id, t.fields["task_id"], t.fields["state"], t.fields["has_log"])
            for t in result.items] == [
        ("airflow_tasks:1", "bronze", "success", False),
        ("airflow_tasks:2", "silver", "success", False),
        ("airflow_tasks:3", "dbt_build", "failed", True),
        ("airflow_tasks:4", "record_storage", "upstream_failed", False),
    ]  # fmt: skip
    # Run ids repeat between DAGs, so both have to match.
    other = recorded("INC-0001").run_states("ingest_bioguardia_ops", RUN)
    assert (other.items, other.missing) == ((), "the recording has no task of such a run")


def test_the_log_of_a_task(incidents: Path) -> None:
    result = recorded("INC-0001").read_log(DBT, search="skip relation")
    assert [line.id for line in result.lines] == [f"logs/dbt_build-1:{n}" for n in range(1, 6)]
    assert result.lines[1].link == "incidents/INC-0001/evidence/logs/dbt_build-1.log:2"
    assert result.lines[0].time == "2026-12-20T05:41:02Z"
    assert result.lines[0].text == "dbt build started"
    assert result.first_error == "logs/dbt_build-1:2"
    assert result.matches == ("logs/dbt_build-1:3",)
    assert result.failures[0].id == "logs/dbt_build-1:4"
    assert result.failures[0].fields["error_type"] == "trino_resources"
    assert result.left_out == ()

    edit(incidents, "INC-0001", "logs.jsonl", lambda t: t.replace('lines": 5', 'lines": 90112'))
    cut = recorded("INC-0001", incidents).read_log(DBT)
    assert cut.left_out == ("the recording has 5 of the 90,112 lines of this log",)


def test_the_log_of_the_stream_service_is_read_the_same_way() -> None:
    collectors = recorded("INC-0002")
    (start,) = collectors.service_logs("telemetry-bronze").items
    assert (start.id, start.link) == ("logs:2", "incidents/INC-0002/evidence/logs.jsonl:2")
    source = ServiceSource.model_validate_json(json.dumps(start.fields))
    assert source == STREAM
    (line,) = collectors.read_log(source).lines
    assert line.id == "logs/telemetry-bronze-10:1"
    assert line.text == "2026-12-21T10:00:00Z batch 5200 committed readings"


def test_a_service_start_with_two_files_is_one_log(incidents: Path) -> None:
    def add_hour(text: str) -> str:
        hour = text.splitlines()[1].replace("bronze-10", "bronze-11")
        return text + hour.replace('lines": 1', 'lines": 900') + "\n"

    edit(incidents, "INC-0002", "logs.jsonl", add_hour)
    logs = incidents / "incidents" / "INC-0002" / "evidence" / "logs"
    (logs / "telemetry-bronze-11.log").write_text("the next hour\n")
    collectors = recorded("INC-0002", incidents)
    (start,) = collectors.service_logs("telemetry-bronze").items
    assert start.id == "logs:2"
    log = collectors.read_log(STREAM)
    ids = [line.id for line in log.lines]
    assert ids == ["logs/telemetry-bronze-10:1", "logs/telemetry-bronze-11:1"]
    assert log.left_out == ("the recording has 2 of the 901 lines of this log",)


def test_every_id_exists_in_the_recording() -> None:
    evidence = Gate(FIXTURES, "INC-0001").evidence()
    collectors = recorded("INC-0001")
    log = collectors.read_log(DBT)
    items = [*collectors.list_runs().items, *collectors.run_states(TRANSFORM, RUN).items]
    ids = [item.id for item in (*items, *log.lines, *log.failures)]
    assert len(ids) == 2 + 4 + 5 + 1
    assert all(evidence.has(id_) for id_ in ids)


def test_what_is_not_there_is_missing_and_not_empty() -> None:
    collectors = recorded("INC-0001")
    assert collectors.read_log(STREAM).missing == "the recording has no such log"
    assert collectors.service_logs("telemetry-bronze").missing is not None
    with pytest.raises(LookupError, match="has no such log"):
        collectors.log_lines(STREAM)


class Stub:
    """A backend with the same answer to every question, and a planted value in all of it."""

    def __init__(self, count: int = 1, text: str = f"x {SECRET}") -> None:
        self.count, self.text = count, text
        self.yielded = 0

    def _records(self, *_: object) -> Found[Record]:
        def records():
            for n in range(1, self.count + 1):
                self.yielded += 1
                yield Record(f"r:{n}", "link", {"n": n, "a": self.text, "b": {"c": [self.text]}})

        return Found(records(), self.count)

    runs = tasks = service_logs = _records

    def lines(self, _: object) -> Found[RawLine]:
        escaped = SECRET.replace("v", "\\u0076")
        texts = [
            json.dumps({"timestamp": "x" * 35 + SECRET, "event": f"ERROR {SECRET}"}),
            json.dumps({"event": "x", "error_detail": [{"exc_type": "E", "exc_value": SECRET}]}),
            f"plain {SECRET}",
            f'event=step_failed error_type=x message="{escaped}"',
        ]
        return Found(RawLine(f"l:{n}", "link", text) for n, text in enumerate(texts, start=1))

    def now(self) -> dt.datetime:
        return dt.datetime(2026, 12, 27, tzinfo=dt.UTC)

    def rows(self, kind: str, *_: object, **__: object) -> Found[Row]:
        """The row of the test incident, with the text in one field, past the format's check."""
        row = getattr(Gate(FIXTURES, "INC-0001").evidence(), kind)[0]
        field = {
            "step_runs": "error_message", "dataset_runs": "mode", "finding_counts": "reason",
            "extract_coverage": "execution_id", "manifest_nodes": "resource_type",
        }.get(kind, "dataset")  # fmt: skip
        changed = row.model_copy(update={field: self.text})
        return Found([Row("r:1", "link", changed)], 1)

    def manifest(self) -> Found[Row]:
        row = Gate(FIXTURES, "INC-0001").evidence().manifest_nodes[1]
        return Found([Row("r:1", "link", row.model_copy(update={"columns": (self.text,)}))], 1)

    def lineage_keys(self, *_: object) -> Found[EventKey]:
        return Recorded(Gate(FIXTURES, "INC-0001")).lineage_keys()

    def lineage_events(self, keys: Sequence[EventKey]) -> list[Row]:
        rows = Recorded(Gate(FIXTURES, "INC-0001")).lineage_events(keys)
        planted = {"inputs": (self.text,)}
        return [Row(row.id, row.link, row.data.model_copy(update=planted)) for row in rows]

    def findings(self) -> Found[Row]:
        return self.rows("finding_counts")

    def absent_tables(self) -> tuple[str, ...]:
        return (self.text,)


# Each way out of the collectors. A new one has to be added here.
WAYS_OUT: dict[str, Callable[[Collectors], object]] = {
    "list_runs": lambda c: c.list_runs(),
    "run_states": lambda c: c.run_states("d", "r"),
    "service_logs": lambda c: c.service_logs("s"),
    "read_log": lambda c: c.read_log(DBT, search="x"),
    "log_lines": lambda c: list(c.log_lines(DBT)),
    "step_runs": lambda c: c.step_runs(),
    "dataset_runs": lambda c: c.dataset_runs(),
    "missing_dates": lambda c: c.missing_dates(),
    "stream_landing": lambda c: c.stream_landing(),
    "stream_offsets": lambda c: c.stream_offsets(),
    "lineage": lambda c: c.lineage(COVERAGE, "upstream"),
    "run_lineage": lambda c: c.run_lineage(TRANSFORM, RUN),
    "finding_counts": lambda c: c.finding_counts(),
    "records": lambda c: [
        *(record for kind in TABLES for record in c.records(kind)),
        *c.records("manifest_nodes"),
        *c.records("lineage"),
        *c.records("finding_counts"),
    ],
    "absent_tables": lambda c: c.absent_tables(),
}


def test_every_way_out_is_known() -> None:
    ways = {name for name in vars(Collectors) if not name.startswith("_")}
    assert ways - set(WAYS_OUT) == {"now"}  # A time, so it has no text to clean.
    assert set(WAYS_OUT) < ways


@pytest.mark.parametrize("way", WAYS_OUT)
def test_every_text_passes_through_the_cleaning(way: str) -> None:
    assert SECRET in repr(WAYS_OUT[way](Collectors(Stub())))
    cleaned = Collectors(Stub(), clean=lambda text: text.replace(SECRET, "[removed]"))
    result = repr(WAYS_OUT[way](cleaned))
    assert "CANAR" not in result
    assert "[removed]" in result


class Planted(Stub):
    """A made-up value in every place that a backend fills, except ids and links."""

    def __init__(self, value: str) -> None:
        super().__init__(text=f"KeyError: '{value}'")

    def _records(self, *_: object) -> Found[Record]:
        return Found(super()._records().items, 1, notes=(self.text,), missing=self.text)

    runs = tasks = service_logs = _records

    def lines(self, _: object) -> Found[RawLine]:
        detail = [{"exc_type": "ValueError", "exc_value": self.text}]
        texts = [
            self.text,
            json.dumps({"timestamp": self.text, "event": f"ERROR {self.text}"}),
            json.dumps({"event": "x", "error_detail": detail, "reason": self.text}),
            f"event=step_failed error_type=x message={json.dumps(self.text)}",
        ]
        found = [RawLine(f"l:{n}", "link", text) for n, text in enumerate(texts, start=1)]
        return Found(found, notes=(self.text,))


@pytest.mark.parametrize("way", WAYS_OUT)
@pytest.mark.parametrize("value", VALUES)
def test_no_planted_value_gets_out(way: str, value: str) -> None:
    assert value in repr(WAYS_OUT[way](Collectors(Planted(value), clean=str)))
    result = repr(WAYS_OUT[way](Collectors(Planted(value))))
    assert "[removed:" in result
    assert not [part for part in value.split() if len(part) > 2 and part in result]


def test_a_collector_that_goes_around_the_cleaning_is_found() -> None:
    class Around(Collectors):
        def list_runs(self, dag_id: str | None = None, state: str | None = None) -> Result:
            return Result(tuple(self._backend.runs(dag_id, state).items), ())

    assert VALUES[0] in repr(WAYS_OUT["list_runs"](Around(Planted(VALUES[0]))))


def test_an_id_or_a_link_with_a_value_is_not_shown_and_not_changed() -> None:
    good, value = Record("r:1", "x/r:1", {"n": 1}), VALUES[-1]
    records = [good, Record(f"r:{value}", "x", {}), Record("r:3", f"x?by={value}", {})]
    stub = Stub()
    stub.runs = lambda *_: Found(records, 3)
    result = Collectors(stub).list_runs()
    assert result.items == (good,)
    assert "2 records have a value in the id that may not be shown" in result.left_out

    for line in (RawLine(f"logs/{value}:2", "x", "b"), RawLine("l:2", f"x/{value}.log:2", "b")):
        stub.lines = lambda _, line=line: Found([RawLine("l:1", "x:1", "a"), line])
        log = Collectors(stub).read_log(DBT)
        assert not log.lines and "the name of this log holds a value" in log.missing
        with pytest.raises(LookupError, match="may not be shown") as error:
            list(Collectors(stub).log_lines(DBT))
        assert value not in repr(error.value)
    stub.lines = lambda _: Found(missing=f"no log of '{value}'")
    assert Collectors(stub).read_log(DBT).missing == "no log of '[removed:key]'"
    with pytest.raises(LookupError, match=r"no log of .\[removed:key"):
        Collectors(stub).log_lines(DBT)


@pytest.mark.parametrize("form", ["the login is {}", "sessionid={}", "password%3D{}", "got ' {} x"])
def test_a_secret_in_a_newer_form_gets_out_nowhere(form: str) -> None:
    backend = Planted("x")
    backend.text = f"ERROR {form.format(GENERATED)}"
    for way in WAYS_OUT.values():
        assert GENERATED in repr(way(Collectors(backend, clean=str)))
        assert GENERATED not in repr(way(Collectors(backend)))
    backend.lines = lambda _: Found(missing=backend.text)
    with pytest.raises(LookupError, match=r"\[removed:") as error:
        Collectors(backend).log_lines(DBT)
    assert GENERATED not in str(error.value)


def test_a_trace_and_a_recording_hold_no_planted_value(incidents: Path) -> None:
    planted = " ".join(f"KeyError: '{value}'" for value in VALUES)
    planted += f" the login is {GENERATED}, creds=hunter9x"
    planted_values = (*VALUES, GENERATED, "hunter9x")
    message = json.dumps(f"dbt build failed: {planted}")
    line = f"event=step_failed error_type=x message={message}"

    def plant(text: str) -> str:
        return text + f"{planted}\n" + json.dumps({"event": line}) + "\n"

    edit(incidents, "INC-0001", "logs/dbt_build-1.log", plant)
    edit(incidents, "INC-0001", "logs.jsonl", lambda t: t.replace('lines": 5', 'lines": 7'))
    edit(incidents, "INC-0001", "airflow_runs.jsonl", lambda t: t.replace(TRANSFORM, VALUES[-1]))
    evidence = incidents / "incidents" / "INC-0001" / "evidence"
    assert all(value in everything_in(evidence) for value in planted_values)

    collectors = recorded("INC-0001", incidents)
    log = collectors.read_log(DBT)
    call = {"kind": "call", "tool": "read_log", "input": {}, "result": repr(log), "is_error": False}
    trace = Conversation.model_validate_json(
        json.dumps({"ended": "limit", "error": None, "seconds": 1, "requests": [], "steps": [call]})
    ).model_dump_json()
    assert "[removed:value]" in trace

    runs = collectors.list_runs().items[::-1]
    written = "".join(f"{json.dumps(run.fields)}\n" for run in runs)
    (evidence / "airflow_runs.jsonl").write_text(written)
    lines = [line.text for line in collectors.log_lines(DBT)]
    (evidence / "logs" / "dbt_build-1.log").write_text("".join(f"{line}\n" for line in lines))
    for value in planted_values:
        assert value not in trace and value not in everything_in(evidence)
    again = recorded("INC-0001", incidents)
    assert [line.text for line in again.log_lines(DBT)] == lines
    assert [run.fields for run in again.list_runs().items] == [run.fields for run in runs[::-1]]


def everything_in(folder: Path) -> str:
    return "".join(path.read_text() for path in folder.rglob("*") if path.is_file())


def test_a_cut_does_not_hide_a_value_from_the_cleaning() -> None:
    def clean(text: str) -> str:
        return text.replace(SECRET, "[removed]")

    for start in (995, MAX_TEXT - 5):  # Across the cut and the limit.
        stub = Stub(text="a" * start + SECRET + "b" * 50)
        stub.lines = lambda _, text=stub.text: Found([RawLine("l:1", "link", text)])
        collectors = Collectors(stub, clean=clean)
        for way in WAYS_OUT.values():
            assert "CANARY" not in repr(way(collectors))


def log_of(*texts: str, clean: Callable[[str], str] = redact) -> list[tuple[str | None, str]]:
    stub = Stub()
    stub.lines = lambda _: Found([RawLine(f"l:{n}", "x", t) for n, t in enumerate(texts)])
    return [(line.time, line.text) for line in Collectors(stub, clean=clean).log_lines(DBT)]


def test_a_line_reaches_the_cleaning_as_a_whole_or_not_at_all() -> None:
    seen: list[str] = []

    def clean(text: str) -> str:
        seen.append(text)
        return redact(text)

    most, over = "x" * MAX_TEXT, "y" * (MAX_TEXT + 1)
    lines = log_of(most, over, "KeyError: 'Maria Souza' in x", clean=clean)
    assert [text for _, text in lines] == [
        most, "[a line of 100,001 characters is not shown]", "KeyError: [removed:value] in x",
    ]  # fmt: skip
    assert most in seen and not any("yy" in text for text in seen)


def test_a_time_that_is_too_long_is_no_time() -> None:
    times = ["2" * 40, "2" * 41, "'a b' " * 6]  # The last one has 36, and its markers 96.
    lines = [json.dumps({"event": "ok", "timestamp": time}) for time in times]
    assert log_of(*lines) == [("2" * 40, "ok"), (None, "ok"), (None, "ok")]


def test_a_second_cleaning_of_a_line_changes_nothing() -> None:
    inner = '{"event": "ok", "n": 3}'
    halves = r"\u00" * 6 + r"\u0033" + "333341"  # Each reading opens one more, seven in all.
    fixed = (r"a \u00\u00341 b", inner, json.dumps({"event": inner}), halves)
    assert [text for _, text in log_of(*fixed)] == ["a A b", *["ok | n=3"] * 2, "[removed:value]"]
    pieces = [
        "\\", "\\u00", "\\u0041", "41", "u0034", "\\u00e3", "\\ud83d", "\\ude00", '{"event": "',
        inner, '"}', '", "x": "', "'", "Maria ", "\x1b", "[0m", "\x07", " ", '\\"', "cpf ", CPF,
    ]  # fmt: skip
    draw = random.Random(53)  # noqa: S311
    texts = ["".join(draw.choices(pieces, k=draw.randint(1, 8))) for _ in range(5_000)]
    texts += [json.dumps({"event": text}) for text in texts]
    once = [text for _, text in log_of(*texts)]
    assert [text for _, text in log_of(*once)] == once


def test_records_stop_at_the_limits_and_say_so() -> None:
    stub = Stub(count=120, text="x")
    result = Collectors(stub).list_runs()
    assert len(result.items) == stub.yielded == 50  # A live backend fetches no more pages.
    assert result.left_out == ("70 of 120 records are not shown",)

    long = Collectors(Stub(count=30, text="x" * 3000)).list_runs()
    assert sum(len(r.id) + len(str(r.fields)) for r in long.items) <= 20_000
    assert long.left_out == (
        "the result reached its limit of 20,000 characters",
        f"{30 - len(long.items)} of 30 records are not shown",
        f"{2 * len(long.items)} texts are cut at 1,000 characters",
    )
    more = Limits(records=1000, characters=10**9, text=10**6)
    assert Collectors(Stub(count=120, text="x" * 3000), more).list_runs().left_out == ()


NEED_A_RUN = ("list_runs", "run_states", "service_logs", "read_log", "log_lines")


def everything(root: Path, incident_id: str) -> str:
    """All that the collectors give for an incident."""
    collectors = recorded(incident_id, root)
    runs = collectors.list_runs()
    results: list[Result | LogResult] = [runs, collectors.service_logs("telemetry-bronze")]
    for run in runs.items:
        tasks = collectors.run_states(run.fields["dag_id"], run.fields["run_id"])
        results.append(tasks)
        for task in tasks.items:
            names = ("dag_id", "run_id", "task_id", "try_number")
            source = TaskSource(kind="task", **{name: task.fields[name] for name in names})
            results.append(collectors.read_log(source, search="CANARY"))
    others = [ask(collectors) for name, ask in WAYS_OUT.items() if name not in NEED_A_RUN]
    return repr([*results, collectors.read_log(STREAM), *others])


def test_the_canary_of_another_incident_and_of_the_answers_is_in_no_result(
    incidents: Path,
) -> None:
    shutil.copytree(FIXTURES / "answers", incidents / "evals" / "answers")
    for file in (incidents / "evals").rglob("*.json"):
        file.write_text(SECRET)
    edit(incidents, "INC-0002", "logs/bronze-1.log", lambda text: text.replace("step", SECRET))
    planted = f'"error_message": "{SECRET}-row"'
    edit(
        incidents, "INC-0002", "step_runs.jsonl",
        lambda text: text.replace('"error_message": null', planted),
    )  # fmt: skip
    assert SECRET not in everything(incidents, "INC-0001")
    other = everything(incidents, "INC-0002")
    assert SECRET in other.replace(f"{SECRET}-row", "") and f"{SECRET}-row" in other


def test_a_recording_is_read_only_through_the_gate() -> None:
    class Closed(Gate):
        def check(self, source: object, name: str) -> str:
            raise Refused(source)

    with pytest.raises(Refused):
        Recorded(Closed(FIXTURES, "INC-0001"))
