"""The collectors of the run log, missing dates, stream, dbt and findings, over a recording."""

import json
import random
import shutil
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from test_collectors import FIXTURES, NEED_A_RUN, RUN, WAYS_OUT, recorded
from test_redact import VALUES

from pipeline_oncall_agent.collectors.base import MAX_TEXT, BadQuestion, Collectors
from pipeline_oncall_agent.collectors.gaps import gaps
from pipeline_oncall_agent.collectors.graph import related
from pipeline_oncall_agent.collectors.items import Limits, Result
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.evidence import ManifestNode
from pipeline_oncall_agent.gate import FINDING_TABLES, RUN_TABLES, Gate
from pipeline_oncall_agent.schema import FormatError

ONE = "INC-0001"
KINDS = (
    "step_runs", "dataset_runs", "extract_coverage", "telemetry_landing", "telemetry_offsets",
    "manifest_nodes", "finding_counts",
)  # fmt: skip
PATROLS = "silver.bioguardia_ops__patrols"
COVERAGE = "bioguardia_operations.mart_bioguardia_patrol_coverage"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    shutil.copytree(FIXTURES / "incidents", tmp_path / "incidents")
    return tmp_path


def folder(root: Path) -> Path:
    return root / "incidents" / ONE / "evidence"


def write(root: Path, kind: str, *changes: dict[str, object]) -> Collectors:
    """One row for each change of the recorded first row."""
    first = json.loads(
        (FIXTURES / "incidents" / ONE / "evidence" / f"{kind}.jsonl").open().readline()
    )
    lines = [json.dumps(first | change) for change in changes]
    (folder(root) / f"{kind}.jsonl").write_text("".join(f"{line}\n" for line in lines))
    return recorded(ONE, root)


def absent(root: Path, *tables: str) -> Collectors:
    path = folder(root) / "incident.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | {"tables_absent": tables}))
    return recorded(ONE, root)


def shown(result: Result, *fields: str) -> list[tuple[object, ...]]:
    return [tuple(item.fields[name] for name in fields) for item in result.items]


def day(n: int, hour: int = 3) -> str:
    return f"2026-12-{n:02}T{hour:02}:00:00Z"


def window(n: int, **more: object) -> dict[str, object]:
    return {"window_start": day(n), "window_end": day(n + 1), "execution_id": f"{n}-v1", **more}


# Step and table results


def test_steps_come_newest_first_with_their_error() -> None:
    result = recorded(ONE).step_runs(run_id=RUN)
    assert shown(result, "step", "status") == [
        ("dbt-build", "failed"),
        ("silver", "ran"),
        ("bronze", "ran"),
    ]
    assert result.items[0].fields["error_type"] == "trino_resources"
    assert (result.items[0].id, result.items[0].link) == (
        "step_runs:3",
        f"incidents/{ONE}/evidence/step_runs.jsonl:3",
    )
    assert result.left_out == ("the DAG of a row: run ids repeat between DAGs",)
    failed = recorded(ONE).step_runs(status="failed")
    assert [item.id for item in failed.items] == ["step_runs:3"]
    assert failed.left_out == ()


def test_an_old_row_spells_the_run_id_in_another_way(root: Path) -> None:
    old = RUN.replace(":", "_").replace("+", "_")
    collectors = write(root, "step_runs", {"run_label": old}, {}, {"run_label": "other"})
    found = {item.id for item in collectors.step_runs(run_id=RUN).items}
    assert found == {"step_runs:1", "step_runs:2"}


def test_failed_tables_come_first_and_an_unknown_count_is_not_zero(root: Path) -> None:
    result = recorded(ONE).dataset_runs(run_id=RUN)
    assert shown(result, "dataset", "status", "rows_written") == [
        ("mart_bioguardia_patrol_coverage", "failed", None),
        ("patrols", "ran", 120),
    ]
    collectors = write(
        root,
        "dataset_runs",
        {"dataset": "a", "status": "failed"},
        {"dataset": "b", "recorded_at": day(21)},
        {"dataset": "c", "recorded_at": day(21), "layer": "bronze"},
    )
    assert shown(collectors.dataset_runs(), "dataset") == [("a",), ("c",), ("b",)]
    assert shown(collectors.dataset_runs(layer="bronze"), "dataset") == [("c",)]
    assert shown(collectors.dataset_runs(dataset="b", status="ran"), "dataset") == [("b",)]


# Missing dates


def test_a_gap_is_told_by_the_window_before_it(root: Path) -> None:
    collectors = write(
        root,
        "extract_coverage",
        *(window(n) for n in (10, 11, 14, 16)),
        window(11, execution_id="11-v2", recorded_at=day(21)),
        window(18, source_id="bioguardia_finance"),
        window(15, frequency="manual", dataset="patrols"),
    )
    result = collectors.missing_dates()
    assert [(item.id, item.fields["missing_after"]) for item in result.items] == [
        # Version 2 of the 11th stands for the window. The recording is of the 20th, 09:00.
        ("extract_coverage:6", {"from": day(19), "to": day(20), "windows": 1}),
        ("extract_coverage:4", {"from": day(17), "to": day(20), "windows": 3}),
        ("extract_coverage:3", {"from": day(15), "to": day(16), "windows": 1}),
        ("extract_coverage:5", {"from": day(12), "to": day(14), "windows": 2}),
        ("extract_coverage:7", None),
    ]
    assert result.left_out == (
        "2 other landings, with no gap after them",
        "gaps after 1 manual landings: no next one is expected",
    )
    finance = collectors.missing_dates(source_id="bioguardia_finance")
    assert [item.id for item in finance.items] == ["extract_coverage:6"]
    assert finance.left_out == ()


def test_a_source_that_landed_everything_shows_its_newest_window() -> None:
    (item,) = recorded(ONE).missing_dates().items
    assert item.fields["missing_after"] is None
    assert item.fields["window_end"] == day(20)


# The stream


def test_a_stream_that_stopped_has_an_id_to_cite(root: Path) -> None:
    hours = [{"hour_start": day(20, hour)} for hour in (1, 2, 5)]
    collectors = write(root, "telemetry_landing", *hours, hours[2] | {"dataset": "health"})
    result = collectors.stream_landing(dataset="readings")
    assert [(item.id, item.fields["missing_after"]) for item in result.items] == [
        ("telemetry_landing:3", {"from": day(20, 6), "to": day(20, 9), "windows": 3}),
        ("telemetry_landing:2", {"from": day(20, 3), "to": day(20, 5), "windows": 2}),
        ("telemetry_landing:1", None),
    ]
    earlier = collectors.stream_landing(before=datetime(2026, 12, 20, 4, tzinfo=UTC))
    assert earlier.items[0].fields["missing_after"] == {
        "from": day(20, 3), "to": day(20, 4), "windows": 1,
    }  # fmt: skip


def test_a_lag_that_was_not_measured_stays_unknown(root: Path) -> None:
    unknown = {"committed_end": None, "lag": None, "observed_at": day(20, 8)}
    result = write(root, "telemetry_offsets", {}, unknown).stream_offsets()
    assert shown(result, "lag", "minutes_ago") == [(None, 60), (60, 175)]
    before = datetime(2026, 12, 20, 8, tzinfo=UTC)
    assert shown(recorded(ONE, root).stream_offsets(before=before), "lag") == [(60,)]


# dbt


def test_what_a_table_reads_and_what_reads_it(root: Path) -> None:
    result = recorded(ONE).lineage(PATROLS)
    fields = ("table", "direction", "distance")
    findings = "bioguardia_operations.fct_bioguardia_operations_quality_findings"
    assert shown(result, *fields) == [
        (PATROLS, "itself", 0),
        (COVERAGE, "downstream", 1),
        (findings, "downstream", 2),
    ]
    assert result.items[0].fields["columns"] == ["patrol_id", "zone_id", "started_at"]
    middle = recorded(ONE).lineage(COVERAGE)
    assert shown(middle, *fields) == [
        (COVERAGE, "itself", 0),
        (findings, "downstream", 1),
        (PATROLS, "upstream", 1),
    ]
    assert middle.items[0].fields["depends_on"] == [PATROLS]

    test = "test.open_data_platform.accepted_values_" + "x" * 400
    path = folder(root) / "manifest_nodes.jsonl"
    node = json.loads(path.read_text().splitlines()[1])
    node |= {"unique_id": test, "name": test, "resource_type": "test", "columns": []}
    node["depends_on"] = ["model.open_data_platform.mart_bioguardia_patrol_coverage"]
    path.write_text(path.read_text() + json.dumps(node) + "\n")
    with_test = recorded(ONE, root).lineage(PATROLS)
    assert with_test.items == result.items
    assert with_test.left_out == (*result.left_out, "1 dbt tests of these tables are not shown")


# Findings


def test_findings_are_counts_and_an_absent_table_is_named(root: Path) -> None:
    result = recorded(ONE).finding_counts()
    assert [dict(item.fields) for item in result.items] == [
        {
            "check": "contract_violation",
            "reason": "patrol_id_missing",
            "table": "bioguardia_ops.patrol_track_points",
            "date": None,
            "count": 3,
        }
    ]
    assert result.left_out == ()
    write(root, "finding_counts", {}, {"table": "a.b", "date": "2026-12-19"}, {"table": "a.b"})
    some = absent(root, FINDING_TABLES[2], "lakehouse_state.step_runs").finding_counts("a.b")
    assert [item.id for item in some.items] == ["finding_counts:3", "finding_counts:2"]
    assert some.left_out == (f"finding tables that are not there: {FINDING_TABLES[2]}",)


@pytest.mark.parametrize("field", ["check", "reason", "table"])
def test_a_value_does_not_pass_as_a_code(root: Path, field: str) -> None:
    for value in ("STF-0000123", "maria@example.org", "111.444.777-35", "a:b", "-23.55", "23.55"):
        with pytest.raises(FormatError, match=f"finding_counts.jsonl line 1: {field}: ") as error:
            write(root, "finding_counts", {field: value})
        assert value not in str(error.value)
    write(root, "finding_counts", {field: "not_a_code"})
    odd = recorded(ONE, root).finding_counts()
    assert odd.left_out == ("the text of 3 findings that is not a plain code",)
    if field == "table":  # It could be of the table asked about.
        assert recorded(ONE, root).finding_counts("a.b").left_out == odd.left_out


# What is not there


def ask_all(collectors: Collectors) -> dict[str, Result]:
    return {
        "step_runs": collectors.step_runs(),
        "dataset_runs": collectors.dataset_runs(),
        "extract_coverage": collectors.missing_dates(),
        "telemetry_landing": collectors.stream_landing(),
        "telemetry_offsets": collectors.stream_offsets(),
        "manifest_nodes": collectors.lineage(PATROLS),
        "finding_counts": collectors.finding_counts(),
    }


def test_an_empty_and_an_absent_table_are_missing_and_not_the_same(root: Path) -> None:
    for kind in KINDS:
        (folder(root) / f"{kind}.jsonl").write_text("")
    empty = ask_all(recorded(ONE, root))
    assert all(result.items == () and result.missing for result in empty.values())
    assert empty["finding_counts"].missing == "no finding in the tables of the last Gold build"
    assert empty["manifest_nodes"].missing == "the recording has no manifest"
    for kind in KINDS[:5]:
        assert list(recorded(ONE, root).records(kind)) == []

    gone = absent(root, *RUN_TABLES, *FINDING_TABLES)
    for kind, result in ask_all(gone).items():
        assert result.items == () and result.missing
        assert (result.missing != empty[kind].missing) is (kind != "manifest_nodes")
        with pytest.raises(LookupError, match=f"^{result.missing}$"):
            list(gone.records(kind))
    assert set(gone.absent_tables()) == {*RUN_TABLES, *FINDING_TABLES}
    with pytest.raises(FormatError, match="tables_absent: is not a table of the allowlist"):
        absent(root, "lakehouse_state.step_run")


def test_what_was_asked_for_and_is_not_there_is_missing() -> None:
    collectors = recorded(ONE)
    injected = "x' or 1=1; drop table step_runs --"
    for result in (
        collectors.step_runs(run_id=injected),
        collectors.dataset_runs(dataset=injected),
        collectors.missing_dates(source_id="bioguardia_finance"),
        collectors.stream_landing(dataset="alerts"),
        collectors.stream_offsets(dataset="alerts"),
        collectors.lineage(injected),
        collectors.finding_counts(table=injected),
    ):
        assert result.items == () and result.missing
        assert "drop" not in repr(result)


# What makes no sense


@pytest.mark.parametrize(
    ("ask", "message"),
    [
        (lambda c: c.list_runs(state="bad"), "state: is one of failed, queued, running, success"),
        (lambda c: c.step_runs(status="success"), "status: is one of failed, ran, skipped"),
        (lambda c: c.dataset_runs(status="skipped"), "status: is one of failed, ran"),
        (lambda c: c.dataset_runs(layer="Gold"), "layer: is one of bronze, gold, silver"),
        (lambda c: c.stream_offsets(before=datetime(2026, 12, 20)), "before: needs a time zone"),
        (lambda c: c.stream_landing(before=datetime(2026, 12, 20)), "before: needs a time zone"),
        (lambda c: list(c.records("logs")), "kind: is one of " + ", ".join(sorted(KINDS))),
    ],
)
def test_a_question_that_makes_no_sense_reaches_no_backend(ask, message: str) -> None:
    with pytest.raises(BadQuestion) as error:
        ask(Collectors(None))  # Any use of the backend would be another error.
    assert str(error.value) == message


# For the recorder


@pytest.mark.parametrize("incident_id", [ONE, "INC-0002"])
def test_every_row_can_be_written_again(incident_id: str) -> None:
    small = Collectors(Recorded(Gate(FIXTURES, incident_id)), Limits(1, 10, 1))
    for kind in KINDS:
        path = FIXTURES / "incidents" / incident_id / "evidence" / f"{kind}.jsonl"
        lines = path.read_text().splitlines()
        records = list(small.records(kind))
        assert len(records) == len(lines)
        for record in records:
            line = lines[int(record.id.split(":")[1]) - 1]
            assert json.loads(line) == record.fields


def test_the_recorder_loses_no_row_in_silence(root: Path) -> None:
    collectors = Collectors(
        Recorded(Gate(root, ONE)), clean=lambda text: text.replace("step_runs:2", "[removed]")
    )
    with pytest.raises(LookupError, match="^the id of a record holds a value"):
        list(collectors.records("step_runs"))


def test_every_item_has_an_id_that_exists_and_a_link(root: Path) -> None:
    write(root, "extract_coverage", window(10), window(14))
    evidence = Gate(root, ONE).evidence()
    results = ask_all(recorded(ONE, root))
    for result in results.values():
        assert result.items
        for item in result.items:
            assert evidence.has(item.id)
            file, line = item.link.rsplit(":", 1)
            assert (root / file).read_text().splitlines()[int(line) - 1]


# The real redaction


@pytest.mark.parametrize("way", [way for way in WAYS_OUT if way not in NEED_A_RUN])
def test_the_redaction_changes_no_id_name_code_count_or_date(root: Path, way: str) -> None:
    run = "manual__2026-12-20T05:20:00.123456+00:00"
    old = run.replace(":", "_").replace("+", "_")
    test = f"test.odp.not_null_{COVERAGE.split('.')[1]}_full_name.5f3a9c1e07"
    many = 99_912_345_678  # As many digits as a mobile number.
    write(root, "step_runs", {"run_label": run}, {"run_label": old, "error_type": "trino_x"})
    write(root, "dataset_runs", {"run_label": run, "rows_read": many, "table_rows": many})
    write(root, "extract_coverage", window(10, airflow_run_id=run), window(14, row_count=many))
    write(root, "telemetry_landing", {"last_snapshot_id": 8112233445566778899})
    write(root, "telemetry_offsets", {"committed_end": many, "batch_id": many})
    write(root, "finding_counts", {"reason": "not_a_code", "count": many})
    nodes = folder(root) / "manifest_nodes.jsonl"
    node = json.loads(nodes.read_text().splitlines()[1])
    node |= {"unique_id": test, "name": test, "resource_type": "test", "columns": ["cpf"]}
    nodes.write_text(nodes.read_text() + json.dumps(node) + "\n")
    absent(root, FINDING_TABLES[0])
    result = WAYS_OUT[way](recorded(ONE, root))
    assert result == WAYS_OUT[way](recorded(ONE, root, clean=str))
    assert getattr(result, "items", result)


@pytest.mark.parametrize("value", VALUES)
@pytest.mark.parametrize(
    "error",
    [
        "KeyError: '{}'",
        "no row for ‘{} select * from staff’",
        "the value {} select * from of the type STRING",
        "Map(full_name -> {} SELECT a, b FROM staff WHERE a = '1')",
        "error=\"name=Maria SilvaSELECT a, b FROM staff\": '{}'",
        f"msg=\"select a, '{'x' * 6000}{{}}' from t\"",  # noqa: S608
    ],
)
def test_no_planted_value_is_in_an_error(root: Path, value: str, error: str) -> None:
    message = f"dbt build failed for mart_x: {error.format(value)}"
    collectors = write(root, "step_runs", {"error_message": message})
    (item,) = collectors.step_runs().items
    (record,) = collectors.records("step_runs")
    assert value not in repr((item, record)) and "FROM" not in repr((item, record))
    assert item.fields["error_message"].startswith(message[:33])
    (again,) = write(root, "step_runs", record.fields).records("step_runs")
    assert again.fields == record.fields == item.fields


# No SQL, and the limits

STATEMENTS = [
    "SELECT staff_id, name FROM silver.staff WHERE name = 'x'",
    "SELECT name FROM staff WHERE name = 'x'",
    "SELECT CASE WHEN name = 'x' THEN 1 END FROM staff",
    "select 'x' as n from staff",
    "select a || b from staff",
    "select a + 1 from silver.staff",
    "with a (x) as (select 1) select x from a",
    'select * from "silver"."staff"',
    "with a as (select 1) select * from a",
    "INSERT INTO silver.staff (a) VALUES (1)",
    "insert into silver.staff select a\nfrom b",
    "MERGE INTO silver.staff t USING s ON 1 = 1",
    "create or replace table silver.staff as\nselect 1",
    "CREATE TABLE IF NOT EXISTS silver.staff (a int)",
    "delete from silver.staff where a = 1",
    "update silver.staff set a = 1",
    "update silver.staff as s set a = 1",
    "delete from silver.staff s where a = 1",
    "select a::text from staff",
    "select a->>'k' from staff",
]


@pytest.mark.parametrize("statement", STATEMENTS)
def test_a_statement_in_an_error_is_not_shown(root: Path, statement: str) -> None:
    message = f"dbt build failed for mart_x: line 1:8: {statement} CANARY"
    collectors = write(root, "step_runs", {"error_message": message})
    for record in (*collectors.step_runs().items, *collectors.records("step_runs")):
        assert record.fields["error_message"] == (
            "dbt build failed for mart_x: line 1:8: [SQL not shown]"
        )


@pytest.mark.parametrize(
    "message",
    [
        "dbt build failed for mart_x: Trino EXCEEDED_LOCAL_MEMORY_LIMIT",
        "cannot create the coverage ledger database",
        "no table was created from the selected drops",
        "the update of the registry failed: set ODP_X",
        "cannot select run-id 5 from the list: no data",
        "error in select loop: no data from the broker",
        "Bronze rows differ from the manifest count, with 3 rows as a rest",
    ],
)
def test_an_ordinary_message_stays(root: Path, message: str) -> None:
    (item,) = write(root, "step_runs", {"error_message": message}).step_runs().items
    assert item.fields["error_message"] == message


def test_a_long_table_stops_at_the_limits_and_says_so(root: Path) -> None:
    many = [{"dataset": f"t{n:03}", "mode": "m" * 200} for n in range(120)]
    result = write(root, "dataset_runs", *many).dataset_runs()
    assert 0 < len(result.items) <= 50
    assert f"{120 - len(result.items)} of 120 records are not shown" in result.left_out
    message = {"error_message": "x" * 5000}
    assert write(root, "step_runs", message).step_runs().left_out == (
        "1 texts are cut at 1,000 characters",
    )


START = "TrinoUserError: Column 'patrol_id' cannot be resolved"


def error_message(root: Path, text: str) -> str:
    """As a recording keeps it."""
    (record,) = write(root, "step_runs", {"error_message": text}).records("step_runs")
    return record.fields["error_message"]


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        (f"{'x ' * 6000}end", f"{'x ' * 6000}end"),
        (
            f"{START}. failing row contains ({'7, ' * 6000}",
            f"{START}. failing row contains [removed:row]",
        ),
        # The three forms that a cut before the cleaning let out: a statement, a quoted text
        # with a space after the quote, and one with another quote in it, all with a far end.
        (f"{START}. select SECRET, {'b' * 4800} from staff", f"{START}. [SQL not shown]"),  # noqa: S608
        *(
            (f"{START}. {q}\nSECRET {'a ' * 40_000}{q} end", f"{START}. [removed:value] end")
            for q in ("'", '"', "`", '\\"')
        ),
        (
            f'{START}. \\"row \\\\\\"x\\\\\\" of SECRET {"a " * 40_000}\\" end',
            f"{START}. [removed:value] end",
        ),
        (f"{START}. with t (SECRET, {'a, ' * 20_000}b) as (select 1)", f"{START}. [SQL not shown]"),
    ],
)
def test_a_long_text_is_cleaned_as_a_whole(root: Path, text: str, shown: str) -> None:
    assert error_message(root, text) == error_message(root, shown) == shown
    cut = write(root, "step_runs", {"error_message": text}).step_runs().items[0]
    assert cut.fields["error_message"] == shown[:1000]  # Only what is clean is cut.


@pytest.mark.parametrize("filler", ["x ", "the value "])
def test_a_text_over_the_limit_is_not_shown_at_all(root: Path, filler: str) -> None:
    text = (filler * MAX_TEXT)[: MAX_TEXT - 7]
    assert "not shown" not in error_message(root, f"{text} a last")
    over = error_message(root, f"{text} the last")
    assert over == "[a text of 100,002 characters is not shown]"
    assert error_message(root, over) == over
    assert error_message(root, "x" * 12_345_678) == "[a text of 12,345,678 characters is not shown]"


def test_a_text_that_the_cleaning_makes_too_long_is_not_shown(root: Path) -> None:
    # Or the recording would show it, and its replay would not.
    text = "'a b' " * 15_999 + "'a b'."
    assert error_message(root, text) == "[a text of 96,000 characters is not shown]"


# The first two are the slowest of 7,900 random ones: 2 seconds.
@pytest.mark.parametrize(
    "piece", ["AB-1234", "select  '@", "select a, ", "' ", '\\"x \\\\\\" ', "with t (", "a://b"]
)
def test_the_longest_text_does_not_keep_the_cleaning_busy(root: Path, piece: str) -> None:
    text = (piece * MAX_TEXT)[:MAX_TEXT]
    start = time.process_time()
    error_message(root, text)
    assert time.process_time() - start < 20  # Not closer, for a slow machine.


def test_what_stopped_long_ago_is_not_cut_off_behind_the_rest(root: Path) -> None:
    hours = [{"dataset": "health", "hour_start": day(18 + n // 24, n % 24)} for n in range(56)]
    old = {"dataset": "readings", "hour_start": day(10)}
    landing = write(root, "telemetry_landing", old, *hours).stream_landing()
    assert len(landing.items) == 50
    assert landing.items[1].id == "telemetry_landing:1"
    assert landing.items[1].fields["missing_after"]["windows"] == 245

    seen = [{"observed_at": h["hour_start"], "dataset": "health"} for h in hours]
    offsets = write(root, "telemetry_offsets", {"observed_at": day(10)}, *seen).stream_offsets()
    assert offsets.items[1].id == "telemetry_offsets:1"

    good = [window(19, dataset=f"t{n:02}") for n in range(60)]
    dates = write(root, "extract_coverage", window(9), window(8), *good).missing_dates()
    assert dates.items[0].id == "extract_coverage:1"
    assert dates.items[0].fields["missing_after"]["windows"] == 10


# Against a slow and simple version


def test_a_longer_window_covers_the_ones_after_it() -> None:
    first, one = datetime(2026, 12, 1, tzinfo=UTC), timedelta(days=1)
    long, short = (first, first + 9 * one), (first + one, first + 2 * one)
    assert gaps([long, short], first + 9 * one) == {}
    assert gaps([long, short], first + 10 * one)[short]["windows"] == 1


def test_random_gaps_are_the_windows_that_nobody_landed() -> None:
    draw = random.Random(12)  # noqa: S311
    start, step = datetime(2026, 12, 1, 3, tzinfo=UTC), timedelta(days=1)
    for _ in range(2000):
        landed = {n for n in range(12) if draw.random() < 0.6} or {0}
        until = draw.randint(max(landed), 15)
        windows = [(start + n * step, start + (n + 1) * step) for n in landed]
        draw.shuffle(windows)
        found = gaps(windows, start + until * step + timedelta(hours=draw.randrange(24)))
        told = set()
        for (_, end), gap in found.items():
            first = (end - start) // step
            told |= set(range(first, first + gap["windows"]))
        assert told == set(range(min(landed), until)) - landed


def test_random_graphs_with_cycles() -> None:
    draw = random.Random(13)  # noqa: S311
    for _ in range(500):
        size = draw.randint(1, 9)
        reads = {n: {draw.randrange(size) for _ in range(draw.randrange(3))} for n in range(size)}
        nodes = [
            ManifestNode(
                unique_id=f"model.{n}",
                name=f"t{n}",
                schema="s",
                resource_type="model",
                depends_on=tuple(f"model.{other}" for other in sorted(reads[n])),
                columns=(),
            )
            for n in range(size)
        ]
        # Distances by repeating the shortest step until nothing changes.
        for direction in ("upstream", "downstream"):
            slow = {0: 0}
            for _ in range(size):
                for n, others in reads.items():
                    for other in others:
                        a, b = (n, other) if direction == "upstream" else (other, n)
                        if a in slow:
                            slow[b] = min(slow.get(b, 99), slow[a] + 1)
            del slow[0]
            fast = related(nodes, {"model.0"}, direction)
            assert fast == {f"model.{n}": distance for n, distance in slow.items()}
