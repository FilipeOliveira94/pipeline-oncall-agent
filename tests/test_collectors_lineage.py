"""Lineage from the events of the platform and the dbt manifest, recorded and live."""

import datetime as dt
import json
import random
import re
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest
from platform_standin import Platform
from test_collectors import FIXTURES, TRANSFORM

from evals.recorder.collect import write_evidence
from evals.recorder.outcome import NotRecorded
from pipeline_oncall_agent.collectors.base import BadQuestion, Collectors
from pipeline_oncall_agent.collectors.items import Limits, Result
from pipeline_oncall_agent.collectors.lineage import run_in_key
from pipeline_oncall_agent.collectors.live import LINEAGE, MANIFEST
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.gate import Gate

ONE = "INC-0001"
RUN, LANDED = "scheduled__2026-12-20T05:00:00+00:00", "scheduled__2026-12-20T03:00:00+00:00"
OPS = "ingest_bioguardia_ops"
MART, COVERAGE = "bioguardia_operations.mart_patrols", "bioguardia_operations.mart_coverage"


def file(name: str, day: int = 19, version: int = 1) -> str:
    folder = f"export_date=2026-12-{day:02d}/export_version={version}"
    return f"odp-landing/bioguardia_ops/{folder}/{name}.csv.gz"


def raw(name: str, day: int = 19, version: int = 1, zone: str = "raw") -> str:
    date = f"2026-12-{day:02d}"
    return f"{zone}/bioguardia_ops/{name}/dt={date}/execution_id={date}-v{version}"


def table(layer: str, name: str) -> str:
    return f"{layer}.bioguardia_ops__{name}"


def event(step: str, hour: int, of: str | None = None, /, **more: object) -> dict[str, object]:
    """``of`` is <source>.<dataset>. The attempt starts at the hour."""
    source, dataset = of.split(".") if of else (None, None)
    kind = more.get("event_type", "FAIL" if more.get("error_type") else "COMPLETE")
    return {
        "event_type": kind,
        "event_time": f"2026-12-20T{hour:02d}:30:00.500Z",
        "dag_id": TRANSFORM,
        "run_id": RUN,
        "step": step,
        "attempt_started_at": f"2026-12-20T{hour:02d}:00:00.123Z",
        "source_id": source,
        "dataset": dataset,
        "status": {"COMPLETE": "ran", "FAIL": "failed", "START": None}[kind],
        "inputs": [],
        "outputs": [],
        "error_type": None,
    } | more


def landing(name: str, day: int = 19, version: int = 1, hour: int = 3, **more) -> dict[str, object]:
    made = {"inputs": [file(name, day, version)], "outputs": [raw(name, day, version)]}
    of = f"bioguardia_ops.{name}"
    return event("land-drop", hour, of, dag_id=OPS, run_id=LANDED, **(made | more))


def built(layer: str, name: str, *inputs: str, hour: int = 5, **more) -> dict[str, object]:
    made = {"inputs": list(inputs), "outputs": [table(layer, name)]}
    return event(layer, hour, f"bioguardia_ops.{name}", **(made | more))


def gold(name: str, *inputs: str, hour: int = 5, **more: object) -> dict[str, object]:
    made = {"inputs": list(inputs), "outputs": [name]}
    return event("dbt-build", hour, name, **(made | more))


def node(name: str, *reads: str, kind: str = "model") -> dict[str, object]:
    return {
        "unique_id": f"node.{name}", "name": name.split(".")[1], "schema": name.split(".")[0],
        "resource_type": kind, "depends_on": [f"node.{other}" for other in reads],
        "columns": ["zone_id"],
    }  # fmt: skip


CHAIN = [
    landing("patrols", outputs=[raw("patrols"), raw("patrols", zone="quarantine")]),
    landing("zones"),
    built("bronze", "patrols", raw("patrols"), raw("patrols", zone="quarantine")),
    built("bronze", "zones", raw("zones")),
    built("silver", "patrols", table("bronze", "patrols"), table("bronze", "zones")),
    gold(MART, table("silver", "patrols"), table("silver", "telemetry")),
]
NODES = [
    node("silver.bioguardia_ops__patrols", kind="source"),
    node("silver.bioguardia_ops__telemetry", kind="source"),
    node(MART, "silver.bioguardia_ops__patrols", "silver.bioguardia_ops__telemetry"),
    node(COVERAGE, MART),
]


FILES, RAWS = [file("patrols"), file("zones")], [raw("patrols"), raw("zones")]
DROP = FILES[0].replace("patrols.csv.gz", "_manifest.json")
RAW_ZONES = "raw/bioguardia_ops/zones"


def said(result: Result) -> str:
    """Without ids and links, which are not the same in a recording."""
    text = repr(([item.fields for item in result.items], result.left_out, result.missing))
    return text.replace("the recording has", "MinIO has").replace(" of a Gold build", "")


class Both:
    """The same events as a recording and on the live platform."""

    def __init__(self, root: Path, events: list, nodes: list) -> None:
        shutil.rmtree(root / "incidents", ignore_errors=True)
        shutil.copytree(FIXTURES / "incidents", root / "incidents")
        folder = root / "incidents" / ONE / "evidence"
        for name, rows in (("lineage", events), ("manifest_nodes", nodes)):
            (folder / f"{name}.jsonl").write_text("".join(f"{json.dumps(r)}\n" for r in rows))
        gate = Gate(root, ONE)
        self.recorded = Collectors(Recorded(gate))
        self.platform = Platform(gate.evidence())
        self.live = Collectors(self.platform.live(gate))

    def ask(self, ask: Callable[[Collectors], Result]) -> Result:
        """The recorded answer, which has to be the live one too."""
        recorded, live = ask(self.recorded), ask(self.live)
        assert said(recorded) == said(live)
        for result in (recorded, live):
            assert len({item.id for item in result.items}) == len(result.items)
        return recorded


@pytest.fixture
def both(tmp_path: Path) -> Callable[..., Both]:
    return lambda events=CHAIN, nodes=NODES: Both(tmp_path, events, nodes)


def shown(result: Result, *names: str) -> list[tuple[object, ...]]:
    return [tuple(item.fields.get(name) for name in names) for item in result.items]


# From the file to Gold


def test_from_gold_back_to_the_delivered_files(both) -> None:
    result = both().ask(lambda c: c.lineage(COVERAGE, "upstream"))
    silver, bronze = table("silver", "patrols"), table("bronze", "patrols")
    assert shown(result, "distance", "table", "from", "reads") == [
        (0, COVERAGE, "manifest", [MART]),
        (1, MART, "event", [silver, table("silver", "telemetry")]),
        (2, silver, "event", [bronze, table("bronze", "zones")]),
        (2, table("silver", "telemetry"), "manifest", []),
        (3, bronze, "event", [raw("patrols"), raw("patrols", zone="quarantine")]),
        (3, table("bronze", "zones"), "event", [raw("zones")]),
        (4, "quarantine/bioguardia_ops/patrols", "event", [file("patrols")]),
        (4, "raw/bioguardia_ops/zones", "event", [file("zones")]),
    ]  # fmt: skip
    assert result.items[6].fields["also_writes"] == ["raw/bioguardia_ops/patrols"]
    assert result.items[0].fields["columns"] == ["zone_id"]
    assert result.items[1].fields | {"reads": None} == {
        "table": MART, "distance": 1, "from": "event", "reads": None, "event_type": "COMPLETE",
        "event_time": "2026-12-20T05:30:00.500000Z", "run_id": RUN,
    }  # fmt: skip
    assert result.left_out == (
        "the columns of the other tables",
        f"{COVERAGE}: no event writes them, so they are from the manifest",
        f"{table('silver', 'telemetry')}: what these are made from is not known",
    )


def test_from_a_delivered_file_to_gold(both) -> None:
    result = both().ask(lambda c: c.lineage("raw/bioguardia_ops/zones", "downstream"))
    assert shown(result, "distance", "table", "reads") == [
        (0, "raw/bioguardia_ops/zones", []),
        (1, table("bronze", "zones"), [raw("zones")]),
        (2, table("silver", "patrols"), [table("bronze", "zones")]),
        (3, MART, [table("silver", "patrols")]),
        (4, COVERAGE, [MART]),
    ]


def test_ids_and_links_of_events(both) -> None:
    found = both()
    attempt = f"{TRANSFORM}/{run_in_key(RUN)}/dbt-build/2026-12-20T05:00:00.123Z"
    name = f"{attempt}/0001-COMPLETE-dbt-build.{MART}"
    [live, *_] = found.live.lineage(MART, "upstream").items
    assert (live.id, live.link) == (f"lineage:{name}", f"s3://{LINEAGE}{name}.json")
    [recorded, *_] = found.recorded.lineage(MART, "upstream").items
    assert (recorded.id, recorded.link) == (
        "lineage:6", f"incidents/{ONE}/evidence/lineage.jsonl:6"
    )  # fmt: skip


# Which event counts


def test_the_last_good_event_stands_beside_a_later_failure(both) -> None:
    silver = table("silver", "patrols")
    good, bad = [table("bronze", "patrols"), table("bronze", "zones")], [table("bronze", "patrols")]
    ends = [
        built("silver", "patrols", "silver.old", hour=4),
        built("silver", "patrols", *good, hour=5),
        built("silver", "patrols", *bad, hour=6, error_type="spark_error"),
        built("silver", "patrols", "silver.begun", hour=8, event_type="START"),
    ]
    fields = ("table", "event_type", "error_type", "reads")
    failed = (silver, "FAIL", "spark_error", bad)
    found = both(ends, []).ask(lambda c: c.lineage(silver, "upstream"))
    assert shown(found, *fields) == [failed, (silver, "COMPLETE", None, good)]
    # Good again, by hand and in another step.
    again = built("silver", "patrols", *good, hour=7, dag_id="make", step="silver-again")
    found = both([*ends, again], []).ask(lambda c: c.lineage(silver, "upstream"))
    assert shown(found, *fields) == [(silver, "COMPLETE", None, good)]


def test_a_run_that_had_nothing_to_write_does_not_hide_the_last_one_that_did(both) -> None:
    bronze = table("bronze", "zones")
    # Nor do the deliveries that it or a failed one read hide the one that the table has.
    landed = [landing("zones", day, hour=4) for day in range(20, 23)]
    read = [raw("zones", day) for day in range(20, 23)]
    empty = built("bronze", "zones", *read, hour=6, outputs=[])
    failed = [built("bronze", "zones", *read, hour=hour, error_type="x") for hour in (7, 8)]
    for more, kinds in (([empty], ["COMPLETE"]), ([empty, *failed], ["FAIL", "COMPLETE"])):
        result = both([*CHAIN, *landed, *more]).ask(lambda c: c.lineage(bronze, "upstream"))
        assert [i.fields["event_type"] for i in result.items if i.fields["distance"] == 0] == kinds
        assert result.items[-1].fields["reads"] == [file("zones")]


def test_the_landings_of_what_bronze_read_and_the_newest_one(both) -> None:
    days = [landing("zones", day, hour=day - 10) for day in range(11, 20)]
    refused = landing("zones", 19, 2, hour=20, error_type="input_rejected")
    old = built("bronze", "zones", raw("zones", 12), hour=10)
    asked = lambda c: c.lineage(table("bronze", "zones"), "upstream")  # noqa: E731
    again = landing("zones", 12, hour=15, error_type="terminated")
    result = both([*days, old, refused, again], []).ask(asked)
    assert shown(result, "event_type", "reads") == [
        ("COMPLETE", [raw("zones", 12)]),
        ("FAIL", [file("zones", 19, 2)]),
        ("FAIL", [file("zones", 12)]),
        ("COMPLETE", [file("zones", 19)]),
        ("COMPLETE", [file("zones", 12)]),
    ]
    # A full rebuild reads all of them: a number, and the landings of the newest three.
    nine = range(4, 13)  # Version 10 comes after 9.
    whole = built("bronze", "zones", *(raw("zones", 19, n) for n in nine), hour=21)
    result = both([*(landing("zones", 19, n, hour=n) for n in nine), whole], []).ask(asked)
    first, last = (raw("zones", 19, n).split("zones/")[1] for n in (4, 12))
    assert shown(result, "reads") == [
        ([f"raw/bioguardia_ops/zones: 9 deliveries, {first} to {last}"],),
        *(([file("zones", 19, n)],) for n in (12, 11, 10)),
    ]


def test_a_later_failure_that_only_the_step_tells(both) -> None:
    drop = {"dag_id": OPS, "outputs": [raw("patrols", 20), raw("zones", 20)]}
    rejected = event("wait-for-drop", 20, error_type="input_rejected", inputs=[DROP], **drop)
    stopped = event("land-drop", 21, error_type="terminated", inputs=FILES, **drop)
    good = [RAW_ZONES, "COMPLETE", [file("zones")]]
    for failed, inputs in ((rejected, [DROP]), (stopped, FILES)):
        for asked in (RAW_ZONES, table("bronze", "zones")):
            result = both([*CHAIN, failed], []).ask(lambda c, a=asked: c.lineage(a, "upstream"))
            ends = [list(one) for one in shown(result, "table", "event_type", "reads")]
            assert ends[-2:] == [[RAW_ZONES, "FAIL", inputs], good]
            assert "also_writes" not in result.items[-2].fields  # Patrols are not in this answer.
    # Of two only the later one, and none once the drop has landed.
    for more, errors in (([], ["terminated", None]), ([landing("zones", 20, hour=22)], [None] * 2)):
        found = both([*CHAIN, rejected, stopped, *more], [])
        result = found.ask(lambda c: c.lineage(RAW_ZONES, "upstream"))
        assert [item.fields.get("error_type") for item in result.items] == errors


def test_live_opens_only_what_it_shows(both) -> None:
    found = both([landing("zones", day, hour=day - 10) for day in range(11, 20)] + CHAIN[1:], [])
    found.platform.requests.clear()
    found.live.lineage(MART, "upstream")
    opened = [r for r in found.platform.requests if r.endswith(".json") and "lineage" in r]
    assert len(opened) == len(set(opened)) == len(CHAIN) - 1


# One run


TYPE_2 = [table("silver", "devices_scd2"), table("silver", "zones_scd2")]


@pytest.mark.parametrize(
    ("step", "inputs", "outputs", "error", "note"),
    [
        ("land-drop", FILES[:1], RAWS[:1], "input_rejected", None),
        ("land-drop", FILES, RAWS, "terminated", "which input is for which output"),
        ("wait-for-drop", [DROP], [], "drop_overdue", None),
        ("bronze", RAWS[:1], [table("bronze", "patrols")], "spark_error", None),
        ("silver-checks", [table("silver", "patrols")], [], "check_failed", None),
        ("silver-scd2", [table("bronze", "zones")], TYPE_2, "spark_error", "every table that"),
        ("stage-quarantine", [], ["gold_staging.quarantine_findings"], "s3_unavailable", None),
        ("dbt-build", [table("silver", "patrols")], [MART], "trino_user_error", None),
        ("dbt-build", [], [], "terminated", "its event names no table"),
    ],
)  # fmt: skip
def test_a_failed_step_shows_what_it_read_and_was_to_write(
    both, step, inputs, outputs, error, note
) -> None:
    failed = event(step, 6, inputs=inputs, outputs=outputs, error_type=error)
    good = [event("ensure-catalog", 7), *CHAIN]
    result = both([*good, failed]).ask(lambda c: c.run_lineage(TRANSFORM, RUN))
    first = result.items[0].fields
    assert (first["step"], first["event_type"], first["error_type"]) == (step, "FAIL", error)
    assert (first["inputs"], first["outputs"]) == (inputs, outputs)
    assert (note or "") in " ".join(result.left_out)
    assert bool(note) is bool(result.left_out)
    # Of the ones that went well only the steps, and how many datasets.
    assert shown(result, "step", "dataset")[1:] == [("ensure-catalog", None)]


def test_attempts_failed_datasets_and_a_step_without_an_end(both) -> None:
    bad = built("bronze", "zones", raw("zones"), hour=6, error_type="terminated")
    events = [
        event("bronze", 5, event_type="START"),
        built("bronze", "patrols", raw("patrols")),
        event("bronze", 6, event_type="START"),
        built("bronze", "patrols", raw("patrols"), hour=6),
        bad,
        event("bronze", 6, error_type="terminated", inputs=[raw("zones")]),
        event("bronze", 7, event_type="START"),
        built("bronze", "zones", raw("zones"), hour=7),
        event("bronze", 7),
        # The same run id in another DAG, and another one that has the same name in the key.
        event("bronze", 8, dag_id="make"),
        event("bronze", 9, run_id=run_in_key(RUN)),
    ]
    found = both(events)
    result = found.ask(lambda c: c.run_lineage(TRANSFORM, RUN))
    fields = ("event_type", "dataset", "attempt_started_at", "datasets_complete")
    hour = "2026-12-20T{:02d}:00:00.123000Z".format
    assert shown(result, *fields) == [
        ("FAIL", None, hour(6), 1),
        ("FAIL", "zones", hour(6), None),
        ("START", None, hour(5), 1),
        ("COMPLETE", None, hour(7), 1),
    ]
    assert "bronze ended: it still runs, was killed, or its events were lost" in result.left_out[0]
    other = found.ask(lambda c: c.run_lineage(TRANSFORM, run_in_key(RUN)))
    assert shown(other, *fields) == [("COMPLETE", None, hour(9), 0)]
    none = found.ask(lambda c: c.run_lineage(TRANSFORM, "other"))
    assert none.items == () and "deleted after about 30 days" in none.missing


# Gaps


def test_without_events_all_is_from_the_manifest(both) -> None:
    found = both([])
    none = found.ask(lambda c: c.run_lineage(TRANSFORM, RUN))
    result = found.ask(lambda c: c.lineage(MART, "upstream"))
    assert shown(result, "table", "from") == [
        (MART, "manifest"),
        (table("silver", "patrols"), "manifest"),
        (table("silver", "telemetry"), "manifest"),
    ]
    assert result.left_out[0] == (
        "the recording has no lineage event: all of this is from the dbt manifest"
    )
    assert "from is not known" in result.left_out[-1]
    found.platform.minio_fails = (404, "NoSuchBucket")
    assert found.live.run_lineage(TRANSFORM, RUN).missing == none.missing


def test_without_a_manifest_the_events_still_answer(both) -> None:
    found = both(nodes=[])
    found.platform.objects.pop(MANIFEST)
    result = found.ask(lambda c: c.lineage(MART, "upstream"))
    assert len(result.items) == 6 and {item.fields["from"] for item in result.items} == {"event"}
    assert "has no manifest: a table that no event writes is not known" in result.left_out[0]
    # A table that is only read, and one that nobody names.
    only = found.ask(lambda c: c.lineage(table("silver", "telemetry"), "upstream"))
    assert only.items == () and only.missing.startswith("nothing says what this table is")
    # What a failure does not name, the manifest may.
    for inputs in ([], ["not_a_name"]):
        failed = both([gold(MART, *inputs, error_type="terminated")])
        result = failed.ask(lambda c: c.lineage(MART, "upstream"))
        assert shown(result, "table", "from")[:3] == [
            (MART, "event"), (MART, "manifest"), (table("silver", "patrols"), "manifest"),
        ]  # fmt: skip
    below = found.ask(lambda c: c.lineage(table("silver", "telemetry"), "downstream"))
    assert shown(below, "table") == [(MART,)]
    assert found.ask(lambda c: c.lineage("a.b", "upstream")).items == ()


def test_a_model_that_is_no_table_is_passed_through(both) -> None:
    silver, hidden = table("silver", "patrols"), "internal.int_patrols"
    nodes = [
        node(silver, kind="source"), node(hidden, silver), node("internal.int_more", hidden),
        node(MART, "internal.int_more"),
    ]  # fmt: skip
    for events in ([], CHAIN[:5]):
        found = both(events, nodes)
        up = found.ask(lambda c: c.lineage(MART, "upstream"))
        assert shown(up, "table", "reads")[:2] == [
            (MART, [silver]),
            (silver, up.items[1].fields["reads"]),
        ]
        down = found.ask(lambda c: c.lineage(silver, "downstream"))
        assert shown(down, "table", "distance") == [(silver, 0), (MART, 1)]
        assert "int_" not in repr((up, down))


def test_what_is_lost_or_odd_is_counted_and_stops_a_recording(both, tmp_path: Path) -> None:
    def record(found: Both) -> None:
        folder = tmp_path / "new"
        shutil.rmtree(folder, ignore_errors=True)
        write_evidence(
            Collectors(found.platform.live(Gate(tmp_path, ONE)), Limits(10**9, 10**12, 10**9)),
            folder,
            ONE,
            "0.5.0",
        )

    found = both()
    record(found)
    assert (tmp_path / "new/lineage.jsonl").read_text().count("\n") == len(CHAIN)
    found.platform.objects[f"{LINEAGE}odd.txt"] = b""
    notes = found.live.lineage(MART, "upstream").left_out
    assert "1 other objects beside the lineage events" in notes
    with pytest.raises(LookupError, match="^1 other objects beside"):
        record(found)

    patrols = landing("patrols", outputs=[*CHAIN[0]["outputs"], "not_a_name"], hour=4)
    written = [COVERAGE, "not_a_name"]
    odd = both([*CHAIN, patrols, gold(COVERAGE, MART, "not_a_name", outputs=written)])
    result = odd.ask(lambda c: c.lineage(COVERAGE, "upstream"))
    assert "3 inputs or outputs whose name has an unknown form" in result.left_out
    # It is no table, so nothing is made from it.
    assert "not_a_name" not in repr(result.left_out)
    assert odd.ask(lambda c: c.lineage("not_a_name", "upstream")).missing.startswith("no lineage")
    with pytest.raises(NotRecorded) as error:
        record(odd)
    assert error.value.why == ("a lineage event has a name of an unknown form",)


def test_an_event_that_goes_away_while_it_is_read(both, monkeypatch) -> None:
    found = both()
    backend = found.live._backend
    names = backend._buckets.names

    def late(prefix: str) -> tuple[list[str], int]:
        listed = names(prefix)
        [gone] = [name for name in found.platform.objects if "silver.bioguardia" in name]
        del found.platform.objects[gone]
        return listed

    monkeypatch.setattr(backend._buckets, "names", late)
    notes = found.live.lineage(MART, "upstream").left_out
    assert notes[0].startswith("1 lineage events went away while they were read")


def test_an_event_of_another_form_is_counted_and_the_others_stay(both) -> None:
    found = both()
    [name] = [name for name in found.platform.objects if "silver.bioguardia" in name]
    # And an object named like the folder, and one with a time that no clock shows.
    found.platform.objects |= {name: b"{}", LINEAGE: b"", re.sub("T..:", "T99:", name): b"{}"}
    result = found.live.lineage(MART, "upstream")
    assert len(result.items) == 3 and "1 lineage events went" in result.left_out[1]
    assert result.left_out[0] == "2 other objects beside the lineage events"
    # A run whose events cannot be read is not one without events.
    found = both([event("bronze", 5)])
    found.platform.objects |= {k: b"{}" for k in found.platform.objects if LINEAGE in k}
    assert "1 lineage events went" in found.live.run_lineage(TRANSFORM, RUN).missing


def test_a_direction_is_one_of_two() -> None:
    with pytest.raises(BadQuestion, match="^direction: is one of downstream, upstream$"):
        Collectors(Recorded(Gate(FIXTURES, ONE))).lineage(MART, "sideways")


# Limits


def wide(files: int, marts: int) -> list[dict[str, object]]:
    """As wide as the walks that the platform measured, with names of their length."""
    names = [f"patrol_track_points_{n:02d}" for n in range(files)]
    events = [landing(name) for name in names]
    events += [built("bronze", name, raw(name)) for name in names]
    events += [built("silver", name, table("bronze", name)) for name in names]
    tops = [f"bioguardia_biodiversity.mart_bioguardia_species_activity_{n}" for n in range(marts)]
    silver = [table("silver", name) for name in names]
    events += [gold(top, *silver[n::marts]) for n, top in enumerate(tops)]
    return [*events, gold(MART, *tops)]


def reached(ask: Callable[[str], Result], start: str) -> tuple[str, int]:
    """All that comes out when the named tables are asked too, and how many questions it took."""
    waiting, asked, text = [start], set(), ""
    while waiting:
        asked.add(one := waiting.pop())
        result = ask(one)
        text += repr(result.items)
        further = [n.split(" and ")[0] for n in result.left_out if "To go on, ask about" in n]
        for note in further:
            waiting += [
                n for n in note.split("these: ")[1].split(", ") if n not in asked | {*waiting}
            ]
    return text, len(asked)


def test_the_files_of_the_widest_walk_are_reached(both) -> None:
    files = [file(f"patrol_track_points_{n:02d}") for n in range(13)]
    found = both(wide(13, 6), [])
    once = found.recorded.lineage(MART, "upstream")
    assert len(once.items) == 46 and all(name in repr(once.items) for name in files)
    first = repr(found.live.lineage(MART, "upstream").items)
    cut = [name for name in files if name not in first]
    text, questions = reached(lambda name: found.live.lineage(name, "upstream"), MART)
    assert cut and questions <= 1 + len(cut) and all(name in text for name in files)


def test_what_is_cut_right_beside_the_table_is_a_question_of_its_own(both) -> None:
    names = [f"s.t{n}" for n in range(10, 70)]
    found = both([gold(name, "s.top") for name in names] + [gold("s.low", *names)], [])
    for asked, way in (("s.low", "upstream"), ("s.top", "downstream")):
        note = found.recorded.lineage(asked, way).left_out[-1]
        assert asked not in note and "one of these: s.t" in note


def test_a_cut_answer_goes_on_downwards_too(both) -> None:
    tops = [f"bioguardia_biodiversity.mart_{n:03d}" for n in range(30)]
    ends = [f"bioguardia_shared.end_{n:03d}" for n in range(30)]
    events = [landing("zones"), built("bronze", "zones", raw("zones"))]
    events += [gold(top, table("bronze", "zones")) for top in tops]
    events += [gold(end, top) for end, top in zip(ends, tops, strict=True)]
    found = both(events, [])
    for source in (found.recorded, found.live):
        first = source.lineage("raw/bioguardia_ops/zones", "downstream")
        assert ends[-1] not in repr(first.items)
        text, _ = reached(
            lambda name, c=source: c.lineage(name, "downstream"), "raw/bioguardia_ops/zones"
        )
        assert all(name in text for name in (*tops, *ends))


# Random


def test_random_graphs_of_events_and_manifest(both) -> None:
    draw = random.Random(15)  # noqa: S311
    for _ in range(60):
        size = draw.randint(1, 8)
        names = [f"s.t{n}" for n in range(size)]
        reads = {name: draw.sample(names, draw.randint(0, min(3, size))) for name in names}
        by_event = {name for name in names if draw.random() < 0.5}
        events = [gold(name, *reads[name]) for name in names if name in by_event]
        # What the manifest says of a table with an event is not used.
        nodes = [node(n, *(names if n in by_event and reads[n] else reads[n])) for n in names]
        found = both(events, nodes)
        for direction in ("upstream", "downstream"):
            slow = {names[0]: 0}
            for _ in names:
                for reader, parents in reads.items():
                    for parent in parents:
                        a, b = (reader, parent) if direction == "upstream" else (parent, reader)
                        if a in slow:
                            slow[b] = min(slow.get(b, 99), slow[a] + 1)
            result = found.ask(lambda c, way=direction: c.lineage("s.t0", way))
            assert {f["table"]: f["distance"] for f in (i.fields for i in result.items)} == slow
            for item in result.items:
                assert (item.fields["from"] == "event") is (item.fields["table"] in by_event)
                kept = [
                    r for r in reads[item.fields["table"]] if direction == "upstream" or r in slow
                ]
                assert sorted(item.fields["reads"]) == sorted(kept)


def test_the_redaction_leaves_names_ids_and_links(both) -> None:
    draw = random.Random(16)  # noqa: S311
    for _ in range(3000):
        time = dt.datetime(2026, 1, 1, tzinfo=dt.UTC) + dt.timedelta(
            seconds=draw.randrange(10**8), microseconds=draw.choice([0, draw.randrange(10**6)])
        )
        run = f"{draw.choice(['scheduled', 'manual', 'asset_triggered'])}__{time.isoformat()}"
        day, version = f"{time:%Y-%m-%d}", draw.randint(1, 99)
        start = time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        for text in (
            f"s3://{LINEAGE}{TRANSFORM}/{run_in_key(run)}/bronze/{start}/{draw.randrange(10**4):04d}"
            "-COMPLETE-bronze.bioguardia_ops.patrols.json",
            f"odp-landing/bioguardia_ops/export_date={day}/export_version={version}/_manifest.json",
            f"raw/bioguardia_ops/patrols/dt={day}/execution_id={day}-v{version}",
            f"quarantine/olist/orders/dt={day}/execution_id={run}",
            f"raw/a/b: 9 deliveries, dt={day}/execution_id={day}-v1 to dt={day}/execution_id={run}",
        ):
            assert redact(text) == text
