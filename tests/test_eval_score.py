"""The scoring rules, on answers whose scores were worked out by hand before the scorer existed.

INC-0001 is a failure: `resource_exhausted` in the task `transform_lakehouse.dbt_build`, with two
affected tables and two facts. The first fact has three accepted ids, the second one has one.
INC-0002 is a healthy run with one fact.
"""

import json
from decimal import Decimal
from pathlib import Path

import pytest

from evals.incident_set import SetEntry, build_entry
from evals.score import Outcome, Score, score
from pipeline_oncall_agent.conversation import Conversation, Ended, Form
from pipeline_oncall_agent.schema import FormatError, parse

FIXTURES = Path(__file__).parent / "fixtures"
MART = "bioguardia_operations.mart_bioguardia_patrol_coverage"
FINDINGS = "bioguardia_operations.fct_bioguardia_operations_quality_findings"
OTHER = "silver.bioguardia_ops__patrols"
BUILD = {"kind": "task", "name": "transform_lakehouse.dbt_build"}
SILVER_TASK = {"kind": "task", "name": "transform_lakehouse.silver"}
TRINO = {"kind": "service", "name": "trino"}

FAILURE = build_entry(
    "INC-0001",
    "Why is patrol coverage old?",
    "injected",
    "direct",
    FIXTURES / "incidents",
    FIXTURES / "answers",
)
HEALTHY = build_entry(
    "INC-0002",
    "Why did nothing load?",
    "normal",
    None,
    FIXTURES / "incidents",
    FIXTURES / "answers",
)


def gives(cause, thing, tables, *cited, confidence="high") -> Conversation:
    """A conversation that ends with this answer. Each group of ids in `cited` is one claim."""
    answer = {
        "cause": cause,
        "object": thing,
        "claims": [{"text": "x", "evidence_ids": list(ids)} for ids in cited],
        "affected_tables": tables,
        "runbook_section": None,
        "confidence": confidence,
    }
    step = Form(kind="form", input=answer, refused=None, problem=None)
    return Conversation(ended=Ended.ANSWERED, error=None, seconds=1.0, requests=(), steps=(step,))


def ends(ended: Ended) -> Conversation:
    return Conversation(ended=ended, error=None, seconds=1.0, requests=(), steps=())


def worked_out(
    outcome, points, *, confident=False, alarm=False, facts, ids, tables, gold=(), note=None
) -> Score:
    """`gold` is left out where every table of the case is Gold, so that both overlaps agree."""
    gold = tables if gold == () else gold
    return Score(
        outcome=outcome,
        points=Decimal(points),
        confident_and_wrong=confident,
        false_alarm=alarm,
        facts_found=facts[0],
        facts=facts[1],
        ids_right=ids[0],
        ids_cited=ids[1],
        tables_shared=tables[0] if tables else None,
        tables_either=tables[1] if tables else None,
        gold_tables_shared=gold[0] if gold else None,
        gold_tables_either=gold[1] if gold else None,
        note=note,
    )


EXHAUSTED = "resource_exhausted"
RIGHT, ALONE, WRONG = Outcome.RIGHT, Outcome.CAUSE_ALONE, Outcome.WRONG

ON_THE_FAILURE = {
    "right, with the tables in another order": (
        gives(EXHAUSTED, BUILD, [FINDINGS, MART], ["step_runs:3"]),
        worked_out(RIGHT, "1", facts=(1, 2), ids=(1, 1), tables=(2, 2)),
    ),
    "right, by other ids of the facts, one of them cited twice, and one that proves nothing": (
        gives(
            EXHAUSTED,
            BUILD,
            [MART, OTHER],
            ["lineage:1", "logs/dbt_build-1:3"],
            ["airflow_runs:1", "lineage:1"],
        ),
        worked_out(RIGHT, "1", facts=(2, 2), ids=(2, 3), tables=(1, 3), gold=(1, 2)),
    ),
    "right, by two ids of the same fact": (
        gives(EXHAUSTED, BUILD, [MART, FINDINGS], ["lineage:1", "step_runs:3"]),
        worked_out(RIGHT, "1", facts=(1, 2), ids=(2, 2), tables=(2, 2)),
    ),
    "the right cause in another task": (
        gives(EXHAUSTED, SILVER_TASK, [MART], ["step_runs:3"]),
        worked_out(
            ALONE,
            "0.5",
            confident=True,
            facts=(1, 2),
            ids=(1, 1),
            tables=(1, 2),
            note="another task",
        ),
    ),
    "the right cause in a service, not sure": (
        gives(EXHAUSTED, TRINO, [MART], ["step_runs:3"], confidence="medium"),
        worked_out(
            ALONE,
            "0.5",
            facts=(1, 2),
            ids=(1, 1),
            tables=(1, 2),
            note="a service and not a task",
        ),
    ),
    "the right cause and no object": (
        gives(EXHAUSTED, None, [], ["step_runs:3"]),
        worked_out(ALONE, "0.5", facts=(1, 2), ids=(1, 1), tables=(0, 2), note="no object"),
    ),
    "another cause": (
        gives("service_unavailable", TRINO, [MART, FINDINGS], ["logs/dbt_build-1:4"]),
        worked_out(WRONG, "0", confident=True, facts=(1, 2), ids=(1, 1), tables=(2, 2)),
    ),
    "another cause, not sure": (
        gives("service_unavailable", TRINO, [], ["airflow_runs:1"], confidence="low"),
        worked_out(WRONG, "0", facts=(0, 2), ids=(0, 1), tables=(0, 2)),
    ),
    "a failure called healthy": (
        gives("healthy", None, [], ["airflow_runs:1"]),
        worked_out(WRONG, "0", confident=True, facts=(0, 2), ids=(0, 1), tables=(0, 2)),
    ),
    "unknown is not wrong, however sure": (
        gives("unknown", None, []),
        worked_out(Outcome.UNKNOWN, "0", facts=(0, 2), ids=(0, 0), tables=(0, 2)),
    ),
    "unknown, with evidence": (
        gives("unknown", None, [MART], ["step_runs:3"], confidence="low"),
        worked_out(Outcome.UNKNOWN, "0", facts=(1, 2), ids=(1, 1), tables=(1, 2)),
    ),
}
ON_THE_HEALTHY_RUN = {
    "healthy": (
        gives("healthy", None, [], ["step_runs:1"]),
        worked_out(RIGHT, "1", facts=(1, 1), ids=(1, 1), tables=None),
    ),
    "a failure where there is none": (
        gives("drop_not_delivered", SILVER_TASK, [MART], ["step_runs:2"]),
        worked_out(WRONG, "0", confident=True, alarm=True, facts=(0, 1), ids=(0, 1), tables=None),
    ),
    "the same, not sure": (
        gives("drop_not_delivered", None, [], ["step_runs:1"], confidence="low"),
        worked_out(WRONG, "0", alarm=True, facts=(1, 1), ids=(1, 1), tables=None),
    ),
    "unknown is no false alarm": (
        gives("unknown", None, []),
        worked_out(Outcome.UNKNOWN, "0", facts=(0, 1), ids=(0, 0), tables=None),
    ),
}


@pytest.mark.parametrize(("given", "expected"), ON_THE_FAILURE.values(), ids=ON_THE_FAILURE)
def test_answers_on_the_failure(given: Conversation, expected: Score) -> None:
    assert score(FAILURE, given) == expected


@pytest.mark.parametrize(("given", "expected"), ON_THE_HEALTHY_RUN.values(), ids=ON_THE_HEALTHY_RUN)
def test_answers_on_the_healthy_run(given: Conversation, expected: Score) -> None:
    assert score(HEALTHY, given) == expected


def with_tables(*tables: str) -> SetEntry:
    data = FAILURE.model_dump(mode="json")
    data["expected"]["affected_tables"] = tables
    return parse(SetEntry, json.dumps(data), "entry")


LOWER = ["bronze.bioguardia_ops__patrols", OTHER]
# Gold, and not of BioGuardia: an open check can hold it too.
PRICES = "catalog_commerce.mart_catalog_prices"


@pytest.mark.parametrize(
    ("expected", "given", "tables", "gold"),
    [
        ([*LOWER, MART, PRICES], [*LOWER, MART, PRICES], (4, 4), (2, 2)),
        ([*LOWER, MART, PRICES], LOWER, (2, 4), (0, 2)),
        ([*LOWER, MART, PRICES], [PRICES, MART], (2, 4), (2, 2)),
        ([*LOWER, MART, PRICES], [MART, FINDINGS], (1, 5), (1, 3)),
        ([*LOWER, MART, PRICES], [], (0, 4), (0, 2)),
        # A bookkeeping table is never expected. It lowers the main overlap and is not Gold.
        ([MART, PRICES], [MART, PRICES, "gold_audit.gold_applied_changes"], (2, 3), (2, 2)),
        ([MART, PRICES], [MART, PRICES, "gold_staging.x", "silver_audit.y"], (2, 4), (2, 2)),
        # No Gold table is expected: no value, also when the answer names one.
        (LOWER, [*LOWER, MART], (2, 3), None),
        (LOWER, LOWER, (2, 2), None),
    ],
)
def test_the_overlap_on_all_tables_and_on_gold_alone(expected, given, tables, gold) -> None:
    found = score(with_tables(*expected), gives(EXHAUSTED, BUILD, given, ["step_runs:3"]))
    right = worked_out(RIGHT, "1", facts=(1, 2), ids=(1, 1), tables=tables, gold=gold)
    assert found == right


@pytest.mark.parametrize("schema", ["silver_audit", "gold_audit", "gold_staging", "gold", "sliver"])
def test_only_a_table_of_a_known_layer_can_be_expected(schema: str) -> None:
    with pytest.raises(FormatError, match="affected_tables: one is not in a Bronze, Silver"):
        with_tables(MART, f"{schema}.some_table")


@pytest.mark.parametrize(
    "invented",
    [
        "step_runs:0",
        "step_runs:4",
        "step_runs:03",
        "step_runs:x",
        "logs/dbt_build-1:6",
        "logs/bronze-1:1",
        "logs:2",
        "incident:1",
        "weather:1",
        "evidence_lines:1",
    ],
)
def test_an_accepted_answer_with_an_invented_id_is_no_valid_answer(invented: str) -> None:
    given = gives(EXHAUSTED, BUILD, [MART, FINDINGS], ["step_runs:3"], ["lineage:1", invented])
    assert score(FAILURE, given) == worked_out(
        Outcome.NO_VALID_ANSWER,
        "0",
        facts=(0, 2),
        ids=(0, 0),
        tables=(0, 2),
        note="an invented evidence id",
    )


@pytest.mark.parametrize("ended", [Ended.NO_ANSWER, Ended.LIMIT, Ended.SAFETY])
def test_a_conversation_without_an_answer_is_not_a_wrong_diagnosis(ended: Ended) -> None:
    assert score(FAILURE, ends(ended)) == worked_out(
        Outcome.NO_VALID_ANSWER, "0", facts=(0, 2), ids=(0, 0), tables=(0, 2), note=str(ended)
    )
    healthy = score(HEALTHY, ends(ended))
    assert (healthy.false_alarm, healthy.tables_either) == (False, None)


def test_a_failure_of_the_api_has_no_score() -> None:
    stopped = Conversation(ended=Ended.ERROR, error="API: 529", seconds=1.0, requests=(), steps=())
    with pytest.raises(ValueError, match="no score"):
        score(FAILURE, stopped)
