import json

import pytest

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.causes import CAUSES, UNKNOWN, Cause
from pipeline_oncall_agent.schema import FormatError, parse

ANSWER = {
    "cause": "resource_exhausted",
    "object": {"kind": "task", "name": "transform_lakehouse.dbt_build"},
    "claims": [{"text": "Trino reached its memory limit", "evidence_ids": ["step_runs:3"]}],
    "affected_tables": ["bioguardia_operations.mart_bioguardia_patrol_coverage"],
    "runbook_section": "resource-exhausted#Next step",
    "confidence": "high",
}
UNKNOWN_ANSWER = ANSWER | {"cause": "unknown", "object": None, "claims": [], "affected_tables": []}
HEALTHY_ANSWER = ANSWER | {
    "cause": "healthy",
    "object": None,
    "affected_tables": [],
    "runbook_section": None,
}


def read(answer: dict[str, object]) -> Answer:
    return parse(Answer, json.dumps(answer), "answer")


@pytest.mark.parametrize(
    "answer",
    [
        ANSWER,
        UNKNOWN_ANSWER,
        HEALTHY_ANSWER,
        ANSWER | {"object": None},
        # An id of live mode: a key instead of a line, with a run id in it.
        ANSWER
        | {
            "claims": [
                {
                    "text": "x",
                    "evidence_ids": ["step_runs:manual__2026-12-20T05:20:00+00:00/silver"],
                }
            ]
        },
    ],
)
def test_good_answer_passes(answer: dict[str, object]) -> None:
    assert read(answer).cause == answer["cause"]


@pytest.mark.parametrize(
    ("answer", "field"),
    [
        (ANSWER | {"cause": "cosmic_rays"}, "cause"),
        (ANSWER | {"claims": []}, "claims"),
        (ANSWER | {"claims": [{"text": "x", "evidence_ids": []}]}, "claims.0.evidence_ids"),
        (ANSWER | {"claims": [{"text": " ", "evidence_ids": ["a:1"]}]}, "claims.0.text"),
        (ANSWER | {"claims": [{"text": "x", "evidence_ids": ["a"]}]}, "claims.0.evidence_ids.0"),
        (ANSWER | {"confidence": "certain"}, "confidence"),
        (ANSWER | {"runbook_section": "disk#Prologue"}, "runbook_section"),
        (ANSWER | {"affected_tables": ["patrols"]}, "affected_tables.0"),
        (ANSWER | {"affected_tables": ["silver.a", "silver.a"]}, "affected_tables"),
        (ANSWER | {"object": {"kind": "file", "name": "a.csv"}}, "object.kind"),
        (ANSWER | {"object": {"kind": "table", "name": "patrols"}}, "object.name"),
        (ANSWER | {"object": {"kind": "task", "name": "silver"}}, "object.name"),
        (ANSWER | {"object": {"kind": "service", "name": "Trino server"}}, "object.name"),
        (HEALTHY_ANSWER | {"object": ANSWER["object"]}, "object"),
        (HEALTHY_ANSWER | {"affected_tables": ["silver.a"]}, "affected_tables"),
        ({k: v for k, v in ANSWER.items() if k != "confidence"}, "confidence"),
        (ANSWER | {"note": "x"}, "note"),
    ],
)
def test_wrong_answer_names_the_field(answer: dict[str, object], field: str) -> None:
    with pytest.raises(FormatError, match=rf"^answer: {field}: "):
        read(answer)


def test_cause_list_is_closed_and_explained() -> None:
    assert set(CAUSES) == set(Cause)
    assert len(CAUSES) == 13
    assert UNKNOWN not in {str(cause) for cause in Cause}
    for cause, info in CAUSES.items():
        assert info.definition.count(". ") == 0 and info.definition.endswith("."), cause
        assert info.fits and info.does_not_fit, cause
        assert bool(info.object_kinds) == (cause != Cause.HEALTHY)
