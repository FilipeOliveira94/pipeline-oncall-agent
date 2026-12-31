"""Compares an answer with the expected one. Plain comparison: no model, nothing fuzzy.

A conversation without a valid form is `no valid answer` and never `wrong`, so a mistake in the
shape of an answer cannot be read as a wrong diagnosis.
"""

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum

from evals.incident_set import SetEntry, is_gold
from pipeline_oncall_agent.answer import Answer, FaultObject
from pipeline_oncall_agent.causes import UNKNOWN, Cause
from pipeline_oncall_agent.conversation import Conversation, Ended


class Outcome(StrEnum):
    # The right cause and the right object. Only these count in "9 of 11".
    RIGHT = "right"
    CAUSE_ALONE = "cause alone"
    WRONG = "wrong"
    UNKNOWN = "unknown"
    NO_VALID_ANSWER = "no valid answer"


_POINTS = {Outcome.RIGHT: Decimal(1), Outcome.CAUSE_ALONE: Decimal("0.5")}


@dataclass(frozen=True, slots=True)
class Score:
    outcome: Outcome
    points: Decimal
    # High confidence in a wrong cause, or in a named object that is wrong.
    confident_and_wrong: bool
    # A healthy run diagnosed as a failure.
    false_alarm: bool
    # Recall: facts with a cited id, of all facts.
    facts_found: int
    facts: int
    # Precision: cited ids that prove a fact, of the ids cited. Nothing cited: no precision.
    ids_right: int
    ids_cited: int
    # The overlap of the affected tables: in both lists, of those in either. None when no table is
    # expected, because two empty lists would count as a full overlap.
    tables_shared: int | None
    tables_either: int | None
    # The same on the Gold tables of both lists. A late drop puts more Bronze and Silver tables on
    # the list than Gold ones, and they would hide how the Gold ones went.
    gold_tables_shared: int | None
    gold_tables_either: int | None
    # What was wrong with the object, or why there is no valid answer.
    note: str | None


def score(entry: SetEntry, conversation: Conversation) -> Score:
    if conversation.ended is Ended.ERROR:
        raise ValueError("a conversation that a failure ended has no score")
    answer, note = conversation.answer, str(conversation.ended)
    # The scorer does not take the agent's word for it that each id exists.
    if answer and not all(entry.has(i) for claim in answer.claims for i in claim.evidence_ids):
        answer, note = None, "an invented evidence id"
    if answer is None:
        return _scored(entry, Outcome.NO_VALID_ANSWER, None, note)
    if answer.cause == UNKNOWN:
        return _scored(entry, Outcome.UNKNOWN, answer, None)
    if answer.cause != entry.expected.cause:
        return _scored(entry, Outcome.WRONG, answer, None)
    if answer.object != entry.expected.object:
        difference = _difference(answer.object, entry.expected.object)
        return _scored(entry, Outcome.CAUSE_ALONE, answer, difference)
    return _scored(entry, Outcome.RIGHT, answer, None)


def _scored(entry: SetEntry, outcome: Outcome, answer: Answer | None, note: str | None) -> Score:
    cited = {i for claim in answer.claims for i in claim.evidence_ids} if answer else set()
    proofs = [set(fact.evidence_ids) for fact in entry.facts]
    expected = set(entry.expected.affected_tables)
    given = set(answer.affected_tables) if answer else set()
    shared, either = _overlap(expected, given)
    gold_shared, gold_either = _overlap(set(filter(is_gold, expected)), set(filter(is_gold, given)))
    wrong = outcome is Outcome.WRONG
    wrong_object = outcome is Outcome.CAUSE_ALONE and answer is not None and answer.object
    return Score(
        outcome=outcome,
        points=_POINTS.get(outcome, Decimal(0)),
        confident_and_wrong=answer is not None
        and answer.confidence == "high"
        and bool(wrong or wrong_object),
        false_alarm=wrong and entry.expected.cause is Cause.HEALTHY,
        facts_found=sum(bool(ids & cited) for ids in proofs),
        facts=len(proofs),
        ids_right=len(cited & set().union(*proofs)),
        ids_cited=len(cited),
        tables_shared=shared,
        tables_either=either,
        gold_tables_shared=gold_shared,
        gold_tables_either=gold_either,
        note=note,
    )


def _overlap(expected: set[str], given: set[str]) -> tuple[int, int] | tuple[None, None]:
    return (len(expected & given), len(expected | given)) if expected else (None, None)


def _difference(given: FaultObject | None, expected: FaultObject | None) -> str:
    if given is None or expected is None:
        return "no object"
    if given.kind != expected.kind:
        return f"a {given.kind} and not a {expected.kind}"
    return f"another {given.kind}"
