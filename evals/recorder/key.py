"""The answer key of a recording, from the entry's rules: nobody has to read the evidence."""

import datetime as dt
import re
from collections.abc import Iterator, Mapping
from pathlib import Path

from evals.catalogue import Entry, Fact, LogSearch, RecordSearch
from evals.expected import ExpectedAnswer, SupportingEvidence, SupportingFact
from evals.incident_set import About, Difficulty
from evals.recorder.affected import affected_tables
from evals.recorder.outcome import NotRecorded
from pipeline_oncall_agent.causes import Cause
from pipeline_oncall_agent.collectors.logs import read_line
from pipeline_oncall_agent.evidence import Evidence, LogFile, TaskSource

# The last lines of a log that someone on call reads first.
LAST_LINES = 200


def write_key(
    entry: Entry, evidence: Evidence, folder: Path, waiting: Mapping[str, dt.date] | None = None
) -> None:
    """``expected.json``, ``supporting.json`` and ``about.json``. A fact that nothing proves
    stops the recording, with its number only: for a kept-aside entry the fact is hidden."""
    ids = [tuple(_ids(fact, evidence)) for fact in entry.facts]
    for number, found in enumerate(ids, start=1):
        if not found:
            raise NotRecorded(f"fact {number} found nothing")
    tables = affected_tables(entry, evidence, waiting)
    if entry.affected_from and not tables:
        raise NotRecorded("evidence not read", "no affected table is in the manifest")
    parts = {
        "expected": ExpectedAnswer(
            incident_id=entry.incident_id,
            cause=entry.cause,
            object=entry.object,
            affected_tables=tables,
        ),
        "supporting": SupportingEvidence(
            incident_id=entry.incident_id,
            facts=tuple(
                SupportingFact(fact=fact.fact, evidence_ids=found)
                for fact, found in zip(entry.facts, ids, strict=True)
            ),
        ),
        "about": About(
            incident_id=entry.incident_id,
            question=entry.question,
            origin=entry.origin,
            difficulty=_difficulty(entry, evidence, ids),
        ),
    }
    folder.mkdir(parents=True)
    for name, part in parts.items():
        text = part.model_dump_json(indent=1) + "\n"
        (folder / f"{name}.json").write_text(text, encoding="utf-8")


def _ids(fact: Fact, evidence: Evidence) -> Iterator[str]:
    """Each id once, in the order of the searches."""
    found: dict[str, None] = {}
    for search in fact.searches:
        where = _in_logs if isinstance(search, LogSearch) else _in_records
        found |= dict.fromkeys(where(search, evidence))
    yield from found


def _in_records(search: RecordSearch, evidence: Evidence) -> Iterator[str]:
    for n, record in enumerate(getattr(evidence, search.file), start=1):
        fields = record.model_dump(mode="json", by_alias=True)
        if all(_is(fields[name], wanted) for name, wanted in search.where.items()):
            yield f"{search.file}:{n}"


def _is(value: object, wanted: object) -> bool:
    if isinstance(wanted, tuple):
        return any(_is(value, one) for one in wanted)
    # For Python, True is 1.
    return value == wanted and isinstance(value, bool) == isinstance(wanted, bool)


def _in_logs(search: LogSearch, evidence: Evidence) -> Iterator[str]:
    """On the text, as the agent reads it, and not on the record around it."""
    pattern = re.compile(search.pattern)
    for log in evidence.logs:
        if _name(log) == search.log:
            for n, raw in enumerate(evidence.log_lines[log.name], start=1):
                if pattern.search(read_line(raw)[1]):
                    yield f"logs/{log.name}:{n}"


def _name(log: LogFile) -> str:
    source = log.source
    if isinstance(source, TaskSource):
        return f"{source.dag_id}.{source.task_id}"
    return source.service


def _difficulty(entry: Entry, evidence: Evidence, ids: list[tuple[str, ...]]) -> Difficulty | None:
    """Direct when a fact that names the cause is at the end of a log of the failing task, in an
    attempt that did not end well: a good run of the same task shows no failure."""
    if entry.cause is Cause.HEALTHY:
        return None
    good = {
        (task.dag_id, task.run_id, task.task_id, task.try_number)
        for task in evidence.airflow_tasks
        if task.state == "success"
    }
    last: set[str] = set()
    for log in evidence.logs:
        if entry.failing_task is None or _name(log) != entry.failing_task:
            continue
        source = log.source
        if isinstance(source, TaskSource) and (
            (source.dag_id, source.run_id, source.task_id, source.try_number) in good
        ):
            continue
        lines = len(evidence.log_lines[log.name])
        last |= {f"logs/{log.name}:{n}" for n in range(max(1, lines - LAST_LINES + 1), lines + 1)}
    names_cause = {
        id_ for fact, found in zip(entry.facts, ids, strict=True) if fact.names_cause
        for id_ in found
    }  # fmt: skip
    return "direct" if last & names_cause else "indirect"
