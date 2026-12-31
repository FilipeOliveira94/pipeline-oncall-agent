"""A diagnosis as a file, and as text for a person."""

import json
from pathlib import Path

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.causes import CAUSES, UNKNOWN, Cause
from pipeline_oncall_agent.conversation import Conversation, Ended
from pipeline_oncall_agent.diagnosis.next_step import PLATFORM, next_step
from pipeline_oncall_agent.gate import Gate, Refused
from pipeline_oncall_agent.model.client import MAX_OUTPUT_TOKENS
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.schema import FormatError, IncidentId, Strict, Text, parse, read_text


class Diagnosis(Strict):
    incident_id: IncidentId
    # A transcript of an evaluation run does not have it: the run's incidents.json does.
    question: Text | None = None
    conversation: Conversation


def save(diagnosis: Diagnosis, folder: Path, name: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.json"
    with path.open("x", encoding="utf-8") as file:
        file.write(redacted(diagnosis.model_dump_json(indent=1)) + "\n")
    return path


def load(path: Path) -> Diagnosis:
    """From a file of `save`, or from a transcript of an evaluation run, which has more fields."""
    text = read_text(path, path.name)
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        data = None
    if not isinstance(data, dict) or not {"incident_id", "conversation"} <= data.keys():
        raise FormatError(f"{path.name}: is not a recorded diagnosis")
    ours = {name: value for name, value in data.items() if name in Diagnosis.model_fields}
    return parse(Diagnosis, json.dumps(ours), path.name)


def printed(diagnosis: Diagnosis) -> str:
    """The model, the logs and the runbooks wrote some of it, so each text stays on its line and
    draws nothing."""
    talk = diagnosis.conversation
    title = [diagnosis.incident_id, *([diagnosis.question] if diagnosis.question else [])]
    lines = [": ".join(title), ""]
    if talk.answer:
        lines += _answer(talk.answer, talk.links)
        try:
            step = next_step(talk.answer, Gate(PLATFORM, diagnosis.incident_id, PLATFORM))
        except (FormatError, Refused) as error:
            # The answer was paid for, and stands without it.
            step = [f"Next step:   not shown. {error}"]
        lines += ["", *step]
    else:
        lines.append(f"No diagnosis: {_why(talk)}")
    models = {request.model: None for request in talk.requests}
    how = (*models, f"{len(talk.requests)} requests", f"{talk.seconds:.0f} seconds")
    lines += ["", ", ".join(how)]
    return redacted("\n".join(_plain(line) for line in lines))


def _answer(answer: Answer, links: dict[str, str]) -> list[str]:
    known = answer.cause != UNKNOWN
    about = CAUSES[Cause(answer.cause)].definition if known else "The evidence does not show one."
    thing = f"{answer.object.kind} {answer.object.name}" if answer.object else "not named"
    lines = [
        f"Cause:       {answer.cause}. {about}",
        f"At fault:    {thing}",
        f"Confidence:  {answer.confidence}",
        "",
        "Affected tables:" if answer.affected_tables else "Affected tables: none",
        *(f"  {table}" for table in answer.affected_tables),
        "",
        "Evidence:" if answer.claims else "Evidence: none",
    ]
    for number, claim in enumerate(answer.claims, start=1):
        lines.append(f"  {number}. {claim.text}")
        # A run from before the links were kept has the ids alone.
        lines += [
            f"     {' -> '.join(filter(None, (i, links.get(i))))}" for i in claim.evidence_ids
        ]
    return lines


def _why(talk: Conversation) -> str:
    match talk.ended:
        case Ended.LIMIT:
            stop = talk.requests[-1].stop_reason if talk.requests else None
            if stop == "max_tokens":
                return f"one request reached the limit of {MAX_OUTPUT_TOKENS:,} output tokens"
            if stop == "model_context_window_exceeded":
                return "the conversation became longer than the model can read"
            return f"it reached the limit of {len(talk.requests)} requests"
        case Ended.INVENTED:
            return "the model kept citing evidence that no tool had shown"
        case Ended.SAFETY:
            return "the model's own safety system stopped it"
        case Ended.ERROR:
            return talk.error or ""
    return "the model stopped without a valid form"


def _plain(text: str) -> str:
    return "".join(c if c.isprintable() else " " for c in text)
