"""The files of a run, `evals/runs/<id>/`, and the checks on them.

    run.json                                       what ran: model, prices, code, set, arms
    incidents.json                                 the incidents and right answers as they were
    transcripts/<incident>.<arm>.<repetition>.json one conversation that ended by itself
    failed/<incident>.<arm>.<repetition>.<n>.json  attempts that a failure or a person stopped;
                                                   they cost money too
    spending.json                                  the run's total from the spending record, which
                                                   is on one PC only
    scores.json                                   from the files above, by `evals.run score`

Adapted from `evals/harness/record.py` of governed-metrics-mcp at e1dbbde. New here: repetitions,
and the prices, so that a later price change does not change the cost of an old run.
"""

import datetime as dt
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Self

from pydantic import AwareDatetime, Field, model_validator

from evals.incident_set import IncidentSet, SetEntry, Sha256, set_hash
from pipeline_oncall_agent.conversation import Conversation, Ended
from pipeline_oncall_agent.model.client import Effort
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.prices import Price, Usage, cost_at
from pipeline_oncall_agent.schema import (
    FormatError,
    IncidentId,
    Name,
    Strict,
    check_folder,
    parse,
    read_text,
)

Positive = Annotated[int, Field(ge=1)]
# A file that was being written when the process was killed. The next try writes over it.
_PART = ".part"


class Arm(StrEnum):
    AGENT = "agent"
    MODEL_BASELINE = "model_baseline"
    # Regular expressions over the log. It calls no model.
    RULES_BASELINE = "rules_baseline"


class ModelUsed(Strict):
    name: Name
    effort: Effort
    sdk: str
    prices_read_on: dt.date
    price: Price
    # For all tokens of a request with a longer prompt than this. Null: one price for all.
    long_prompt_tokens: Positive
    long_prompt_price: Price | None

    def cost_usd(self, usage: Usage) -> Decimal:
        long = usage.prompt_tokens > self.long_prompt_tokens and self.long_prompt_price
        return cost_at(long or self.price, usage)


class RunInfo(Strict):
    id: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")]
    stage: Stage
    started_at: AwareDatetime
    commit: Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
    uncommitted_changes: bool
    incident_set_sha256: Sha256
    # The incidents that were asked: all of the set, or a part of it.
    incidents: Annotated[tuple[IncidentId, ...], Field(min_length=1)]
    repetitions: Annotated[dict[Arm, Positive], Field(min_length=1)]
    # Null when only the rules ran.
    model: ModelUsed | None
    prompt_sha256: dict[Arm, Sha256]
    tools_sha256: dict[Arm, Sha256]
    limits: dict[Name, Positive]

    @model_validator(mode="after")
    def _arms_fit(self) -> Self:
        asking = set(self.repetitions) - {Arm.RULES_BASELINE}
        if bool(asking) != (self.model is not None):
            raise ValueError("model: is there when an arm uses one, and only then")
        if set(self.prompt_sha256) != asking or set(self.tools_sha256) != asking:
            raise ValueError("prompt_sha256 and tools_sha256: are for each arm that uses a model")
        if len(set(self.incidents)) != len(self.incidents):
            raise ValueError("incidents: names one twice")
        return self


class Spent(Strict):
    """More than the conversations cost: a request has no conversation. Written before each
    conversation, so the total always covers the ones that are there."""

    run_id: str
    settled_usd: Annotated[Decimal, Field(ge=0)]
    # Requests with an unknown end, such as a timeout, at the most they can have cost.
    unsettled_usd: Annotated[Decimal, Field(ge=0)]
    unsettled_requests: Annotated[int, Field(ge=0)]


class Transcript(Strict):
    # So that a file of another run, with another effort or prompt, cannot stand in for this one.
    run_id: str
    incident_id: IncidentId
    arm: Arm
    repetition: Positive
    conversation: Conversation

    @property
    def name(self) -> str:
        return f"{self.incident_id}.{self.arm}.{self.repetition}"


@dataclass(frozen=True, slots=True)
class Run:
    path: Path
    info: RunInfo
    incidents: dict[str, SetEntry]
    transcripts: tuple[Transcript, ...]
    failed: tuple[Transcript, ...]
    spending: Spent

    @property
    def missing(self) -> list[str]:
        """The conversations that the run still lacks, by the names of their files."""
        there, arms = {t.name for t in self.transcripts}, self.info.repetitions.items()
        wanted = [
            f"{i}.{arm}.{n}"
            for i in self.info.incidents
            for arm, k in arms
            for n in range(1, k + 1)
        ]
        return [name for name in wanted if name not in there]


def load_run(path: Path) -> Run:
    """The run, once its files fit together. It may be one that stopped half way."""
    path = path.resolve()
    where = path.name
    check_folder(path, where)
    info = parse(RunInfo, read_text(path / "run.json", f"{where}/run.json"), f"{where}/run.json")
    if info.id != path.name:
        raise FormatError(f"{where}/run.json: id: is not the name of the folder")
    text = read_text(path / "incidents.json", f"{where}/incidents.json")
    if set_hash(text) != info.incident_set_sha256:
        raise FormatError(f"{where}/incidents.json: is not the set that run.json names")
    incidents = {
        entry.incident_id: entry
        for entry in parse(IncidentSet, text, f"{where}/incidents.json").incidents
    }
    if not incidents.keys() >= set(info.incidents):
        raise FormatError(f"{where}/run.json: incidents: names one that is not in the set")
    transcripts = _load(path, "transcripts", info)
    failed = _load(path, "failed", info)
    file = f"{where}/spending.json"
    spending = parse(Spent, read_text(path / "spending.json", file), file)
    if spending.run_id != info.id:
        raise FormatError(f"{file}: run_id: is of another run")
    return Run(path, info, incidents, transcripts, failed, spending)


def _load(path: Path, folder: str, info: RunInfo) -> tuple[Transcript, ...]:
    found = []
    for file in sorted((path / folder).glob("*")):
        if file.suffix == _PART:
            continue
        where = f"{path.name}/{folder}/{file.name}"
        transcript = parse(Transcript, read_text(file, where), where)
        number = file.name.removeprefix(f"{transcript.name}.").removesuffix(".json")
        named = number.isdecimal() if folder == "failed" else file.name == f"{transcript.name}.json"
        if not named:
            raise FormatError(f"{where}: is not named after what it holds")
        if transcript.run_id != info.id:
            raise FormatError(f"{where}: run_id: is of another run")
        if transcript.incident_id not in info.incidents:
            raise FormatError(f"{where}: incident_id: was not asked in this run")
        if transcript.repetition > info.repetitions.get(transcript.arm, 0):
            raise FormatError(f"{where}: this arm or repetition is not in this run")
        if (transcript.conversation.ended is Ended.ERROR) != (folder == "failed"):
            raise FormatError(f"{where}: how it ended does not fit the folder")
        models = {request.model for request in transcript.conversation.requests}
        used = {info.model.name} if info.model and transcript.arm != Arm.RULES_BASELINE else set()
        if not models <= used:
            raise FormatError(f"{where}: another model than the one of this arm answered")
        if used and not models and folder == "transcripts":
            raise FormatError(f"{where}: has no request, so its cost is not known")
        found.append(transcript)
    return tuple(found)


def write_text(path: Path, text: str) -> None:
    """How a run's files are written: whole, or not at all. Refuses text with anything like an
    API key in it."""
    if redacted(text) != text:
        raise FormatError(f"{path.name}: was not written, because it holds something like a key")
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_name(path.name + _PART)
    part.write_text(text, encoding="utf-8")
    part.replace(path)
