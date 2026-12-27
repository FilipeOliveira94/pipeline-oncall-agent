"""Makes a run: asks each incident in each arm, and records each conversation as it ends.

A run stops at the first failure that is not the arm's answer, and goes on from there when the
same command names it. A conversation that ended by itself is never asked again.

Adapted from `evals/harness/runner.py` of governed-metrics-mcp at e1dbbde. New here: repetitions,
arms from a table, stops by hand, and the run's total from the spending record.
"""

import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import secrets
import signal
import subprocess
import traceback
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path

from evals.arms import ARMS
from evals.catalogue import load_entry
from evals.incident_set import IncidentSet, build_set, set_hash
from evals.record import Arm, ModelUsed, Run, RunInfo, Spent, Transcript, load_run, write_text
from evals.results import cost, sheet_text
from evals.split import KeptAside
from pipeline_oncall_agent.conversation import Conversation, Draft, Ended
from pipeline_oncall_agent.gate import Gate, Refused
from pipeline_oncall_agent.model import client as model_client
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.client import MAX_OUTPUT_TOKENS, SDK, Effort, ModelClient
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.errors import ApiFailure, PaidRunError
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.prices import (
    LONG_PROMPT_PRICES,
    LONG_PROMPT_TOKENS,
    PRICES_READ_ON,
    price_of,
)
from pipeline_oncall_agent.model.spending import spending_of_run
from pipeline_oncall_agent.schema import FormatError, parse, read_text

ROOT = Path(__file__).parents[1]
# Everything but the files that runs and their reports write.
_CODE = ("--", ".", ":!evals/runs", ":!evals/reports")


class RunError(Exception):
    """The run cannot start or go on. Names no value of an incident."""


@dataclass(frozen=True, slots=True)
class Wanted:
    stage: Stage
    # Empty: each arm that exists, once.
    repetitions: Mapping[Arm, int]
    # Empty: the whole set.
    incidents: tuple[str, ...]
    model: str | None
    effort: Effort | None


def make_run(
    wanted: Wanted,
    resume: str | None = None,
    repo: Path = ROOT,
    say: Callable[[str], None] = print,
) -> Run:
    """The complete run, scored. Nothing is written before every check has passed."""
    runs = repo / "evals" / "runs"
    if resume is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", resume):
        raise RunError("--resume: is not the id of a run")
    repetitions = _arms(wanted.repetitions)
    incidents = _incident_set(repo, wanted.stage)
    run_id = resume or _new_id(runs, wanted.stage)
    info = _info(run_id, wanted, repetitions, incidents, repo)
    if info.uncommitted_changes:
        raise RunError("commit first: a run records the code that made it")
    path = runs / run_id
    if resume:
        _check_unchanged(load_run(path), info, repo)
    with _client(info) as client:
        if not resume:
            path.mkdir(parents=True)
            write_text(path / "incidents.json", incidents.as_text())
            _save_spending(path)
            write_text(path / "run.json", info.model_dump_json(indent=1) + "\n")
        with _alone(path), _terminated_as_by_hand():
            try:
                _ask_all(path, repo, client, say)
            finally:
                # Also when it stopped: CI scores every run that is committed.
                _save_spending(path)
                run = load_run(path)
                write_text(path / "scores.json", sheet_text(run))
                say(_costs(run))
    return run


# --- What to ask


def _arms(wanted: Mapping[Arm, int]) -> dict[Arm, int]:
    if not ARMS:
        raise RunError("no arm exists yet: POA-11 adds the first one to evals/arms.py")
    if unknown := [arm for arm in wanted if arm not in ARMS]:
        raise RunError(f"{unknown[0]} does not exist yet: evals/arms.py has {', '.join(ARMS)}")
    return dict(wanted) or dict.fromkeys(ARMS, 1)


def _incident_set(repo: Path, stage: Stage) -> IncidentSet:
    """Dry runs: what is recorded. Development: every entry, so that a run on some of them cannot
    pass for one on all, and nothing but the entries. The pilots have a recording and no entry."""
    if stage is Stage.FINAL:
        raise RunError("the final stage comes with POA-22")
    answers = repo / "evals" / "answers"
    recorded = {folder.name for folder in answers.iterdir()} if answers.is_dir() else set()
    if not recorded:
        raise RunError("no incident is recorded yet: POA-14 records the first ones")
    file = "kept_aside.json"
    hashes = parse(KeptAside, read_text(repo / "evals" / file, file), file).hashes
    if aside := recorded & hashes.keys():
        raise RunError(f"{min(aside)} is kept aside: no run before the final one may have it")
    entries = {}
    if stage is Stage.DEVELOPMENT:
        files = sorted((repo / "evals" / "incidents").iterdir())
        entries = {entry.incident_id: entry for entry in map(load_entry, files)}
        if missing := sorted(entries.keys() - recorded):
            raise RunError(
                f"a development run needs every incident; no recording yet: {', '.join(missing)}"
            )
    found = build_set(entries or recorded, repo / "incidents", answers)
    for incident in found.incidents:
        entry = entries.get(incident.incident_id)
        if entry and (entry.question, entry.origin) != (incident.question, incident.origin):
            raise RunError(
                f"{incident.incident_id}: the question or the origin is not the one of its entry"
            )
    return found


def _new_id(runs: Path, stage: Stage) -> str:
    """Never one that was used before, also when its folder is gone: a transcript belongs to a run
    by this id alone. The spending record knows the runs that asked a model."""
    while True:
        run_id = f"{dt.datetime.now(dt.UTC):%Y-%m-%d}-{stage}-{secrets.token_hex(4)}"
        if not (runs / run_id).exists() and not spending_of_run(run_id).requests:
            return run_id


def _info(
    run_id: str,
    wanted: Wanted,
    repetitions: dict[Arm, int],
    incidents: IncidentSet,
    repo: Path,
) -> RunInfo:
    ids = [entry.incident_id for entry in incidents.incidents]
    if unknown := sorted(set(wanted.incidents) - set(ids)):
        raise RunError(f"{unknown[0]} is not in the set of the {wanted.stage} stage")
    asking = {arm: ARMS[arm] for arm in repetitions if ARMS[arm].system is not None}
    limits = {f"{arm}.{name}": n for arm in repetitions for name, n in ARMS[arm].limits.items()}
    return RunInfo(
        id=run_id,
        stage=wanted.stage,
        started_at=dt.datetime.now(dt.UTC).replace(microsecond=0),
        commit=_git(repo, "rev-parse", "HEAD"),
        uncommitted_changes=bool(
            _git(repo, "status", "--porcelain", "--untracked-files=all", *_CODE)
        ),
        incident_set_sha256=set_hash(incidents.as_text()),
        incidents=tuple(i for i in ids if not wanted.incidents or i in wanted.incidents),
        repetitions=repetitions,
        model=_model(wanted) if asking else None,
        prompt_sha256={arm: _sha256(setup.system or "") for arm, setup in asking.items()},
        tools_sha256={arm: _sha256(json.dumps(setup.tools)) for arm, setup in asking.items()},
        limits=limits | ({"max_output_tokens": MAX_OUTPUT_TOKENS} if asking else {}),
    )


def _model(wanted: Wanted) -> ModelUsed:
    if wanted.model is None or wanted.effort is None:
        raise RunError("an arm asks a model, so give --model and --effort")
    return ModelUsed(
        name=wanted.model,
        effort=wanted.effort,
        sdk=SDK,
        prices_read_on=dt.date.fromisoformat(PRICES_READ_ON),
        price=price_of(wanted.model, 0),
        long_prompt_tokens=LONG_PROMPT_TOKENS,
        long_prompt_price=LONG_PROMPT_PRICES.get(wanted.model),
    )


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _git(repo: Path, *arguments: str) -> str:
    done = subprocess.run(  # noqa: S603
        ["git", *arguments],  # noqa: S607
        cwd=repo,
        # Not the API key, and no GIT_* variable that names another repository.
        env={name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ},
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode:
        raise RunError(f"git {arguments[0]} failed, so the code of the run is not known")
    return done.stdout.strip()


def _check_unchanged(earlier: Run, info: RunInfo, repo: Path) -> None:
    conversations = cost(earlier, [*earlier.transcripts, *earlier.failed])
    # A complete run whose total does not cover it goes on, to write the total again.
    if not earlier.missing and earlier.spending.settled_usd >= conversations:
        raise RunError(f"{info.id} is complete")
    here, kept = spending_of_run(info.id), earlier.spending
    if (
        here.settled < max(kept.settled_usd, conversations)
        or here.unsettled_requests < kept.unsettled_requests
    ):
        raise RunError(f"the spending record here does not have all that {info.id} has spent")
    now, before = (
        i.model_dump(exclude={"id", "started_at", "commit"}) for i in (info, earlier.info)
    )
    changed = [name for name in now if now[name] != before[name]]
    # Runs may have been committed since.
    if _git(repo, "diff", "--name-only", earlier.info.commit, "HEAD", *_CODE):
        changed.append("code")
    if changed:
        raise RunError(f"{info.id} cannot go on, because this changed: {', '.join(changed)}")


# --- Asking


def _client(info: RunInfo) -> AbstractContextManager[ModelClient | None]:
    if info.model is None:
        return nullcontext()
    return model_client.start_paid_run(info.stage, info.id, info.model.name, info.model.effort)


def _ask_all(
    path: Path, repo: Path, client: ModelClient | None, say: Callable[[str], None]
) -> None:
    run = load_run(path)
    missing = set(run.missing)
    for incident_id, arm, repetition in _order(run.info):
        name = f"{incident_id}.{arm}.{repetition}"
        if name not in missing:
            continue
        question = run.incidents[incident_id].question
        found, stop = _converse(question, Gate(repo, incident_id), arm, client)
        transcript = Transcript(
            run_id=run.info.id,
            incident_id=incident_id,
            arm=arm,
            repetition=repetition,
            conversation=found,
        )
        failed = found.ended is Ended.ERROR
        file = _failed_file(path, name) if failed else path / "transcripts" / f"{name}.json"
        try:
            # First, so that no conversation is there without its cost.
            _save_spending(path)
        finally:
            # `write_text` refuses anything like a key. Here that would lose what was paid for.
            write_text(file, redacted(transcript.model_dump_json(indent=1)) + "\n")
        say(f"{name}: {found.ended}, {len(found.requests)} requests")
        if stop is not None:
            raise RunError(
                f"stopped at {name}: {stop}. Go on with the same command and --resume {path.name}"
            )


def _converse(
    question: str, gate: Gate, arm: Arm, client: ModelClient | None
) -> tuple[Conversation, str | None]:
    """The conversation, and why the run has to stop."""
    setup = ARMS[arm]
    draft = Draft(client if setup.system is not None else None, setup.system or "", setup.tools)
    try:
        return draft.ended(setup.ask(question, gate, draft)), None
    # Ctrl+C too: what was asked so far has a cost.
    except BaseException as error:
        reason = _reason(error)
    return draft.stopped(reason), reason


def _reason(error: BaseException) -> str:
    """For the record, which is public. Only errors of our own are quoted: they name no value."""
    if isinstance(error, KeyboardInterrupt):
        return "stopped by hand"
    if isinstance(error, ApiFailure):
        return f"API: {error}"
    if isinstance(error, PaidRunError | FormatError | Refused):
        # The path of the spending record has the name of a home folder.
        return str(error).replace(f" {spending.record_path()}", "")
    last = traceback.extract_tb(error.__traceback__)[-1]
    return f"{type(error).__name__} at {Path(last.filename).name}:{last.lineno}"


def _order(info: RunInfo) -> Iterator[tuple[str, Arm, int]]:
    """Every incident once before any is asked again. The arm that goes first alternates."""
    for repetition in range(1, max(info.repetitions.values()) + 1):
        for number, incident_id in enumerate(info.incidents):
            arms = [arm for arm, most in info.repetitions.items() if repetition <= most]
            for arm in arms if number % 2 == 0 else reversed(arms):
                yield incident_id, arm, repetition


def _failed_file(path: Path, name: str) -> Path:
    folder = path / "failed"
    numbers = [int(file.name.split(".")[-2]) for file in folder.glob(f"{name}.*.json")]
    return folder / f"{name}.{max(numbers, default=0) + 1}.json"


def _save_spending(path: Path) -> None:
    found = spending_of_run(path.name)
    spent = Spent(
        run_id=path.name,
        settled_usd=found.settled,
        unsettled_usd=found.unsettled,
        unsettled_requests=found.unsettled_requests,
    )
    write_text(path / "spending.json", spent.model_dump_json(indent=1) + "\n")


def _costs(run: Run) -> str:
    recorded = cost(run, [*run.transcripts, *run.failed])
    spent = run.spending
    text = (
        f"{run.info.id}: the conversations cost {recorded:.4f} USD, and the spending record has"
        f" {spent.settled_usd:.4f}"
    )
    if spent.unsettled_requests:
        text += (
            f", and {spent.unsettled_requests} requests of unknown cost, at most"
            f" {spent.unsettled_usd:.4f}"
        )
    return text


@contextmanager
def _alone(path: Path) -> Iterator[None]:
    """Two commands on one run would ask the same thing twice."""
    with (path / "run.json").open() as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RunError("another command is making this run") from None
        yield


@contextmanager
def _terminated_as_by_hand() -> Iterator[None]:
    """`kill` and a closed terminal stop a run as Ctrl+C does, so it keeps its conversation too."""
    before = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGHUP)}
    for number, handler in before.items():
        # Under `nohup` the second one is ignored, and stays so.
        if handler is not signal.SIG_IGN:
            signal.signal(number, signal.default_int_handler)
    try:
        yield
    finally:
        for number, handler in before.items():
            signal.signal(number, handler)
