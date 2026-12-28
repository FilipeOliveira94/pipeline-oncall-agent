"""The command line.

pipeline-oncall diagnose INC-0001 "Why did it fail?"    # asks a model, and saves the diagnosis
pipeline-oncall show diagnoses/<name>.json    # prints a saved one again; needs no key
pipeline-oncall spending    # what each stage has spent and what is left; needs no key
"""

from __future__ import annotations

import argparse
import datetime as dt
import secrets
import sys
import traceback
from decimal import Decimal
from pathlib import Path
from typing import NoReturn, get_args

from pipeline_oncall_agent.conversation import Draft, Ended, converse
from pipeline_oncall_agent.diagnosis.agent import SYSTEM, TOOLS, clean, diagnose
from pipeline_oncall_agent.diagnosis.saved import Diagnosis, load, printed, save
from pipeline_oncall_agent.gate import Gate, Refused
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.client import Effort, start_paid_run
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.errors import PaidRunError
from pipeline_oncall_agent.model.limits import TOTAL_LIMIT_USD, Stage
from pipeline_oncall_agent.model.spending import spending_by_stage, spending_of_run
from pipeline_oncall_agent.schema import FormatError

ROOT = Path(__file__).parents[2]


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        """It quotes the argument, and somebody may try to give the key as one."""
        super().error(redacted(message))


def _parser() -> argparse.ArgumentParser:
    parser = Parser(prog="pipeline-oncall", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    ask = commands.add_parser(
        "diagnose", help="ask a model about a recorded incident; it spends from the dry stage"
    )
    ask.add_argument("incident", help="its id, such as INC-0001")
    ask.add_argument("question")
    ask.add_argument("--model", default="claude-sonnet-5-6")
    ask.add_argument("--effort", default="medium", choices=get_args(Effort))
    ask.add_argument("--repo", type=Path, help="another folder that has incidents/")
    show = commands.add_parser("show", help="print a saved diagnosis, or one of an evaluation run")
    show.add_argument("file", type=Path)
    commands.add_parser("spending", help="what each stage has spent and what is left, in USD")
    return parser


def _diagnose(asked: argparse.Namespace, repo: Path) -> int:
    question = clean(asked.question).strip()
    if not question:
        raise FormatError("question: is empty")
    folder = (asked.repo or repo).resolve()
    # A diagnosis would put a kept-aside incident where everybody reads (AGENTS.md).
    if folder.is_relative_to((spending.record_path().parent / "heldout").resolve()):
        raise FormatError("--repo: the kept-aside incidents are not for this command")
    gate = Gate(folder, asked.incident)
    # Also the run in the spending record, so each file has its cost there.
    name = f"{dt.datetime.now(dt.UTC):%Y-%m-%d}-{asked.incident}-{secrets.token_hex(4)}"
    with start_paid_run(Stage.DRY, name, asked.model, asked.effort) as client:
        draft = Draft(client, SYSTEM, TOOLS)
        talk, stop = converse(lambda: diagnose(question, gate, draft), draft)
    if not talk.requests and not spending_of_run(name).requests:
        raise PaidRunError(f"nothing was sent: {stop}")
    found = Diagnosis(incident_id=asked.incident, question=question, conversation=talk)
    # Both can fail, a full disk or a terminal without the letter, and neither may lose the other.
    try:
        file = save(found, repo / "diagnoses", name)
    finally:
        print(printed(found))
    print(redacted(f"\nSaved in {file}"))
    print(redacted(_cost(name)))
    return 0 if talk.ended is Ended.ANSWERED else 1


def _cost(run: str) -> str:
    spent, stage = spending_of_run(run), spending_by_stage()[Stage.DRY]
    text = f"It cost {spent.settled:.4f} USD"
    if spent.unsettled_requests:
        text += f", and at most {spent.unsettled:.4f} USD for requests that got no answer"
    return f"{text}. The dry stage has {stage.left:.4f} of {stage.limit:.2f} USD left."


def _spending() -> str:
    stages = spending_by_stage()
    spent = sum((stage.spent for stage in stages.values()), Decimal(0))
    rows = [(name.value, stage.limit, stage.spent, stage.left) for name, stage in stages.items()]
    rows.append(("v0.1 total", TOTAL_LIMIT_USD, spent, TOTAL_LIMIT_USD - spent))
    lines = [f"{'USD':<12}{'limit':>9}{'spent':>10}{'left':>10}"]
    lines += [f"{name:<12}{a:>9.2f}{b:>10.4f}{c:>10.4f}" for name, a, b, c in rows]
    if number := sum(stage.unsettled_requests for stage in stages.values()):
        unsettled = sum((stage.unsettled for stage in stages.values()), Decimal(0))
        lines.append(
            f"Requests with no known cost, counted at the most they could cost: {number},"
            f" {unsettled:.4f} USD"
        )
    return "\n".join(lines)


def main(arguments: list[str] | None = None, repo: Path = ROOT) -> int:
    asked = _parser().parse_args(arguments)
    try:
        if asked.command == "diagnose":
            return _diagnose(asked, repo)
        print(printed(load(asked.file)) if asked.command == "show" else redacted(_spending()))
        return 0
    except (PaidRunError, FormatError, Refused) as exc:
        print(f"pipeline-oncall: {redacted(str(exc))}", file=sys.stderr)
    except Exception:
        # An error from a library can quote a header.
        print(redacted(traceback.format_exc()), file=sys.stderr)
    return 1
