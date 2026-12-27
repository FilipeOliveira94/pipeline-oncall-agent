"""Recorded runs of the benchmark.

uv run python -m evals.run run --stage dry --model <model> --effort <effort>    # makes a run
uv run python -m evals.run score evals/runs/<id>    # writes scores.json into the run
uv run python -m evals.run report evals/runs/<id>   # writes evals/reports/<id>.md, or says why not

`run` asks each recorded incident in each arm. With a model it costs money, inside the limits of
model/limits.py, and needs a key in PIPELINE_ONCALL_API_KEY. The same command with --resume <id>
goes on with a run that stopped. `score` and `report` need no key, no platform and no network.
"""

import argparse
import sys
import traceback
from pathlib import Path
from typing import get_args

from evals.publish import NoReport, Repo, report_path
from evals.record import Arm, load_run, write_text
from evals.report import report
from evals.results import sheet_text
from evals.runner import ROOT, RunError, Wanted, make_run
from pipeline_oncall_agent.cli import Parser
from pipeline_oncall_agent.model.client import Effort
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.errors import PaidRunError
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.schema import FormatError


def _arm(text: str) -> tuple[Arm, int]:
    name, _, times = text.partition("=")
    number = int(times or 1)
    if number < 1:
        raise ValueError
    return Arm(name), number


def _parser() -> argparse.ArgumentParser:
    parser = Parser(
        prog="evals.run",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="ask the incidents and record the conversations")
    run.add_argument("--stage", type=Stage, choices=list(Stage), required=True)
    run.add_argument("--model", help="needed when an arm asks a model, and so is --effort")
    run.add_argument("--effort", choices=get_args(Effort))
    run.add_argument(
        "--arm",
        type=_arm,
        action="append",
        default=[],
        metavar="NAME[=REPETITIONS]",
        help="again for each arm; without it, every arm once",
    )
    run.add_argument(
        "--incident",
        action="append",
        default=[],
        metavar="ID",
        help="again for each incident; without it, the whole set",
    )
    run.add_argument("--resume", metavar="ID", help="go on with a run that stopped")
    for name, does in (("score", "score a recorded run"), ("report", "write its report")):
        command = commands.add_parser(name, help=does)
        command.add_argument("run", type=Path, help="the run's folder")
    return parser


def _run(options: argparse.Namespace, repo: Path) -> Path:
    repetitions = dict(options.arm)
    if len(repetitions) < len(options.arm):
        twice = next(arm for arm, _ in options.arm if [a for a, _ in options.arm].count(arm) > 1)
        raise RunError(f"--arm: names {twice} twice")
    wanted = Wanted(
        options.stage, repetitions, tuple(options.incident), options.model, options.effort
    )
    return make_run(
        wanted, options.resume, repo, lambda line: print(redacted(line), flush=True)
    ).path


def _score(options: argparse.Namespace) -> Path:
    run = load_run(options.run)
    write_text(run.path / "scores.json", sheet_text(run))
    return run.path / "scores.json"


def _report(options: argparse.Namespace) -> Path:
    run = load_run(options.run)
    repo = Repo.of(run)
    path, text = report_path(run, repo), report(run, repo)
    write_text(path, text)
    return path


def main(arguments: list[str] | None = None, repo: Path = ROOT) -> int:
    options = _parser().parse_args(arguments)
    try:
        if options.command == "run":
            print(_run(options, repo))
        else:
            print(_score(options) if options.command == "score" else _report(options))
        return 0
    except (RunError, NoReport, PaidRunError, FormatError) as error:
        print(f"evals.run: {redacted(str(error))}", file=sys.stderr)
    except KeyboardInterrupt:
        print("evals.run: stopped by hand", file=sys.stderr)
    except Exception:
        # An error from a library can quote a header.
        print(redacted(traceback.format_exc()), file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
