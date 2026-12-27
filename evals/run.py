"""Recorded runs of the benchmark.

uv run python -m evals.run score evals/runs/<id>    # writes scores.json into the run

Needs no key, no platform and no network.
"""

import argparse
import sys
from pathlib import Path

from evals.record import load_run, write_text
from evals.results import sheet_text
from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.schema import FormatError


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="evals.run", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    score = commands.add_parser("score", help="score a recorded run")
    score.add_argument("run", type=Path, help="the run's folder")
    options = parser.parse_args(arguments)
    try:
        run = load_run(options.run)
        write_text(run.path / "scores.json", sheet_text(run))
    except FormatError as error:
        print(f"evals.run: {redacted(str(error))}", file=sys.stderr)
        return 1
    print(run.path / "scores.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
