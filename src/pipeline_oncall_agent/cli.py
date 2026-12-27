"""The command line.

pipeline-oncall spending    # what each stage has spent and what is left; needs no key
"""

from __future__ import annotations

import argparse
import sys
import traceback
from decimal import Decimal
from typing import NoReturn

from pipeline_oncall_agent.model.credentials import redacted
from pipeline_oncall_agent.model.errors import PaidRunError
from pipeline_oncall_agent.model.limits import TOTAL_LIMIT_USD
from pipeline_oncall_agent.model.spending import spending_by_stage


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        """It quotes the argument, and somebody may try to give the key as one."""
        super().error(redacted(message))


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="pipeline-oncall", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("spending", help="what each stage has spent and what is left, in USD")
    return parser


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


def main(arguments: list[str] | None = None) -> int:
    _parser().parse_args(arguments)
    try:
        print(redacted(_spending()))
        return 0
    except PaidRunError as exc:
        print(f"pipeline-oncall: {redacted(str(exc))}", file=sys.stderr)
    except Exception:
        # An error from a library can quote a header.
        print(redacted(traceback.format_exc()), file=sys.stderr)
    return 1
