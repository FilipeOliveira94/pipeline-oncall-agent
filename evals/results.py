"""The scores, tokens and cost of a run: what `scores.json` holds.

Adapted from `evals/harness/results.py` of governed-metrics-mcp at e1dbbde.
"""

import json
from collections.abc import Iterable
from dataclasses import asdict
from decimal import Decimal
from typing import Any

from evals.record import Run, Transcript
from evals.score import Score, score
from pipeline_oncall_agent.model.prices import Usage


def scores(run: Run) -> list[tuple[Transcript, Score]]:
    return [(t, score(run.incidents[t.incident_id], t.conversation)) for t in run.transcripts]


def usage(transcripts: Iterable[Transcript]) -> Usage:
    used = [request.usage for t in transcripts for request in t.conversation.requests]
    return Usage(
        sum(u.input_tokens for u in used),
        sum(u.output_tokens for u in used),
        sum(u.cache_read_input_tokens for u in used),
        sum(u.cache_creation_input_tokens for u in used),
    )


def cost(run: Run, transcripts: Iterable[Transcript]) -> Decimal:
    """Request by request, because the price can depend on the length of a prompt."""
    requests = [request for t in transcripts for request in t.conversation.requests]
    if run.info.model is None:
        return Decimal(0)
    return sum((run.info.model.cost_usd(request.usage) for request in requests), Decimal(0))


def score_sheet(run: Run) -> dict[str, Any]:
    """CI works it out again from the transcripts and compares."""
    everything = [*run.transcripts, *run.failed]
    return {
        "run": run.info.id,
        # Not empty: the counts below are not of the whole run.
        "missing": run.missing,
        "conversations": [
            {
                "incident_id": transcript.incident_id,
                "arm": transcript.arm,
                "repetition": transcript.repetition,
                "ended": transcript.conversation.ended,
                **asdict(found),
                "points": str(found.points),
                "sent_back_for_form": transcript.conversation.refusals("form"),
                "sent_back_for_invented_id": transcript.conversation.refusals("invented_id"),
                "requests": len(transcript.conversation.requests),
                "usage": asdict(usage([transcript])),
                "cost_usd": _usd(cost(run, [transcript])),
                "seconds": transcript.conversation.seconds,
            }
            for transcript, found in scores(run)
        ],
        "failed_attempts": len(run.failed),
        "usage": asdict(usage(everything)),
        "cost_usd": _usd(cost(run, everything)),
    }


def sheet_text(run: Run) -> str:
    return json.dumps(score_sheet(run), indent=1, ensure_ascii=False) + "\n"


def _usd(amount: Decimal) -> str:
    """One spelling for one amount: 0.5 and 0.50 are written alike."""
    return f"{amount:.8f}"
