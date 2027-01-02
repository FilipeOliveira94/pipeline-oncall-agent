"""Lineage of a real platform: a recording made from it gives the same answers.

By hand, with only its MinIO up: ``uv run pytest -s -m integration tests/test_lineage_live.py``,
with ``POA_MINIO_ADDRESS``, ``POA_MINIO_USER`` and ``POA_MINIO_PASSWORD``, and in ``POA_LINEAGE``
the questions, such as ``bioguardia_operations.mart_x:upstream``. It prints no run id.
"""

import json
import os
import time
from pathlib import Path

import pytest
from agent_fixture import write_incident

from pipeline_oncall_agent.collectors.base import Collectors
from pipeline_oncall_agent.collectors.buckets import Buckets
from pipeline_oncall_agent.collectors.items import Limits, Result
from pipeline_oncall_agent.collectors.live import Live
from pipeline_oncall_agent.collectors.recorded import Recorded
from pipeline_oncall_agent.gate import Gate

pytestmark = pytest.mark.integration


def said(result: Result) -> str:
    """Without ids and links, which are not the same in a recording."""
    said = repr(([item.fields for item in result.items], result.left_out, result.missing))
    return said.replace("the recording has", "MinIO has").replace(" of a Gold build", "")


def test_a_recording_of_the_platform_gives_its_answers(tmp_path: Path) -> None:
    gate = Gate(write_incident(tmp_path), "INC-0001")
    login = (os.environ[f"POA_MINIO_{name}"] for name in ("ADDRESS", "USER", "PASSWORD"))
    platform = Live(None, Buckets(gate, *login), None, None)  # type: ignore[arg-type]
    whole = Limits(10**9, 10**12, 10**9)
    live = Collectors(platform, whole)
    for kind in ("lineage", "manifest_nodes"):
        rows = "".join(f"{json.dumps(record.fields)}\n" for record in live.records(kind))
        (tmp_path / f"incidents/INC-0001/evidence/{kind}.jsonl").write_text(rows)
        print(f"{kind}: {rows.count(chr(10))} records")
    recorded = Collectors(Recorded(gate), whole)
    for question in os.environ["POA_LINEAGE"].split():
        begun = time.monotonic()
        default = Collectors(platform).lineage(*question.split(":"))
        seconds = time.monotonic() - begun
        answer = live.lineage(*question.split(":"))
        print(f"{question}: {len(default.items)} of {len(answer.items)} shown, {seconds:.1f} s")
        same = said(answer) == said(recorded.lineage(*question.split(":")))
        assert answer.items and same, question
    for run in sorted({(row.dag_id, row.run_id) for row in gate.evidence().lineage}):
        same = said(live.run_lineage(*run)) == said(recorded.run_lineage(*run))
        assert same, "a run has another answer in the recording"
