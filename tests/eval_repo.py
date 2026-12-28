"""A made-up repository with 12 incidents and a run on them, in a temporary folder.

The incidents are copies of the two fixtures. Each repetition is a word of 12 letters, one per
incident in the order of `IDS`: Right, cause Alone, Wrong, Unknown, or No valid answer.
"""

import json
import shutil
from decimal import Decimal
from pathlib import Path

from evals.incident_set import build_set, set_hash
from tests.test_settings_contract import SOUND, entry

FIXTURES = Path(__file__).parent / "fixtures"
IDS = [f"INC-1{n:03d}" for n in range(1, 13)]
HEALTHY = IDS[10:]
SCENARIOS = dict(zip(IDS, [*range(1, 11), 21, 22], strict=True))  # None of them is retired.
ORIGINS = ["planted"] * 4 + ["injected"] * 4 + ["planted", "real"] + ["normal"] * 2
DIFFICULTIES = ["direct"] * 6 + ["indirect"] * 4 + [None] * 2
WORDS = {
    "agent": ["RRRRRRRAWNRR", "RRRRRRRRWURR", "RRRRRRAAWNRR"],
    "model_baseline": ["RRRAAAWWUNRW"] * 2,
    "rules_baseline": ["AAAWWUUNNNRU"],
}
MART = "bioguardia_operations.mart_bioguardia_patrol_coverage"
FINDINGS = "bioguardia_operations.fct_bioguardia_operations_quality_findings"
SILVER = "silver.bioguardia_ops__patrols"
# The first incident expects a Silver table too, and the tenth one expects no Gold table.
TABLES = {IDS[0]: [MART, FINDINGS, SILVER], IDS[9]: [SILVER]}
SECONDS = {"agent": 20.0, "model_baseline": 5.0, "rules_baseline": 0.5}


def change(path: Path, edit) -> None:
    data = json.loads(path.read_text())
    edit(data)
    path.write_text(json.dumps(data))


def write(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def build_repo(root: Path) -> Path:
    for i, origin, difficulty in zip(IDS, ORIGINS, DIFFICULTIES, strict=True):
        source = "INC-0002" if i in HEALTHY else "INC-0001"
        evidence, answers = root / "incidents" / i, root / "evals/answers" / i
        shutil.copytree(FIXTURES / "incidents" / source, evidence)
        shutil.copytree(FIXTURES / "answers" / source, answers)
        for file in (evidence / "evidence/incident.json", *answers.iterdir()):
            change(file, lambda data, i=i: data.update(incident_id=i))
        if i in TABLES:
            tables = TABLES[i]
            change(answers / "expected.json", lambda d, t=tables: d.update(affected_tables=t))
        about = {"question": f"What happened in {i}?", "origin": origin, "difficulty": difficulty}
        write(answers / "about.json", {"incident_id": i} | about)
        write_entry(root, i, SCENARIOS[i], question=about["question"])
    hashes = {f"INC-2{n:03d}": "0" * 64 for n in range(12)}
    write(root / "evals/kept_aside.json", {"hashes": hashes, "corrections": []})
    return root


def write_entry(root: Path, i: str, scenario: int, **changed) -> None:
    """Made up, so that no test depends on what a committed entry is."""
    data = entry(scenario, SOUND.get(scenario, {})).model_dump(mode="json")
    write(root / "evals/incidents" / f"{i}.json", data | {"incident_id": i} | changed)


def form(cause, thing, tables, *cited, confidence="high", refused=None) -> dict:
    kind, _, name = (thing or "").partition(" ")
    answer = {
        "cause": cause,
        "object": {"kind": kind, "name": name} if thing else None,
        "claims": [{"text": "words of the model", "evidence_ids": list(cited)}] if cited else [],
        "affected_tables": tables,
        "runbook_section": None,
        "confidence": confidence,
    }
    problem = "words about the form" if refused else None
    return {"kind": "form", "input": answer, "refused": refused, "problem": problem}


BUILD, SILVER_TASK = "task transform_lakehouse.dbt_build", "task transform_lakehouse.silver"
ON_A_FAILURE = {
    "R": form("resource_exhausted", BUILD, [MART, FINDINGS], "step_runs:3"),
    "A": form("resource_exhausted", SILVER_TASK, [MART], "step_runs:3", "logs/dbt_build-1:3"),
    "W": form("service_unavailable", "service trino", [], "airflow_runs:1", confidence="low"),
    "U": form("unknown", None, []),
    "N": form("resource_exhausted", BUILD, "none", "step_runs:3", refused="form"),
}
ON_A_HEALTHY_RUN = {
    "R": form("healthy", None, [], "step_runs:1"),
    "W": form("drop_not_delivered", SILVER_TASK, [], "step_runs:2"),
    "U": form("unknown", None, []),
}


def conversation(step: dict, arm: str = "agent", ended: str | None = None) -> dict:
    """One request of 0.003 USD, except for the rules."""
    usage = {"input_tokens": 1000, "output_tokens": 100}
    usage |= {"cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}
    request = {"model": "claude-sonnet-5-6", "stop_reason": "end_turn", "usage": usage}
    return {
        "ended": ended or ("limit" if step["refused"] else "answered"),
        "error": "API: 529" if ended == "error" else None,
        "seconds": SECONDS[arm],
        "requests": [] if arm == "rules_baseline" else [request],
        "steps": [] if ended == "error" else [step],
    }


def add_run(root: Path, name: str, words=WORDS, ids=IDS, **info) -> Path:
    """The run as its files. `info` replaces fields of run.json."""
    path = root / "evals/runs" / name
    text = build_set(ids, root / "incidents", root / "evals/answers").as_text()
    path.mkdir(parents=True)
    (path / "incidents.json").write_text(text)
    data = json.loads((FIXTURES / "eval_run/run.json").read_text())
    asking = {arm: "0" * 64 for arm in words if arm != "rules_baseline"}
    data |= {
        "id": name,
        "started_at": "2026-12-27T12:00:00Z",
        "incident_set_sha256": set_hash(text),
        "incidents": list(ids),
        "repetitions": {arm: len(repetitions) for arm, repetitions in words.items()},
        "prompt_sha256": asking,
        "tools_sha256": asking,
    }
    write(path / "run.json", data | info)
    usd = Decimal(0)
    for arm, repetitions in words.items():
        for n, word in enumerate(repetitions, start=1):
            for i, letter in zip(ids, word, strict=True):
                step = (ON_A_HEALTHY_RUN if i in HEALTHY else ON_A_FAILURE)[letter]
                put(path, i, arm, n, conversation(step, arm))
                usd += 0 if arm == "rules_baseline" else Decimal("0.003")
    spent(path, usd)
    return path


def put(path: Path, i: str, arm: str, n: int, talk: dict, folder="transcripts", extra="") -> None:
    data = {"run_id": path.name, "incident_id": i, "arm": arm, "repetition": n}
    write(path / folder / f"{i}.{arm}.{n}{extra}.json", data | {"conversation": talk})


def spent(path: Path, settled, unsettled="0", requests=0) -> None:
    amounts = {"settled_usd": str(settled), "unsettled_usd": unsettled}
    write(path / "spending.json", {"run_id": path.name, **amounts, "unsettled_requests": requests})


def give_reason(root: Path, i: str, before: dict, reason="It was a mistake") -> None:
    """One more entry in the incident's changes.json."""
    path = root / "evals/answers" / i / "changes.json"
    old = json.loads(path.read_text())["changes"] if path.exists() else []
    new = {"date": "2026-12-27", "reason": reason, "before": before}
    write(path, {"incident_id": i, "changes": [*old, new]})
