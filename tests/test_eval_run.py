"""The files of a run: scored again in CI, and refused when they do not fit together."""

import json
import shutil
from decimal import Decimal
from pathlib import Path

import pytest

from evals.incident_set import IncidentSet, build_entry, build_set, set_hash
from evals.record import load_run, write_text
from evals.results import cost, scores, sheet_text
from evals.run import main
from pipeline_oncall_agent.conversation import Conversation, Draft, Form, Request
from pipeline_oncall_agent.evidence import load_evidence
from pipeline_oncall_agent.model.prices import Usage
from pipeline_oncall_agent.schema import FormatError, parse

ROOT = Path(__file__).parents[1]
FIXTURES = Path(__file__).parent / "fixtures"
HAND_WRITTEN = FIXTURES / "eval_run"
RECORDED = sorted(path.parent for path in (ROOT / "evals" / "runs").glob("*/run.json"))
FIRST = "transcripts/INC-0001.agent.1.json"


@pytest.fixture
def copy(tmp_path) -> Path:
    return Path(shutil.copytree(HAND_WRITTEN, tmp_path / "eval_run"))


def change(path: Path, edit) -> None:
    data = json.loads(path.read_text())
    edit(data)
    path.write_text(json.dumps(data))


# --- Scored again


@pytest.mark.parametrize("path", [HAND_WRITTEN, *RECORDED], ids=lambda path: path.name)
def test_a_recorded_run_scores_as_it_did(path: Path) -> None:
    assert sheet_text(load_run(path)) == (path / "scores.json").read_text()


def test_the_hand_written_run_has_the_scores_worked_out_by_hand() -> None:
    """Not from scores.json, which the code writes."""
    run = load_run(HAND_WRITTEN)
    found = {
        t.name: (
            s.outcome.value,
            s.confident_and_wrong,
            s.false_alarm,
            (s.facts_found, s.facts),
            (s.ids_right, s.ids_cited),
            cost(run, [t]),
        )
        for t, s in scores(run)
    }
    assert found == {
        "INC-0001.agent.1": ("right", False, False, (1, 2), (1, 2), Decimal("0.023")),
        "INC-0001.agent.2": ("cause alone", True, False, (2, 2), (2, 2), Decimal("0.004")),
        "INC-0001.rules_baseline.1": ("cause alone", False, False, (1, 2), (1, 1), 0),
        "INC-0002.agent.1": ("right", False, False, (1, 1), (1, 1), Decimal("0.005")),
        "INC-0002.agent.2": ("wrong", True, True, (0, 1), (0, 1), Decimal("0.002")),
        "INC-0002.rules_baseline.1": ("no valid answer", False, False, (0, 1), (0, 0), 0),
    }


def test_a_failed_attempt_is_in_the_total_cost_and_has_no_score() -> None:
    run = load_run(HAND_WRITTEN)
    assert cost(run, run.failed) == Decimal("0.0025")
    sheet = json.loads(sheet_text(run))
    assert (sheet["cost_usd"], sheet["failed_attempts"]) == ("0.03650000", 1)
    assert len(sheet["conversations"]) == 6


def test_the_cost_is_at_the_prices_of_the_run(copy: Path) -> None:
    """2,000 input and 100 output tokens. The longer prompt has 10,000 tokens from the cache."""

    def prices(info) -> None:
        dear = {"input": "20", "cache_write": "25", "cache_read": "1", "output": "100"}
        info["model"] |= {"long_prompt_tokens": 9_999, "long_prompt_price": dear}
        info["model"]["price"]["input"] = "3"

    change(copy / "run.json", prices)
    run = load_run(copy)
    by_name = {t.name: cost(run, [t]) for t in run.transcripts}
    assert by_name["INC-0002.agent.1"] == Decimal("0.007")
    assert by_name["INC-0002.agent.2"] == Decimal("0.02")


def test_the_command_writes_the_sheet(copy: Path, capsys) -> None:
    (copy / "scores.json").unlink()
    assert main(["score", str(copy)]) == 0
    assert (copy / "scores.json").read_text() == (HAND_WRITTEN / "scores.json").read_text()
    (copy / "scores.json").unlink()
    change(copy / "run.json", lambda info: info.update(id="another"))
    assert main(["score", str(copy)]) == 1
    assert "id: is not the name of the folder" in capsys.readouterr().err
    assert not (copy / "scores.json").exists()


def test_a_stopped_run_is_scored_and_says_what_it_lacks(copy: Path) -> None:
    assert load_run(copy).missing == []
    (copy / "transcripts/INC-0002.agent.2.json").unlink()
    sheet = json.loads(sheet_text(load_run(copy)))
    assert (len(sheet["conversations"]), sheet["missing"]) == (5, ["INC-0002.agent.2"])
    shutil.rmtree(copy / "transcripts")
    assert len(load_run(copy).missing) == 6


# --- Files that do not fit


def _incident(name):
    return lambda data: data.update(incident_id=name)


def _model(data) -> None:
    data["conversation"]["requests"][1]["model"] = "claude-opus-5-6"


@pytest.mark.parametrize(
    ("file", "edit", "problem"),
    [
        ("incidents.json", lambda d: d["incidents"][0].update(question="Why?"), "is not the set"),
        ("run.json", lambda d: d.update(incidents=["INC-0001", "INC-0003"]), "not in the set"),
        ("run.json", lambda d: d.update(incidents=["INC-0002"]), "was not asked"),
        ("run.json", lambda d: d["repetitions"].update(agent=1), "arm or repetition"),
        ("run.json", lambda d: d["repetitions"].pop("rules_baseline"), "arm or repetition"),
        ("run.json", lambda d: d.update(model=None), "model: is there when"),
        ("run.json", lambda d: d.update(prompt_sha256={}), "prompt_sha256 and tools_sha256"),
        ("run.json", lambda d: d.pop("uncommitted_changes"), "uncommitted_changes"),
        (FIRST, _incident("INC-0002"), "is not named after"),
        (FIRST, _model, "another model"),
        (FIRST, lambda d: d.update(run_id="2026-12-26"), "is of another run"),
        (FIRST, lambda d: d["conversation"].update(requests=[]), "has no request"),
        ("run.json", lambda d: d["model"]["price"].update(output="-10"), "above 0"),
        ("spending.json", lambda d: d.update(run_id="2026-12-26"), "is of another run"),
        ("spending.json", lambda d: d.update(settled_usd="-1"), "settled_usd"),
        ("spending.json", lambda d: d.pop("unsettled_requests"), "unsettled_requests"),
    ],
)
def test_a_run_whose_files_do_not_fit_is_refused(copy: Path, file, edit, problem) -> None:
    change(copy / file, edit)
    with pytest.raises(FormatError, match=problem):
        load_run(copy)


def test_an_attempt_that_failed_cannot_pass_as_a_transcript(copy: Path) -> None:
    (copy / FIRST).write_text(
        (copy / "failed/INC-0001.agent.2.1.json")
        .read_text()
        .replace('"repetition": 2', '"repetition": 1')
    )
    with pytest.raises(FormatError, match="how it ended does not fit the folder"):
        load_run(copy)


def test_the_rules_baseline_asks_no_model(copy: Path) -> None:
    request = json.loads((copy / FIRST).read_text())["conversation"]["requests"][0]
    file = copy / "transcripts/INC-0001.rules_baseline.1.json"
    change(file, lambda data: data["conversation"].update(requests=[request]))
    with pytest.raises(FormatError, match="another model"):
        load_run(copy)


def test_a_malformed_file_is_named_without_its_content(copy: Path) -> None:
    planted = "patrol PAT-000123 of zone 7"
    change(copy / FIRST, lambda data: data.update(arm=planted))
    with pytest.raises(FormatError, match="INC-0001.agent.1.json: arm: ") as caught:
        load_run(copy)
    assert "PAT-000123" not in str(caught.value)
    # As a name in a dictionary, where the path of the error would repeat it.
    change(copy / "run.json", lambda info: info["tools_sha256"].update({planted: "x"}))
    with pytest.raises(FormatError, match="tools_sha256.<unknown name>") as caught:
        load_run(copy)
    assert "PAT-000123" not in str(caught.value)


def test_a_key_is_never_written(tmp_path) -> None:
    with pytest.raises(FormatError, match="was not written"):
        write_text(tmp_path / "scores.json", '{"x": "sk-ant-' + 'api03-abcdefghij"}')
    assert not (tmp_path / "scores.json").exists()


def test_a_file_cut_short_by_a_kill_is_not_part_of_the_run(copy: Path) -> None:
    (copy / f"{FIRST}.part").write_text('{"run_id": "eval')
    assert len(load_run(copy).transcripts) == 6
    write_text(copy / FIRST, (copy / FIRST).read_text())
    assert not (copy / f"{FIRST}.part").exists()


# --- How a conversation may end


@pytest.mark.parametrize(
    ("refused", "ended", "kept"),
    [
        ([], "error", 0),
        (["form", "invented_id"], "error", 2),
        (["invented_id"] * 3, "invented evidence ids", 3),
        ([None], "answered", 1),
        # An arm that goes on after an accepted form has a bug. Its requests did cost money.
        ([None, "form"], "error", 0),
    ],
)
def test_a_stop_keeps_what_a_conversation_already_was(refused, ended, kept) -> None:
    draft, accepted = Draft(), _conversation()["steps"][-1]["input"]
    draft.requests.append(Request(model="m", stop_reason=None, usage=Usage(1, 1, 0, 0)))
    draft.steps += [
        Form(kind="form", input=accepted, refused=why, problem="x" if why else None)
        for why in refused
    ]
    found = draft.stopped("stopped by hand")
    assert (found.ended, len(found.steps), len(found.requests)) == (ended, kept, 1)
    assert found.error == ("stopped by hand" if ended == "error" else None)


def _conversation() -> dict:
    return json.loads((HAND_WRITTEN / FIRST).read_text())["conversation"]


def _with_returns(number: int, ended: str) -> str:
    """`number` forms with an invented id, and the accepted form when it was answered."""
    data = _conversation()
    returned, accepted = data["steps"][2:]
    data["steps"] = [returned] * number + ([accepted] if ended == "answered" else [])
    return json.dumps(data | {"ended": ended})


def test_two_forms_with_an_invented_id_go_back_and_the_third_ends_it() -> None:
    assert parse(Conversation, _with_returns(2, "answered"), "x").answer is not None
    assert parse(Conversation, _with_returns(3, "invented evidence ids"), "x").answer is None
    for number, ended in (
        (3, "answered"),
        (3, "limit"),
        (2, "invented evidence ids"),
        (4, "invented evidence ids"),
    ):
        with pytest.raises(FormatError, match="steps: "):
            parse(Conversation, _with_returns(number, ended), "x")


@pytest.mark.parametrize(
    ("edit", "problem"),
    [
        (lambda c: c.update(ended="limit"), "only an answered one"),
        (lambda c: c["steps"].pop(), "only an answered one"),
        (lambda c: c["steps"].append(c["steps"][0]), "only an answered one"),
        (lambda c: c.update(error="API: 529"), "error: is there when"),
        (lambda c: c["steps"][3].update(problem="x"), "a form that went back has a problem"),
        (lambda c: c["steps"][3]["input"].update(cause="no idea"), "the accepted form: cause"),
        (lambda c: c["requests"][0]["usage"].update(input_tokens=-1), "whole number"),
        (lambda c: c["requests"][0]["usage"].update(cached=1), "cached"),
    ],
)
def test_a_record_that_contradicts_itself_is_refused(edit, problem) -> None:
    data = _conversation()
    edit(data)
    with pytest.raises(FormatError, match=problem):
        parse(Conversation, json.dumps(data), "x")


# --- The incident set


def entry(answers: Path = FIXTURES / "answers"):
    question = "Why is patrol coverage old?"
    return build_entry("INC-0001", question, "injected", "direct", FIXTURES / "incidents", answers)


def test_the_copy_in_the_run_is_what_the_loader_builds() -> None:
    assert load_run(HAND_WRITTEN).incidents["INC-0001"] == entry()


def test_the_set_of_the_repo_is_the_one_in_the_run() -> None:
    folders = (FIXTURES / "incidents", FIXTURES / "answers")
    text = (HAND_WRITTEN / "incidents.json").read_text()
    assert build_set(["INC-0002", "INC-0001", "INC-0002"], *folders).as_text() == text


@pytest.mark.parametrize(
    ("changed", "problem"),
    [
        ({"incident_id": "INC-0002"}, "about.json: incident_id: is not the name of the folder"),
        ({"origin": "PAT-000123"}, "about.json: origin: "),
        ({"difficulty": None}, "INC-0001: .*origin and difficulty: do not fit"),
        ({"answer": "PAT-000123"}, "about.json: answer: "),
    ],
)
def test_what_is_said_about_an_incident_has_to_fit(tmp_path, changed, problem) -> None:
    answers = Path(shutil.copytree(FIXTURES / "answers", tmp_path / "answers"))
    change(answers / "INC-0001/about.json", lambda data: data.update(changed))
    with pytest.raises(FormatError, match=problem) as caught:
        build_set(["INC-0001"], FIXTURES / "incidents", answers)
    assert "PAT-000123" not in str(caught.value)


def test_the_set_knows_the_same_ids_as_the_evidence() -> None:
    evidence, known = load_evidence(FIXTURES / "incidents", "INC-0001"), entry()
    sources = [*known.evidence_lines, "incident", "logs/none", "info", ""]
    ids = [f"{s}:{n}" for s in sources for n in (*range(8), "01", "x", "", "1:1", "٣")]
    assert [known.has(i) for i in ids] == [evidence.has(i) for i in ids]
    assert sum(map(known.has, ids)) == sum(known.evidence_lines.values())


def test_a_changed_answer_or_recording_changes_the_hash(tmp_path) -> None:
    def hashed(incidents: Path, answers: Path) -> str:
        built = build_entry("INC-0001", "Why?", "injected", "direct", incidents, answers)
        return set_hash(IncidentSet(incidents=(built,)).as_text())

    incidents, answers = tmp_path / "incidents", tmp_path / "answers"
    shutil.copytree(FIXTURES / "incidents", incidents)
    shutil.copytree(FIXTURES / "answers", answers)
    first = hashed(incidents, answers)
    assert first == hashed(FIXTURES / "incidents", FIXTURES / "answers")
    log = incidents / "INC-0001/evidence/logs/dbt_build-1.log"
    log.write_text(log.read_text().replace("\n", " \n", 1))
    second = hashed(incidents, answers)
    change(answers / "INC-0001/supporting.json", lambda d: d["facts"].pop())
    assert len({first, second, hashed(incidents, answers)}) == 3


def test_the_reason_for_a_change_is_part_of_the_set(tmp_path) -> None:
    answers = Path(shutil.copytree(FIXTURES / "answers", tmp_path / "answers"))
    reason = {
        "date": "2026-12-27",
        "reason": "The findings table was skipped too",
        "before": {"affected_tables": ["bioguardia_operations.mart_bioguardia_patrol_coverage"]},
    }
    file = answers / "INC-0001/changes.json"
    file.write_text(json.dumps({"incident_id": "INC-0001", "changes": [reason]}))
    assert [c.reason for c in entry(answers).changes] == [reason["reason"]]
    for wrong in ({"reason": " "}, {"before": {}}, {"before": {"note": "x"}}):
        file.write_text(json.dumps({"incident_id": "INC-0001", "changes": [reason | wrong]}))
        with pytest.raises(FormatError, match="changes.json: changes.0"):
            entry(answers)
    file.write_text(json.dumps({"incident_id": "INC-0002", "changes": [reason]}))
    with pytest.raises(FormatError, match="is not the name of the folder"):
        entry(answers)


@pytest.mark.parametrize(
    ("changed", "problem"),
    [
        ({"origin": "normal"}, "do not fit the expected cause"),
        ({"difficulty": None}, "do not fit the expected cause"),
        ({"incident_id": "INC-0009"}, "is of another incident"),
        ({"evidence_lines": {"step_runs": 2}}, "an id is not in the evidence"),
    ],
)
def test_an_entry_that_contradicts_itself_is_refused(changed, problem) -> None:
    data = json.loads((HAND_WRITTEN / "incidents.json").read_text())
    data["incidents"][0] |= changed
    with pytest.raises(FormatError, match=problem):
        parse(IncidentSet, json.dumps(data), "x")


def test_a_set_has_one_order() -> None:
    data = json.loads((HAND_WRITTEN / "incidents.json").read_text())
    for incidents in (data["incidents"][::-1], [data["incidents"][0]] * 2):
        with pytest.raises(FormatError, match="order of their ids"):
            parse(IncidentSet, json.dumps({"incidents": incidents}), "x")
