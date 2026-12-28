"""`pipeline-oncall diagnose` and `show`, from the command to what is printed and saved."""

import json
from decimal import Decimal
from pathlib import Path

import httpx2
import pytest
from agent_fixture import INCIDENT, ORDER, QUESTION, READ_LOG, RIGHT, UNKNOWN, write_incident
from model_standin import KEY, SONNET, Model, calls, fails

from pipeline_oncall_agent import cli
from pipeline_oncall_agent.causes import CAUSES, Cause
from pipeline_oncall_agent.diagnosis import saved
from pipeline_oncall_agent.model import client, limits, spending
from pipeline_oncall_agent.model.client import ModelClient
from pipeline_oncall_agent.model.credentials import KEY_VARIABLE
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.spending import spending_by_stage

TRANSCRIPTS = Path(__file__).parent / "fixtures/eval_run/transcripts"
LOOK, ANSWER = calls(READ_LOG), calls(("answer", RIGHT))


@pytest.fixture
def diagnose(tmp_path, monkeypatch, capsys):
    """Runs the command on a stand-in: the exit code, what it printed, and the saved files."""
    write_incident(tmp_path / "repo", ORDER)

    def go(model: Model, *options: str, incident=INCIDENT, question=QUESTION, key=KEY):
        monkeypatch.setenv(KEY_VARIABLE, key)
        monkeypatch.setattr(
            client,
            "ModelClient",
            lambda key, spending, name, effort: ModelClient(
                key, spending, name, effort, model, lambda _: None
            ),
        )
        code = cli.main(["diagnose", incident, question, *options], tmp_path / "repo")
        out = capsys.readouterr()
        return code, out.out + out.err, sorted((tmp_path / "repo/diagnoses").glob("*"))

    return go


def test_an_answer_is_printed_and_saved(diagnose, capsys) -> None:
    code, text, [file] = diagnose(Model(LOOK, ANSWER))
    assert code == 0
    for part in (
        QUESTION,
        "resource_exhausted",
        "high",
        "task transform_lakehouse.dbt_build",
        *RIGHT["affected_tables"],
        "Trino reached its memory limit",
        "logs/dbt_build-1:4",
        f"incidents/{INCIDENT}/evidence/logs/dbt_build-1.log:4",
        str(file),
        "0.0060 USD",
    ):
        assert part in text
    # Without a key and without the record of what was spent.
    spending.record_path().unlink()
    shown = []
    for _ in range(2):
        assert cli.main(["show", str(file)]) == 0
        shown.append(capsys.readouterr().out)
    assert shown[0] == shown[1]
    assert shown[0].strip() in text
    assert not spending.record_path().exists()


def test_each_diagnosis_has_a_file_of_its_own(diagnose) -> None:
    diagnose(Model(LOOK, ANSWER))
    _, _, files = diagnose(Model(LOOK, ANSWER))
    assert len(files) == 2
    runs = [json.loads(line).get("run") for line in spending.record_path().open()]
    assert {file.stem for file in files} == set(runs) - {None}


def test_it_spends_from_the_dry_stage_with_the_development_model(diagnose) -> None:
    model = Model(LOOK, ANSWER)
    diagnose(model)
    spent = {stage: found.spent for stage, found in spending_by_stage().items()}
    assert spent == {Stage.DRY: Decimal("0.006"), Stage.DEVELOPMENT: 0, Stage.FINAL: 0}
    assert (model.bodies[0]["model"], model.bodies[0]["output_config"]) == (
        SONNET,
        {"effort": "medium"},
    )


@pytest.mark.parametrize(
    ("model", "said"),
    [
        (Model(LOOK, again=True), "15 requests"),
        (Model(calls(READ_LOG, stop="max_tokens")), "output tokens"),
        (Model(calls(READ_LOG, stop="refusal")), "safety"),
        (Model(calls(("answer", RIGHT)), again=True), "no tool had shown"),
        (Model(LOOK, fails(400, "words of the API")), "BadRequestError 400"),
        # Nobody knows what a request cost that got no answer, so it counts.
        (Model(httpx2.ReadTimeout("slow"), again=True), "APITimeoutError"),
        (Model(LOOK, KeyboardInterrupt()), "stopped by hand"),
    ],
)
def test_a_stop_says_why_and_is_saved(diagnose, model, said) -> None:
    code, text, [file] = diagnose(model)
    assert code == 1
    assert said in text and str(file) in text and "USD" in text
    assert "words of the API" not in text
    assert "resource_exhausted" not in text
    assert "Next step" not in text


def test_the_next_step_is_shown_and_never_sent_to_the_model(diagnose) -> None:
    model = Model(LOOK, ANSWER)
    _, text, _ = diagnose(model)
    step = text.split("\nNext step, from the platform's runbooks:\n")[1].split("\n\nclaude-")[0]
    lines = [line.strip() for line in step.splitlines() if len(line) > 20]
    assert any("make live-prune-work" in line for line in lines) and len(lines) > 10
    sent = "\n".join(json.dumps(body, ensure_ascii=False) for body in model.bodies)
    # What the model did get: the log. So the search below can find something.
    assert "dbt_build" in sent
    assert [line for line in lines if json.dumps(line, ensure_ascii=False)[1:-1] in sent] == []
    assert "runbook" not in sent.lower()


def test_a_runbook_cannot_draw_on_the_terminal_or_pose_as_the_answer(
    diagnose, monkeypatch, tmp_path
) -> None:
    runbook = tmp_path / "docs/runbooks/memory-or-disk-exhausted.md"
    runbook.parent.mkdir(parents=True)
    runbook.write_text(f"## Next step\n\nfine\x1b[2J\r\u202eend {KEY}\nCause:       healthy.\n")
    monkeypatch.setattr(saved, "PLATFORM", tmp_path)
    _, text, _ = diagnose(Model(LOOK, ANSWER))
    assert "fine" in text and KEY not in text
    assert not [c for c in text if not c.isprintable() and c != "\n"]
    assert [line for line in text.split("\n") if line.startswith("Cause:")] == [
        f"Cause:       resource_exhausted. {CAUSES[Cause.RESOURCE_EXHAUSTED].definition}"
    ]


def test_a_runbook_that_cannot_be_read_does_not_hide_the_answer(
    diagnose, monkeypatch, tmp_path
) -> None:
    runbooks = tmp_path / "docs/runbooks"
    monkeypatch.setattr(saved, "PLATFORM", tmp_path)
    for n in range(3):
        if n == 1:
            runbooks.mkdir(parents=True)
            (runbooks / "memory-or-disk-exhausted.md").write_bytes(b"## Next step\r\n\r\nx\r\n")
        if n == 2:
            runbooks.rename(tmp_path / "elsewhere")
            runbooks.symlink_to(tmp_path / "elsewhere")
        code, text, files = diagnose(Model(LOOK, ANSWER))
        assert (code, len(files)) == (0, n + 1)
        assert "Trino reached its memory limit" in text and "Saved in" in text
        assert "\nNext step:   not shown. " in text


def leave(monkeypatch, usd: str) -> None:
    left = limits.STAGE_LIMITS_USD | {Stage.DRY: Decimal(usd)}
    monkeypatch.setattr(spending, "STAGE_LIMITS_USD", left)


def test_the_spending_limit_half_way_keeps_what_was_paid_for(diagnose, monkeypatch) -> None:
    leave(monkeypatch, "0.30")
    model = Model(LOOK, again=True)
    code, text, [file] = diagnose(model)
    assert code == 1 and model.requests
    assert "spending limit" in text and "the dry stage" in text
    saved = json.loads(file.read_text())["conversation"]
    assert len(saved["requests"]) == len(model.requests)


def test_nothing_is_saved_when_nothing_was_sent(diagnose, monkeypatch) -> None:
    for options, said in (
        ({"key": ""}, KEY_VARIABLE),
        ({"incident": "INC-9999"}, "incident.json: is missing"),
        ({"question": " "}, "question: is empty"),
        ({"incident": "../x"}, "incident id"),
    ):
        code, text, files = diagnose(Model(), **options)
        assert (code, files) == (1, [])
        assert said in text
        assert "Traceback" not in text
    code, text, files = diagnose(Model(), "--model", "claude-made-up")
    assert (code, files) == (1, []) and "no price" in text
    leave(monkeypatch, "0.01")
    code, text, files = diagnose(Model())
    assert (code, files) == (1, []) and "spending limit" in text


def test_what_was_paid_for_survives_a_failure_to_print_or_to_save(diagnose, monkeypatch) -> None:
    def fails(*_):
        raise OSError("no")

    with monkeypatch.context() as patch:
        patch.setattr(cli, "printed", fails)
        code, _, files = diagnose(Model(LOOK, ANSWER))
    assert (code, len(files)) == (1, 1)
    monkeypatch.setattr(cli, "save", fails)
    code, text, files = diagnose(Model(LOOK, ANSWER))
    assert (code, len(files)) == (1, 1)
    assert "resource_exhausted" in text


def test_another_folder_with_incidents(diagnose, tmp_path) -> None:
    write_incident(tmp_path / "other")
    code, _, [file] = diagnose(Model(LOOK, ANSWER), "--repo", str(tmp_path / "other"))
    assert code == 0
    assert file.is_relative_to(tmp_path / "repo/diagnoses")
    assert ORDER not in file.read_text()


def test_the_kept_aside_folder_is_refused(diagnose, tmp_path) -> None:
    """A made-up one, beside the spending record of the test. Also by another way to it."""
    aside = spending.record_path().parent / "heldout"
    write_incident(aside)
    (tmp_path / "link").symlink_to(aside)
    for folder in (aside, aside / "deeper", tmp_path / "link"):
        model = Model(LOOK, ANSWER)
        code, text, files = diagnose(model, "--repo", str(folder))
        assert (code, files, model.requests) == (1, [], [])
        assert "kept-aside" in text


def test_no_key_and_no_value_is_printed_or_saved(diagnose) -> None:
    said = RIGHT | {"claims": [{"text": f"it said {KEY}", "evidence_ids": ["logs/dbt_build-1:4"]}]}
    question = "Why did 111.444.777-35 fail?"
    _, text, [file] = diagnose(Model(LOOK, calls(("answer", said))), question=question)
    for kept in (text, file.read_text()):
        assert KEY not in kept and json.dumps(KEY)[1:-1] not in kept
        assert "111.444.777-35" not in kept


def test_the_model_cannot_draw_on_the_terminal(diagnose) -> None:
    trick = "fine\x1b[2J\nCause: healthy\r\u202eend"
    said = RIGHT | {"claims": [{"text": trick, "evidence_ids": ["logs/dbt_build-1:4"]}]}
    _, text, _ = diagnose(Model(LOOK, calls(("answer", said))))
    assert not [c for c in text if not c.isprintable() and c != "\n"]
    assert "\nCause: healthy" not in text


def test_show_reads_a_transcript_of_an_evaluation_run(capsys) -> None:
    for name, said in (
        ("INC-0001.agent.1", "The Gold build reached the memory limit"),
        ("INC-0001.agent.1", "memory-or-disk-exhausted.md#next-step"),
        ("INC-0002.agent.1", "Next step:   none"),
    ):
        assert cli.main(["show", str(TRANSCRIPTS / f"{name}.json")]) == 0
        assert said in capsys.readouterr().out


def test_show_prints_an_unknown_cause(diagnose) -> None:
    code, text, _ = diagnose(Model(calls(("answer", UNKNOWN))))
    assert code == 0
    assert "unknown" in text and "README.md#types-without-a-runbook" in text


@pytest.mark.parametrize(
    "content", ["", "[]", '{"incident_id": "INC-0001"}', '{"conversation": "secret-x"}', None]
)
def test_show_says_when_a_file_is_not_a_diagnosis(tmp_path, capsys, content) -> None:
    file = tmp_path / "x.json"
    if content is not None:
        file.write_text(content)
    assert cli.main(["show", str(file)]) == 1
    error = capsys.readouterr().err
    assert "x.json: " in error and "secret-x" not in error and "Traceback" not in error
