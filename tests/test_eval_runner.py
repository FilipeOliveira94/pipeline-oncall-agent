"""The runner, from the command to the files of a run, with stand-in arms and a stand-in model."""

import json
import os
import re
import shutil
import signal
import subprocess
from dataclasses import fields, is_dataclass
from decimal import Decimal
from pathlib import Path

import httpx2
import pytest
from eval_repo import HEALTHY, IDS, build_repo, change, write_entry
from model_standin import KEY, SONNET, Model, fails, says
from pydantic import BaseModel

from evals import runner
from evals.arms import ARMS, ArmSetup
from evals.catalogue import RETIRED, Entry
from evals.expected import AnswerKey
from evals.incident_set import SetEntry, build_set
from evals.record import Arm, load_run
from evals.results import cost, sheet_text
from evals.run import main
from pipeline_oncall_agent.conversation import Ended, Form, Remark
from pipeline_oncall_agent.gate import Gate
from pipeline_oncall_agent.model.client import ModelClient
from pipeline_oncall_agent.model.credentials import KEY_VARIABLE
from pipeline_oncall_agent.model.spending import Spending

ROOT = Path(__file__).parents[1]
FIXTURES = Path(__file__).parent / "fixtures"
RUNS = "evals/runs"
DRY = ("--stage", "dry", "--model", SONNET, "--effort", "medium")
WHO = ("-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false")
UNKNOWN = {
    "cause": "unknown",
    "object": None,
    "affected_tables": [],
    "claims": [],
    "runbook_section": None,
    "confidence": "low",
}


def git(repo: Path, *arguments: str) -> str:
    done = subprocess.run(["git", *WHO, *arguments], cwd=repo, check=True, capture_output=True)  # noqa: S603, S607
    return done.stdout.decode().strip()


def commit(repo: Path) -> None:
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "--allow-empty", "-m", "x")


@pytest.fixture
def repo(tmp_path) -> Path:
    """A repo with the two hand-made incidents recorded, and committed."""
    path = tmp_path / "repo"
    shutil.copytree(FIXTURES / "incidents", path / "incidents")
    shutil.copytree(FIXTURES / "answers", path / "evals" / "answers")
    shutil.copy(ROOT / "evals/kept_aside.json", path / "evals")
    git(path, "init", "-q")
    commit(path)
    return path


def submit(draft) -> Ended:
    draft.steps.append(Form(kind="form", input=UNKNOWN, refused=None, problem=None))
    return Ended.ANSWERED


def asks_once(question, gate, draft) -> Ended:
    draft.ask([{"role": "user", "content": question}])
    return submit(draft)


def rules(question, gate, draft) -> Ended:
    return submit(draft)


@pytest.fixture(autouse=True)
def arms(monkeypatch) -> dict:
    """The table of arms of this test."""
    monkeypatch.setattr("evals.runner.ARMS", table := {})
    table[Arm.AGENT] = ArmSetup(asks_once, "Diagnose.", (), {"max_requests": 20})
    return table


@pytest.fixture
def run(repo, monkeypatch):
    """Runs the command against a stand-in model: `run(model, *options)`."""

    def command(model: Model, *options: str) -> int:
        monkeypatch.setenv(KEY_VARIABLE, KEY)
        monkeypatch.setattr(
            "pipeline_oncall_agent.model.client.ModelClient",
            lambda key, spending, name, effort: ModelClient(
                key, spending, name, effort, model, lambda _: None
            ),
        )
        return main(["run", *options], repo)

    return command


def only_run(repo: Path) -> Path:
    [path] = (repo / RUNS).iterdir()
    return path


def always() -> Model:
    return Model(says(), again=True)


# --- What an arm gets


def reachable(*things: object) -> list[object]:
    """Everything in what an arm got: fields, attributes, items and keys, private ones too."""
    found, todo, seen = [], list(things), set()
    while todo:
        thing = todo.pop()
        if id(thing) in seen:
            continue
        seen.add(id(thing))
        found.append(thing)
        if isinstance(thing, dict):
            todo += [*thing.keys(), *thing.values()]
        elif isinstance(thing, list | tuple | set | frozenset):
            todo += thing
        elif isinstance(thing, BaseModel):
            todo += [getattr(thing, name) for name in type(thing).model_fields]
        elif is_dataclass(thing) and not isinstance(thing, type):
            todo += [getattr(thing, field.name) for field in fields(thing)]
        elif type(thing).__module__.startswith("pipeline_oncall_agent"):
            todo += list(vars(thing).values()) if hasattr(thing, "__dict__") else []
    return found


def tokens_in(things: list[object]) -> set[str]:
    return set(re.findall(r"token[0-9]+", " ".join(map(str, things))))


def test_an_arm_gets_the_question_and_the_evidence_and_nothing_else(repo, run, arms) -> None:
    """A token in every free text and name of the answer key. The closed lists cannot hold one:
    for them, nothing that has them may be reachable."""
    answers = repo / "evals/answers/INC-0001"
    key = {
        "expected.json": {
            "incident_id": "INC-0001",
            "cause": "resource_exhausted",
            "object": {"kind": "task", "name": "token1.token2"},
            "affected_tables": ["silver.token3"],
        },
        "supporting.json": {
            "incident_id": "INC-0001",
            "facts": [{"fact": "token4", "evidence_ids": ["step_runs:3"]}],
        },
        "changes.json": {
            "incident_id": "INC-0001",
            "changes": [{"date": "2026-12-27", "reason": "token5", "before": {"cause": "token6"}}],
        },
        "about.json": {
            "incident_id": "INC-0001",
            "question": "token7?",
            "origin": "injected",
            "difficulty": "direct",
        },
    }
    for name, content in key.items():
        (answers / name).write_text(json.dumps(content))
    commit(repo)
    got: list[object] = []

    def looks(question, gate, draft) -> Ended:
        got.extend(reachable(question, gate, gate.evidence(), draft))
        return asks_once(question, gate, draft)

    arms[Arm.AGENT] = ArmSetup(looks, "Diagnose.")
    model = always()
    assert run(model, *DRY, "--incident", "INC-0001") == 0
    # Only the question, in what the arm got and in what the model got.
    assert tokens_in(got) == {"token7"}
    assert tokens_in(model.bodies) == {"token7"}
    assert not any(isinstance(x, SetEntry | AnswerKey | Entry) for x in got)
    # The one folder in it is the gate's own, and the gate refuses what is not evidence.
    assert {x for x in got if isinstance(x, Path)} == {repo}
    assert sum(isinstance(x, Gate) for x in got) == 1

    # The same walk finds everything when an arm does get the entry.
    [entry] = build_set(["INC-0001"], repo / "incidents", repo / "evals/answers").incidents
    assert tokens_in(reachable(entry)) == {f"token{n}" for n in range(1, 8)}


def test_an_arm_sees_only_its_own_incident(repo, run, arms) -> None:
    seen = []

    def looks(question, gate, draft) -> Ended:
        seen.append((question, gate.evidence().info.incident_id))
        return rules(question, gate, draft)

    arms.clear()
    arms[Arm.RULES_BASELINE] = ArmSetup(looks)
    assert run(always(), "--stage", "dry") == 0
    assert seen == [
        ("Why is patrol coverage old?", "INC-0001"),
        ("Why did nothing load?", "INC-0002"),
    ]


# --- A whole run


def test_a_run_from_the_command_to_its_scores(repo, run, arms, capsys) -> None:
    arms[Arm.MODEL_BASELINE] = ArmSetup(asks_once, "Read the log.")
    arms[Arm.RULES_BASELINE] = ArmSetup(rules)
    model = always()
    options = ("--arm", "agent=2", "--arm", "model_baseline", "--arm", "rules_baseline")
    assert run(model, *DRY, *options) == 0
    path = only_run(repo)
    found = load_run(path)
    assert found.missing == [] and len(found.transcripts) == 8
    info = found.info
    assert re.fullmatch(r"\d{4}-\d\d-\d\d-dry-[0-9a-f]{8}", info.id)
    assert (info.stage, info.commit) == ("dry", git(repo, "rev-parse", "HEAD"))
    assert (info.model.name, info.model.effort) == (SONNET, "medium")
    assert info.repetitions == {"agent": 2, "model_baseline": 1, "rules_baseline": 1}
    assert info.limits == {"agent.max_requests": 20, "max_output_tokens": 16_000}
    assert info.prompt_sha256["agent"] != info.prompt_sha256["model_baseline"]
    # Every request had the prompt of its arm. Which arm goes first alternates, and the second
    # repetition comes after everything was asked once.
    prompts = [body["system"][0]["text"] for body in model.bodies]
    assert (
        prompts == ["Diagnose.", "Read the log.", "Read the log.", "Diagnose."] + ["Diagnose."] * 2
    )
    # 1,000 input and 100 output tokens at 2 and 10 USD per million, six times.
    assert found.spending.settled_usd == cost(found, found.transcripts) == Decimal("0.018")
    assert (found.spending.unsettled_usd, found.spending.unsettled_requests) == (0, 0)
    assert (path / "scores.json").read_text() == sheet_text(found)
    assert "0.0180 USD" in capsys.readouterr().out


def test_a_run_without_a_model_needs_no_key_and_cost_nothing(repo, arms, monkeypatch) -> None:
    monkeypatch.delenv(KEY_VARIABLE, raising=False)
    arms.clear()
    arms[Arm.RULES_BASELINE] = ArmSetup(rules)
    assert main(["run", "--stage", "dry"], repo) == 0
    path = only_run(repo)
    assert load_run(path).info.model is None
    assert json.loads((path / "spending.json").read_text()) == {
        "run_id": path.name,
        "settled_usd": "0",
        "unsettled_usd": "0",
        "unsettled_requests": 0,
    }


def test_a_timeout_stays_apart_from_what_was_paid(repo, run) -> None:
    """The client asks again and succeeds. Nobody knows what the first attempt cost."""
    model = Model(httpx2.ReadTimeout("x"), says(), says())
    assert run(model, *DRY) == 0
    found = load_run(only_run(repo))
    assert found.spending.settled_usd == cost(found, found.transcripts) == Decimal("0.006")
    assert found.spending.unsettled_requests == 1
    assert found.spending.unsettled_usd > Decimal("0.16")


# --- Before anything is asked


def nothing_happened(repo: Path, model: Model) -> bool:
    return not model.requests and not (repo / RUNS).exists()


@pytest.mark.parametrize(
    ("options", "problem"),
    [
        (("--stage", "final", *DRY[2:]), "the final stage comes with POA-22"),
        (("--stage", "dry"), "--model and --effort"),
        ((*DRY, "--arm", "model_baseline"), "model_baseline does not exist yet"),
        ((*DRY, "--arm", "agent", "--arm", "agent=2"), "--arm: names agent twice"),
        ((*DRY, "--incident", "INC-0003"), "INC-0003 is not in the set"),
        (("--stage", "dry", "--model", "claude-x", "--effort", "low"), "has no price"),
        ((*DRY, "--resume", "2026-12-27-dry-00000000"), "is missing"),
        ((*DRY, "--resume", "../answers"), "is not the id of a run"),
    ],
)
def test_a_run_that_cannot_start_leaves_nothing(repo, run, capsys, options, problem) -> None:
    model = always()
    assert run(model, *options) == 1
    assert problem in capsys.readouterr().err
    assert nothing_happened(repo, model)


def test_without_an_arm_or_a_recording_the_command_says_so(repo, run, arms, capsys) -> None:
    shutil.rmtree(repo / "evals/answers")
    commit(repo)
    assert run(always(), *DRY) == 1
    assert "no incident is recorded yet" in capsys.readouterr().err
    arms.clear()
    assert run(always(), *DRY) == 1
    assert "no arm exists yet" in capsys.readouterr().err


def test_the_real_table_fits_the_record() -> None:
    assert all((arm is Arm.RULES_BASELINE) == (setup.system is None) for arm, setup in ARMS.items())


def test_uncommitted_code_is_refused_before_the_key_is_read(repo, run, capsys) -> None:
    model = Model(says(), fails(400))
    assert run(model, *DRY) == 1
    path = only_run(repo)
    (repo / "new.py").write_text("x = 1")
    for options in (DRY, (*DRY, "--resume", path.name)):
        capsys.readouterr()
        assert run(always(), *options) == 1
        assert "commit first" in capsys.readouterr().err
        assert KEY_VARIABLE in os.environ
    assert only_run(repo) == path and len(model.requests) == 2


def test_a_missing_key_leaves_nothing(repo, capsys, monkeypatch) -> None:
    monkeypatch.delenv(KEY_VARIABLE, raising=False)
    assert main(["run", *DRY], repo) == 1
    assert KEY_VARIABLE in capsys.readouterr().err
    assert not (repo / RUNS).exists()


def test_a_key_given_as_an_option_is_not_repeated(repo, capsys) -> None:
    with pytest.raises(SystemExit):
        main(["run", "--stage", "sk-ant-" + "api03-abcdefghij"], repo)
    assert "abcdefghij" not in capsys.readouterr().err


def test_a_development_run_has_every_entry_and_no_pilot(repo, run, capsys) -> None:
    """INC-0002 is recorded and has no entry here, as a pilot."""
    development = ("--stage", "development", *DRY[2:])
    question = "Why is patrol coverage old?"
    write_entry(repo, "INC-0001", 1, question=question)
    write_entry(repo, "INC-0003", 3)
    commit(repo)
    model = always()
    assert run(model, *development) == 1
    assert "no recording yet: INC-0003" in capsys.readouterr().err

    (repo / "evals/incidents/INC-0003.json").unlink()
    write_entry(repo, "INC-0001", 1, question="Another?")
    commit(repo)
    assert run(model, *development) == 1
    assert "INC-0001: the question or the origin is not the one of its entry" in (
        capsys.readouterr().err
    )
    assert nothing_happened(repo, model)

    write_entry(repo, "INC-0001", 1, question=question)
    commit(repo)
    assert run(model, *development, "--incident", "INC-0002") == 1
    assert run(model, *development) == 0
    assert list(load_run(only_run(repo)).incidents) == ["INC-0001"]


def build_half(repo: Path) -> None:
    """All 12 are recorded, and the origins are the ones of their entries."""
    build_repo(repo)
    for i in IDS:
        origin = "normal" if i in HEALTHY else "injected"
        about = repo / "evals/answers" / i / "about.json"
        change(about, lambda data, origin=origin: data.update(origin=origin))


@pytest.mark.parametrize("retired", sorted(RETIRED))
def test_a_development_run_does_not_need_the_retired_one(repo, run, capsys, retired) -> None:
    build_half(repo)
    write_entry(repo, IDS[0], retired)
    commit(repo)
    for i in IDS[:2]:
        shutil.rmtree(repo / "evals/answers" / i)
    commit(repo)
    model, options = always(), ("--stage", "development", *DRY[2:])
    assert run(model, *options) == 1
    assert capsys.readouterr().err.endswith(f"no recording yet: {IDS[1]}\n")
    assert nothing_happened(repo, model)

    git(repo, "checkout", "-q", "HEAD~1", "--", f"evals/answers/{IDS[1]}")
    commit(repo)
    assert run(model, *options) == 0
    path = only_run(repo)
    assert list(load_run(path).incidents) == IDS[1:] and len(model.requests) == 11
    assert main(["report", str(path)]) == 0


# --- Stops


def ctrl_c(_body) -> httpx2.Response:
    raise KeyboardInterrupt


def terminated(_body) -> httpx2.Response:
    os.kill(os.getpid(), signal.SIGTERM)
    return says()


def terminal_closed(_body) -> httpx2.Response:
    os.kill(os.getpid(), signal.SIGHUP)
    return says()


STOPS = {
    "by hand": (ctrl_c, "stopped by hand", 1),
    "terminated": (terminated, "stopped by hand", 1),
    "terminal closed": (terminal_closed, "stopped by hand", 1),
    "the API": (fails(400, "PAT-000123"), "API: BadRequestError 400 req_failed1", 0),
    "a bug": (says(), "KeyError at test_eval_runner.py:", 0),
}


@pytest.mark.parametrize("name", STOPS)
def test_a_stop_keeps_the_requests_and_the_cost(repo, run, arms, name, capsys) -> None:
    second, reason, unsettled = STOPS[name]

    def asks_twice(question, gate, draft) -> Ended:
        for _ in range(2):
            draft.ask([{"role": "user", "content": question}])
        raise KeyError("patrol PAT-000123")

    arms[Arm.AGENT] = ArmSetup(asks_twice, "Diagnose.")
    before = signal.getsignal(signal.SIGTERM)
    assert run(Model(says(), second), *DRY) == 1
    assert signal.getsignal(signal.SIGTERM) is before
    path = only_run(repo)
    found = load_run(path)
    [failed] = found.failed
    assert failed.name == "INC-0001.agent.1" and not found.transcripts
    assert failed.conversation.error.startswith(reason)
    assert len(failed.conversation.requests) == (2 if name == "a bug" else 1)
    assert found.spending.settled_usd == cost(found, found.failed)
    assert found.spending.unsettled_requests == unsettled
    assert (path / "scores.json").read_text() == sheet_text(found)
    printed = capsys.readouterr().err
    assert f"--resume {path.name}" in printed and reason in printed
    everything = "".join(f.read_text() for f in path.rglob("*.json"))
    assert "PAT-000123" not in printed + everything


def test_the_spending_limit_stops_the_run(repo, run) -> None:
    other = Spending("dry", "earlier")
    other.settle(other.reserve(Decimal("4.83"), SONNET), Decimal("4.83"))
    model = always()
    assert run(model, *DRY) == 1
    found = load_run(only_run(repo))
    [failed] = found.failed
    assert failed.conversation.error.startswith("spending limit: ")
    assert len(model.requests) == len(found.transcripts) == 1
    # Not the 4.83 of the other run.
    assert found.spending.settled_usd == Decimal("0.003")


def test_a_stop_just_after_the_answer_does_not_lose_it(repo, run, arms) -> None:
    def stopped_late(question, gate, draft) -> Ended:
        asks_once(question, gate, draft)
        raise KeyboardInterrupt

    arms[Arm.AGENT] = ArmSetup(stopped_late, "Diagnose.")
    model = always()
    assert run(model, *DRY) == 1
    path = only_run(repo)
    assert [t.name for t in load_run(path).transcripts] == ["INC-0001.agent.1"]
    assert not load_run(path).failed


def test_a_broken_spending_record_loses_no_conversation(repo, run, arms, record, capsys) -> None:
    """And once it is repaired, the complete run gets its total."""

    def breaks(question, gate, draft) -> Ended:
        draft.ask([])
        with record.open("a") as file:
            file.write("half a li")
        if "patrol" not in question:
            draft.ask([])
        return submit(draft)

    arms[Arm.AGENT] = ArmSetup(breaks, "Diagnose.")
    assert run(always(), *DRY, "--incident", "INC-0002") == 1
    [failed] = (only_run(repo) / "failed").iterdir()
    assert "the spending record cannot be read" in failed.read_text()
    assert str(record.parent) not in failed.read_text()
    shutil.rmtree(repo / RUNS)
    record.unlink()

    options = (*DRY, "--incident", "INC-0001")
    assert run(always(), *options) == 1
    path = only_run(repo)
    assert load_run(path).missing == [] and load_run(path).spending.settled_usd == 0
    record.write_text(record.read_text().removesuffix("half a li"))
    assert run(model := always(), *options, "--resume", path.name) == 0
    assert load_run(path).spending.settled_usd == Decimal("0.003") and not model.requests


def test_an_arm_that_never_asked_its_model_has_no_transcript(repo, run, arms) -> None:
    """The run could not be loaded with one, and so not go on."""
    arms[Arm.AGENT] = ArmSetup(rules, "Diagnose.")
    assert run(always(), *DRY) == 1
    found = load_run(only_run(repo))
    assert found.failed[0].conversation.error.startswith("ValueError at conversation.py:")
    assert not found.transcripts


def test_a_key_in_an_answer_is_taken_out_and_the_answer_kept(repo, run, arms) -> None:
    def quotes(question, gate, draft) -> Ended:
        draft.steps.append(Remark(kind="text", text="It says sk-ant-" + "api03-abcdefghij."))
        return asks_once(question, gate, draft)

    arms[Arm.AGENT] = ArmSetup(quotes, "Diagnose.")
    assert run(always(), *DRY) == 0
    [first, _] = load_run(only_run(repo)).transcripts
    assert first.conversation.steps[0].text == "It says [removed]."


# --- Resume


def test_a_run_goes_on_where_it_stopped(repo, run, capsys) -> None:
    model = Model(says(), fails(400), says(), says())
    options = (*DRY, "--arm", "agent=2")
    assert run(model, *options) == 1
    path = only_run(repo)
    before = {f: f.read_bytes() for f in [*path.glob("*/*"), path / "run.json"]}
    assert len(before) == 3
    # Committing the stopped run is not a change of code.
    commit(repo)
    again = always()
    assert run(again, *options, "--resume", path.name) == 0
    found = load_run(path)
    assert found.missing == [] and len(again.requests) == 3
    assert all(file.read_bytes() == content for file, content in before.items())
    assert (len(found.transcripts), len(found.failed)) == (4, 1)
    assert found.spending.settled_usd == Decimal("0.012")
    assert found.info.id == path.name == only_run(repo).name

    capsys.readouterr()
    assert run(again, *options, "--resume", path.name) == 1
    assert "is complete" in capsys.readouterr().err and len(again.requests) == 3


@pytest.mark.parametrize("answers", [(says(), fails(400)), (ctrl_c,)], ids=["paid", "unsettled"])
def test_a_run_does_not_go_on_where_its_costs_are_not_known(
    repo, run, record, capsys, answers
) -> None:
    """On another PC, or after the spending record was lost."""
    assert run(Model(*answers), *DRY) == 1
    path = only_run(repo)
    before = load_run(path).spending
    record.unlink()
    assert run(model := always(), *DRY, "--resume", path.name) == 1
    assert "does not have all that" in capsys.readouterr().err
    assert not model.requests and load_run(path).spending == before


def test_a_report_of_one_run_does_not_stop_another(repo, run) -> None:
    """The reports are of runs that the runner made, not of files built by a test."""
    build_half(repo)
    commit(repo)
    options = ("--stage", "development", *DRY[2:])
    assert run(Model(says(), fails(400)), *options) == 1
    stopped = only_run(repo)
    assert run(always(), *options) == 0
    [other] = set((repo / RUNS).iterdir()) - {stopped}

    assert main(["report", str(other)]) == 0
    report = repo / "evals/reports" / f"{other.name}.md"
    assert "| Total | 12 | 12,000 | 1,200 | 0 | 0 | 0.0360 |" in report.read_text()
    # Not committed yet: it goes on, and stops at the next failure. Then committed.
    assert run(Model(says(), fails(400)), *options, "--resume", stopped.name) == 1
    assert len(load_run(stopped).transcripts) == 2
    commit(repo)
    assert run(always(), *options, "--resume", stopped.name) == 0
    assert main(["report", str(stopped)]) == 0
    assert "| Failed attempts | 2 |" in report.with_stem(stopped.name).read_text()


def test_a_kept_aside_incident_is_never_asked(repo, run, capsys) -> None:
    aside = min(json.loads((repo / "evals/kept_aside.json").read_text())["hashes"])
    (repo / "evals/answers" / aside).mkdir()
    model = always()
    assert run(model, *DRY) == 1
    assert f"{aside} is kept aside" in capsys.readouterr().err
    assert nothing_happened(repo, model)


def test_failed_attempts_are_never_written_over(repo, run) -> None:
    assert run(Model(fails(400)), *DRY) == 1
    path = only_run(repo)
    for _ in range(2):
        assert run(Model(fails(400)), *DRY, "--resume", path.name) == 1
    (path / "failed/INC-0001.agent.1.1.json").unlink()
    assert run(Model(fails(400)), *DRY, "--resume", path.name) == 1
    assert sorted(f.name for f in (path / "failed").iterdir()) == [
        f"INC-0001.agent.1.{n}.json" for n in (2, 3, 4)
    ]


def other_setup(**changed):
    def edit(repo, arms) -> None:
        now = {"ask": asks_once, "system": "Diagnose.", "limits": {"max_requests": 20}}
        arms[Arm.AGENT] = ArmSetup(**now | changed)

    return edit


def other_code(repo, arms) -> None:
    (repo / "agent.py").write_text("x = 1")
    commit(repo)


def other_answer(repo, arms) -> None:
    file = repo / "evals/answers/INC-0001/supporting.json"
    file.write_text(file.read_text().replace("Trino", "Spark"))
    commit(repo)


def second_arm(repo, arms) -> None:
    arms[Arm.MODEL_BASELINE] = ArmSetup(asks_once, "Read the log.")


TOOL = {"name": "x", "description": "x", "input_schema": {"type": "object"}}


@pytest.mark.parametrize(
    ("edit", "options", "changed"),
    [
        (other_code, DRY, "code"),
        (other_answer, DRY, "incident_set_sha256, code"),
        (None, (*DRY[:2], "--model", "claude-opus-5-6", *DRY[4:]), "model"),
        (None, (*DRY[:4], "--effort", "high"), "model"),
        (None, (*DRY, "--incident", "INC-0001"), "incidents"),
        (None, (*DRY, "--arm", "agent=2"), "repetitions"),
        (second_arm, DRY, "repetitions, prompt_sha256, tools_sha256"),
        (other_setup(system="Guess."), DRY, "prompt_sha256"),
        (other_setup(tools=(TOOL,)), DRY, "tools_sha256"),
        (other_setup(limits={"max_requests": 21}), DRY, "limits"),
    ],
)
def test_a_changed_run_does_not_go_on(repo, run, arms, capsys, edit, options, changed) -> None:
    assert run(Model(says(), fails(400)), *DRY) == 1
    path = only_run(repo)
    if edit:
        edit(repo, arms)
    before = {f: f.read_bytes() for f in path.rglob("*.json")}
    capsys.readouterr()
    model = always()
    assert run(model, *options, "--resume", path.name) == 1
    assert f"because this changed: {changed}\n" in capsys.readouterr().err
    assert not model.requests
    assert {f: f.read_bytes() for f in path.rglob("*.json")} == before


def test_two_commands_cannot_go_on_with_one_run_together(repo, run, arms, capsys) -> None:
    assert run(Model(fails(400)), *DRY) == 1
    path = only_run(repo)
    inner = always()

    def starts_another(question, gate, draft) -> Ended:
        arms[Arm.AGENT] = ArmSetup(asks_once, "Diagnose.", (), {"max_requests": 20})
        assert run(inner, *DRY, "--resume", path.name) == 1
        return asks_once(question, gate, draft)

    arms[Arm.AGENT] = ArmSetup(starts_another, "Diagnose.", (), {"max_requests": 20})
    capsys.readouterr()
    assert run(always(), *DRY, "--resume", path.name) == 0
    assert "another command is making this run" in capsys.readouterr().err
    assert not inner.requests


def test_the_id_of_a_deleted_run_does_not_come_back(repo, run, monkeypatch) -> None:
    drawn = iter(["0" * 8, "0" * 8, "1" * 8, "1" * 8, "2" * 8])
    monkeypatch.setattr(runner.secrets, "token_hex", lambda _: next(drawn))
    names = []
    for _ in range(2):
        assert run(always(), *DRY) == 0
        names.append(only_run(repo).name)
        # The first one is known from the spending record alone.
        shutil.rmtree(repo / RUNS)
    assert [name[-8:] for name in names] == ["0" * 8, "1" * 8]
    (repo / RUNS / names[1].replace("1" * 8, "2" * 8)).mkdir(parents=True)
    with pytest.raises(StopIteration):
        runner._new_id(repo / RUNS, "dry")
