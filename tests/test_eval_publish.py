"""Which runs may have a report, and which changed answers stop one."""

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from evals.catalogue import RETIRED
from evals.incident_set import set_hash
from evals.run import main
from tests.eval_repo import (
    FINDINGS,
    IDS,
    MART,
    ON_A_FAILURE,
    add_run,
    build_repo,
    change,
    conversation,
    give_reason,
    put,
    spent,
    write,
    write_entry,
)

OLD_REPORT = "an older report"
RETIRED_TEXT = (
    "\n\nTwo of the first 24 scenarios, a process out of memory and a full disk, were retired"
    " before anything was recorded: we could not make the memory failure happen reliably, and the"
    " disk failure was its pair in the other half. No incident tests `resource_exhausted`, so this"
    " result says nothing about how well the agent finds it.\n\n"
)
FIRST = IDS[0]


@pytest.fixture
def repo(tmp_path) -> Path:
    return build_repo(tmp_path / "repo")


def report(run: Path) -> str:
    assert main(["report", str(run)]) == 0
    return (run.parents[1] / "reports" / f"{run.name}.md").read_text()


def refused(run: Path, capsys) -> str:
    """The message, once it is sure that nothing was written over the older report."""
    reports = run.parents[1] / "reports"
    reports.mkdir(exist_ok=True)
    old = reports / f"{run.name}.md"
    old.write_text(OLD_REPORT)
    assert main(["report", str(run)]) == 1
    assert (old.read_text(), len(list(reports.iterdir()))) == (OLD_REPORT, 1)
    old.unlink()
    assert main(["report", str(run)]) == 1
    assert not list(reports.iterdir())
    return capsys.readouterr().err


# --- What a run has to be


def _missing(run: Path) -> None:
    (run / f"transcripts/{FIRST}.agent.2.json").unlink()


def _part_of_its_set(run: Path) -> None:
    change(run / "run.json", lambda info: info["incidents"].remove(FIRST))
    for file in (run / "transcripts").glob(f"{FIRST}.*"):
        file.unlink()
    spent(run, "0.165")


@pytest.mark.parametrize(
    ("edit", "problem"),
    [
        (lambda run: change(run / "run.json", lambda i: i.update(stage="dry")), "is a dry run"),
        (_missing, f"is not complete: {FIRST}.agent.2"),
        (
            lambda run: change(run / "run.json", lambda i: i.update(uncommitted_changes=True)),
            "uncommitted code",
        ),
        (_part_of_its_set, "did not ask every incident of its set"),
        (
            lambda run: change(run / "run.json", lambda i: i.update(stage="final")),
            "not 11 of the 12 kept-aside incidents",
        ),
        (lambda run: spent(run, "0.18000001"), "0.18000000 USD and the spending record 0.18000001"),
        (lambda run: spent(run, "0.17999999"), "0.18000000 USD and the spending record 0.17999999"),
        (lambda run: (run / "spending.json").unlink(), "spending.json: is missing"),
    ],
    ids=["dry", "incomplete", "uncommitted", "part", "stage", "spent more", "spent less", "no sum"],
)
def test_a_run_that_may_not_be_published_gets_no_report(repo, capsys, edit, problem) -> None:
    run = add_run(repo, "one")
    edit(run)
    assert problem in refused(run, capsys)


def test_a_set_that_is_a_part_of_the_half_gets_no_report(repo, capsys) -> None:
    words = {"agent": ["R" * 11]}
    run = add_run(repo, "one", words, IDS[1:])
    assert "not the 12 incidents of the development stage" in refused(run, capsys)


def test_a_half_that_lacks_an_incident_gets_no_report(repo, capsys) -> None:
    (repo / f"evals/incidents/{FIRST}.json").unlink()
    run = add_run(repo, "one", {"agent": ["R" * 11]}, IDS[1:])
    assert "not the 12 incidents of the development stage" in refused(run, capsys)


@pytest.mark.parametrize("retired", sorted(RETIRED))
def test_a_development_run_has_all_but_the_retired_incident(repo, capsys, retired) -> None:
    write_entry(repo, FIRST, retired)
    run = add_run(repo, "one", {"agent": ["R" * 11]}, IDS[1:])
    assert RETIRED_TEXT in report(run)
    shutil.rmtree(repo / "evals/reports")
    problem = "not the 11 incidents of the development stage"
    for ids in (IDS, IDS[2:]):
        other = add_run(repo, f"of-{len(ids)}", {"agent": ["R" * len(ids)]}, ids)
        assert problem in refused(other, capsys)
    (repo / f"evals/incidents/{IDS[1]}.json").unlink()  # Now the 10 are all that is there.
    assert problem in refused(other, capsys)


def test_all_problems_are_named_at_once(repo, capsys) -> None:
    run = add_run(repo, "one", stage="dry", uncommitted_changes=True)
    spent(run, "1")
    message = refused(run, capsys)
    assert all(p in message for p in ("dry run", "uncommitted code", "spending record 1.0000"))


def test_a_folder_outside_the_runs_gets_no_report(repo, tmp_path, capsys) -> None:
    run = shutil.copytree(add_run(repo, "one"), tmp_path / "elsewhere/one")
    assert main(["report", str(run)]) == 1
    assert "is not in evals/runs/" in capsys.readouterr().err


def test_a_failed_attempt_is_part_of_the_cost(repo, capsys) -> None:
    run = add_run(repo, "one")
    failed = conversation(ON_A_FAILURE["R"], ended="error")
    put(run, FIRST, "agent", 1, failed, "failed", ".1")
    assert "0.18300000 USD and the spending record 0.18000000" in refused(run, capsys)
    spent(run, "0.183")
    assert "| Failed attempts | 1 |" in report(run)


def test_a_request_with_no_known_cost_is_listed_and_does_not_stop_the_report(repo, capsys) -> None:
    run = add_run(repo, "one")
    assert "no known cost" not in report(run)
    spent(run, "0.18", "0.2914", 1)
    assert "1 request with no known cost, at most 0.2914 USD" in report(run)
    shutil.rmtree(repo / "evals/reports")
    spent(run, "0.17", "0.2914", 1)
    assert "the spending record 0.17000000" in refused(run, capsys)


# --- Changed answers

ANSWER, FACTS, ABOUT = "expected.json", "supporting.json", "about.json"
FACT = {"fact": "The build failed", "evidence_ids": ["step_runs:3"]}
OTHER_TASK = {"kind": "task", "name": "transform_lakehouse.silver"}
CHANGES = {
    "cause": (ANSWER, "cause", "invalid_records"),
    "object": (ANSWER, "object", OTHER_TASK),
    "affected_tables": (ANSWER, "affected_tables", [MART]),
    "facts": (FACTS, "facts", [FACT]),
    "question": (ABOUT, "question", "Why is it late?"),
    "origin": (ABOUT, "origin", "injected"),
    "difficulty": (ABOUT, "difficulty", "indirect"),
}


def edit_answer(repo: Path, field: str, value=None) -> dict:
    """Changes the first incident in the repo. Gives what was there before."""
    file, name, new = CHANGES[field]
    path = repo / "evals/answers" / FIRST / file
    before = {field: json.loads(path.read_text())[name]}
    if field == "cause":  # Its object has to be a table.
        table = {"kind": "table", "name": MART}
        before["object"] = json.loads(path.read_text())["object"]
        change(path, lambda data: data.update(object=table))
    change(path, lambda data: data.update({name: value or new}))
    return before


@pytest.mark.parametrize("field", CHANGES)
@pytest.mark.parametrize("seen_by", ["a dry run", "a stopped run", "this run"])
def test_a_changed_answer_needs_a_reason(repo, capsys, field, seen_by) -> None:
    earlier = {"started_at": "2026-12-26T12:00:00Z"}
    if seen_by == "a dry run":
        add_run(repo, "old", {"agent": ["RR"]}, IDS[:2], stage="dry", **earlier)
    elif seen_by == "a stopped run":
        shutil.rmtree(add_run(repo, "old", {"agent": ["R" * 12]}, **earlier) / "transcripts")
    else:
        add_run(repo, "old")
    before = edit_answer(repo, field)
    run = repo / "evals/runs/old" if seen_by == "this run" else add_run(repo, "new")
    message = refused(run, capsys)
    assert f"{FIRST}: {', '.join(before)}: changed since run old, and changes.json" in message
    give_reason(repo, FIRST, before, "The recording shows more")
    text = report(run)
    rows = [line for line in text.splitlines() if "The recording shows more" in line]
    assert len(rows) == len(before)
    assert all(row.endswith("| old |") for row in rows)
    assert ("This run was scored with an older answer" in text) == (seen_by == "this run")


def test_a_reason_for_another_change_is_not_enough(repo, capsys) -> None:
    run = add_run(repo, "one")
    edit_answer(repo, "affected_tables")
    give_reason(repo, FIRST, {"affected_tables": [FINDINGS]})
    assert f"{FIRST}: affected_tables: changed since run one" in refused(run, capsys)
    give_reason(repo, FIRST, {"question": "What else?"})
    assert f"{FIRST}: affected_tables, question: changed since" in refused(run, capsys)


def test_an_answer_that_changed_and_came_back_is_listed(repo) -> None:
    first = add_run(repo, "first", started_at="2026-12-25T12:00:00Z")
    give_reason(repo, FIRST, edit_answer(repo, "question"), "Too vague")
    add_run(repo, "second", started_at="2026-12-26T12:00:00Z")
    give_reason(repo, FIRST, edit_answer(repo, "question", f"What happened in {FIRST}?"), "Back")
    text = report(add_run(repo, "third"))
    rows = [line for line in text.splitlines() if "| question |" in line]
    assert [row.rsplit("|", 2)[1].strip() for row in rows] == ["first", "first, second"]
    assert all("What happened in" in row and "Why is it late?" in row for row in rows)
    assert "second" not in report(first).split("## Changed answers")[1].split("## ")[0]


def test_the_reason_for_going_back_does_not_cover_a_later_change(repo, capsys) -> None:
    """A, B, A again, and then C without a reason: the first and the third run both had A."""
    first = f"What happened in {FIRST}?"
    add_run(repo, "a", started_at="2026-12-24T12:00:00Z")
    give_reason(repo, FIRST, edit_answer(repo, "question", "B?"), "To B")
    add_run(repo, "b", started_at="2026-12-25T12:00:00Z")
    give_reason(repo, FIRST, edit_answer(repo, "question", first), "Back to A")
    third = add_run(repo, "a-again", started_at="2026-12-26T12:00:00Z")
    report(third)
    shutil.rmtree(repo / "evals/reports")
    before = edit_answer(repo, "question", "C?")
    missing = f"{FIRST}: question: changed since run a-again"
    assert missing in refused(third, capsys)
    new = add_run(repo, "c")
    assert missing in refused(new, capsys)
    give_reason(repo, FIRST, before, "To C")
    rows = [line for line in report(new).splitlines() if "| question |" in line]
    seen = [row.rsplit("|", 2)[1].strip() for row in rows]
    assert seen == ["a", "a, b", "a, b, a-again"]


def test_the_order_of_a_list_is_no_change(repo) -> None:
    run = add_run(repo, "one")
    answers = repo / "evals/answers" / FIRST
    change(answers / ANSWER, lambda d: d["affected_tables"].reverse())
    change(answers / FACTS, lambda d: (d["facts"].reverse(), d["facts"][1]["evidence_ids"].sort()))
    assert "None of the answers of these incidents ever changed." in report(run)


def test_a_reason_that_a_run_had_cannot_go_away(repo, capsys) -> None:
    give_reason(repo, FIRST, {"question": "Why?"}, "Too vague")
    run = add_run(repo, "one")
    assert "| Too vague |" in report(run)
    shutil.rmtree(repo / "evals/reports")
    (repo / "evals/answers" / FIRST / "changes.json").unlink()
    assert f"{FIRST}: a change that run one lists is gone from changes.json" in refused(run, capsys)


def test_another_recording_of_an_incident_is_listed(repo) -> None:
    run = add_run(repo, "one")
    assert "another recording" not in report(run)
    text = (run / "incidents.json").read_text().replace('"step_runs": 3', '"step_runs": 999', 1)
    (run / "incidents.json").write_text(text)
    change(run / "run.json", lambda info: info.update(incident_set_sha256=set_hash(text)))
    assert f"another recording of {FIRST}" in report(run)
    log = repo / "incidents" / FIRST / "evidence/logs/dbt_build-1.log"
    log.write_text(log.read_text().replace("\n", " \n", 1))
    assert f"Run one used another recording of {FIRST} than the one in the repo." in report(run)


# --- The other runs and the kept-aside half


def test_every_other_run_that_shares_an_incident_is_listed(repo) -> None:
    old = add_run(repo, "old", {"agent": ["RR"]}, IDS[:2], stage="dry")
    (old / f"transcripts/{FIRST}.agent.1.json").unlink()
    add_run(repo, "later", started_at="2026-12-28T12:00:00Z", uncommitted_changes=True)
    pilot = add_run(repo, "pilot", {"agent": ["R"]}, IDS[:1], stage="dry")
    for name in ("incidents.json", "run.json", f"transcripts/{FIRST}.agent.1.json"):
        (pilot / name).write_text((pilot / name).read_text().replace(FIRST, "INC-9999"))
    (pilot / f"transcripts/{FIRST}.agent.1.json").rename(
        pilot / "transcripts/INC-9999.agent.1.json"
    )
    text = (pilot / "incidents.json").read_text()
    change(pilot / "run.json", lambda info: info.update(incident_set_sha256=set_hash(text)))
    rows = report(add_run(repo, "one")).split("## Other runs")[1]
    assert "It sees only the runs that are in `evals/runs/`" in rows
    model = "claude-sonnet-5-6, medium effort"
    assert f"| old | dry | 2026-12-27 | {model} | 2 | stopped, 1 of 2 answers missing |" in rows
    assert f"| later | development | 2026-12-28 | {model} | 12 | uncommitted code |" in rows
    assert "pilot" not in rows and "| one |" not in rows


def test_a_run_that_cannot_be_read_stops_the_report(repo, capsys) -> None:
    run = add_run(repo, "one")
    (repo / "evals/runs/broken").mkdir()
    assert "broken/run.json: is missing" in refused(run, capsys)


def test_a_final_run_has_11_of_the_12_kept_aside_incidents(repo, capsys) -> None:
    correction = {"date": "2026-12-26", "reason": "A wrong search"}
    hashes = {i: "0" * 64 for i in IDS}
    corrections = [correction | {"hashes_before": hashes}]
    development = add_run(repo, "development")
    assert "A wrong search" not in report(development)
    write(repo / "evals/kept_aside.json", {"hashes": hashes, "corrections": corrections})
    final = add_run(repo, "final", {"agent": ["R" * 11]}, IDS[1:], stage="final")
    text = report(final)
    assert "| 2026-12-26 | A wrong search |" in text
    assert "tuned on these incidents" not in text
    assert RETIRED_TEXT in text
    shutil.rmtree(repo / "evals/reports")
    assert "not the 12 incidents of the development stage" in refused(development, capsys)

    problem = "not 11 of the 12 kept-aside incidents"
    for ids in (IDS, IDS[2:]):
        run = add_run(repo, f"of-{len(ids)}", {"agent": ["R" * len(ids)]}, ids, stage="final")
        assert problem in refused(run, capsys)
    hashes["INC-2000"] = hashes.pop(IDS[1])  # One of the 11 is not kept aside.
    write(repo / "evals/kept_aside.json", {"hashes": hashes, "corrections": []})
    assert problem in refused(final, capsys)


def test_the_report_reads_nothing_outside_the_repo(repo, tmp_path) -> None:
    """With a private folder in a made-up home. The hook sees each file that Python opens."""
    run, home = add_run(repo, "one"), tmp_path / "home"
    write(home / ".local/share/pipeline-oncall-agent/heldout/secret.json", {})
    watch = (
        "import sys; seen = []\n"
        "from evals.run import main\n"
        "sys.addaudithook(lambda e, a: seen.append(str(a[0])) if e in ('open', 'os.listdir',"
        " 'os.scandir') else None)\n"
        "assert main(['report', sys.argv[1]]) == 0\n"
        "print(*seen, sep='\\n')"
    )
    root = Path(__file__).parents[1]
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-c", watch, str(run)],
        env={"HOME": str(home), "PYTHONPATH": str(root)},
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
    )
    data = [line for line in done.stdout.splitlines() if line.endswith((".json", ".jsonl", ".log"))]
    assert len(data) > 100
    assert all(Path(line).is_relative_to(repo) for line in data)
    assert "heldout" not in done.stdout
