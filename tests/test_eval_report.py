"""The report of the made-up run of tests/eval_repo.py. Its numbers were worked out by hand from the
12-letter words there, before the report existed."""

import re
from pathlib import Path

import pytest

from evals.record import load_run
from evals.results import scores
from evals.run import main
from tests.eval_repo import (
    BUILD,
    FINDINGS,
    HEALTHY,
    IDS,
    MART,
    SILVER,
    WORDS,
    add_run,
    build_repo,
    conversation,
    form,
    put,
)


def report(run: Path) -> str:
    assert main(["report", str(run)]) == 0
    return (run.parents[1] / "reports" / f"{run.name}.md").read_text()


@pytest.fixture(scope="module")
def run(tmp_path_factory) -> Path:
    return add_run(build_repo(tmp_path_factory.mktemp("repo")), "one")


@pytest.fixture(scope="module")
def text(run) -> str:
    return report(run)


def section(text: str, title: str) -> str:
    found = re.search(rf"^## {re.escape(title)}\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    assert found, title
    return found[1]


def rows(text: str, *start: str) -> list[list[str]]:
    """The cells after `start` of each table row that begins with it."""
    cells = [
        [cell.strip() for cell in line.strip("|").split(" | ")]
        for line in text.splitlines()
        if line.startswith("|")
    ]
    return [row[len(start) :] for row in cells if row[: len(start)] == list(start)]


def test_it_opens_with_what_limits_the_numbers(text) -> None:
    title, _, first, *_ = text.splitlines()
    assert title == "# Evaluation run one"
    assert first == "**The agent was tuned on these incidents.**"
    head = text.split("## Right answers")[0]
    for said in (
        "chosen, not drawn at random",
        "the same person and the same kind of coding agent that built the benchmark",
        "Repetitions are not more evidence",
        "Several evidence ids may prove one fact, which gives more generous numbers",
        "claude-sonnet-5-6, medium effort",
        "2026-12-27",
        "12 incidents, sha256 ",
    ):
        assert said in head


def test_right_answers_and_the_cause_alone_with_its_points(text) -> None:
    found = section(text, "Right answers")
    assert rows(found, "Agent") == [
        ["Repetition 1", "9 of 12 (43% to 95%)", "1 of 12 (0% to 38%)", "9.5"],
        ["Repetition 2", "10 of 12 (52% to 98%)", "0 of 12 (0% to 26%)", "10"],
        ["Repetition 3", "8 of 12 (35% to 90%)", "2 of 12 (2% to 48%)", "9"],
        ["Mean", "9.0 of 12", "1.0 of 12", "9.5"],
        ["Worst", "8 of 12 (35% to 90%)", "-", "9"],
    ]
    assert rows(found, "Model baseline")[-2:] == [
        ["Mean", "4.0 of 12", "3.0 of 12", "5.5"],
        ["Worst", "4 of 12 (10% to 65%)", "-", "5.5"],
    ]
    # One repetition has no mean and no worst.
    assert rows(found, "Rules baseline") == [
        ["Repetition 1", "1 of 12 (0% to 38%)", "3 of 12 (5% to 57%)", "2.5"]
    ]


@pytest.mark.parametrize(
    ("group", "right", "mean", "worst"),
    [
        ("Direct failures (6)", ["6 of 6", "6 of 6", "6 of 6"], "6.0 of 6", "6 of 6"),
        ("Indirect failures (4)", ["1 of 4", "2 of 4", "0 of 4"], "1.0 of 4", "0 of 4"),
        ("Planted failures (5)", ["4 of 5", "4 of 5", "4 of 5"], "4.0 of 5", "4 of 5"),
        ("Injected failures (4)", ["3 of 4", "4 of 4", "2 of 4"], "3.0 of 4", "2 of 4"),
        ("Real failures (1)", ["0 of 1", "0 of 1", "0 of 1"], "0.0 of 1", "0 of 1"),
        ("Healthy runs (2)", ["2 of 2", "2 of 2", "2 of 2"], "2.0 of 2", "2 of 2"),
    ],
)
def test_each_kind_of_incident_apart(text, group, right, mean, worst) -> None:
    [cells] = rows(section(text, "Right answers by kind of incident"), group, "Agent")
    assert [cell.partition(" (")[0] for cell in cells] == [*right, mean, worst]


def test_the_cause_alone_by_kind_and_a_kind_that_is_not_there(text, tmp_path) -> None:
    alone = section(text, "Cause alone by kind of incident")
    [cells] = rows(alone, "Injected failures (4)", "Agent")
    assert [cell.partition(" (")[0] for cell in cells] == ["1 of 4", "0 of 4", "2 of 4", "1.0 of 4"]
    # Fewer repetitions than another arm.
    [cells] = rows(alone, "Injected failures (4)", "Rules baseline")
    assert cells == ["0 of 4 (0% to 60%)", "-", "-", "-"]
    assert "None in this set" not in text
    repo = build_repo(tmp_path)
    about = repo / f"evals/answers/{IDS[9]}/about.json"
    about.write_text(about.read_text().replace("real", "planted"))
    assert "None in this set: real failures." in report(add_run(repo, "no-real"))


def test_what_went_wrong(text) -> None:
    found = section(text, "What went wrong")
    assert rows(found, "Agent") == [
        [
            "Repetition 1",
            "1 of 12 (0% to 38%)",
            "0 of 12 (0% to 26%)",
            "1 of 12 (0% to 38%)",
            "1 of 12 (0% to 38%)",
            "0 of 2 (0% to 84%)",
        ],
        [
            "Repetition 2",
            "1 of 12 (0% to 38%)",
            "1 of 12 (0% to 38%)",
            "0 of 12 (0% to 26%)",
            "0 of 12 (0% to 26%)",
            "0 of 2 (0% to 84%)",
        ],
        [
            "Repetition 3",
            "1 of 12 (0% to 38%)",
            "0 of 12 (0% to 26%)",
            "1 of 12 (0% to 38%)",
            "2 of 12 (2% to 48%)",
            "0 of 2 (0% to 84%)",
        ],
        ["Mean", "1.0 of 12", "0.3 of 12", "0.7 of 12", "1.0 of 12", "0.0 of 2"],
        [
            "Worst",
            "1 of 12 (0% to 38%)",
            "-",
            "1 of 12 (0% to 38%)",
            "2 of 12 (2% to 48%)",
            "0 of 2 (0% to 84%)",
        ],
    ]
    # It calls one of the two healthy runs a failure, with high confidence.
    first = rows(found, "Model baseline", "Repetition 1")[0]
    assert (first[3], first[4]) == ("4 of 12 (10% to 65%)", "1 of 2 (1% to 99%)")


def test_evidence_and_the_two_overlaps(text) -> None:
    """The first incident expects a Silver table that no answer names. The tenth one expects no
    Gold table, so it is in the first mean and not in the second."""
    found = section(text, "Evidence and affected tables")
    header = next(line for line in found.splitlines() if line.startswith("| Arm"))
    assert "Tables, all layers (10 incidents)" in header and "Gold tables (9 incidents)" in header
    assert rows(found, "Agent") == [
        ["Repetition 1", "11 of 22 (50%)", "11 of 12 (92%)", "72%", "83%", "1", "0"],
        ["Repetition 2", "10 of 22 (45%)", "10 of 11 (91%)", "77%", "89%", "0", "0"],
        ["Repetition 3", "12 of 22 (55%)", "12 of 13 (92%)", "67%", "78%", "1", "0"],
        ["Mean", "50%", "92%", "72%", "83%", "0.7", "0.0"],
        ["Worst", "10 of 22 (45%)", "10 of 11 (91%)", "67%", "78%", "1", "0"],
    ]


def test_a_repetition_that_cites_nothing_leaves_no_mean_precision(tmp_path) -> None:
    run = add_run(build_repo(tmp_path), "one", {"agent": ["R" * 12, "U" * 12]})
    found = rows(section(report(run), "Evidence and affected tables"), "Agent")
    assert [row[2] for row in found] == ["12 of 12 (100%)", "0 of 0", "-", "-"]
    assert [row[1] for row in found] == ["12 of 22 (55%)", "0 of 22 (0%)", "27%", "0 of 22 (0%)"]


def test_two_arms_differ_only_when_the_sign_test_says_so(text) -> None:
    found = section(text, "Do the arms differ?")
    assert rows(found, "Agent", "Model baseline") == [
        ["6", "0", "6", "0.031", "They differ: Agent is better"]
    ]
    assert rows(found, "Agent", "Rules baseline") == [
        ["9", "0", "3", "0.004", "They differ: Agent is better"]
    ]
    assert rows(found, "Model baseline", "Rules baseline") == [
        ["3", "0", "9", "0.250", "The difference can be chance"]
    ]
    assert "3 pairs were compared" in found


def test_each_incident_with_its_cost_and_time(text) -> None:
    found = section(text, "Each incident")
    assert rows(found, IDS[7]) == [
        ["injected, indirect", "Agent", "cause alone, right, cause alone", "0.0030", "20.0"],
        ["injected, indirect", "Model baseline", "wrong, wrong", "0.0030", "5.0"],
        ["injected, indirect", "Rules baseline", "no valid answer", "0.0000", "0.5"],
    ]
    assert len(rows(found, IDS[11], "normal")) == 3


def test_tokens_cost_and_time(text) -> None:
    found = section(text, "Tokens, cost and time")
    assert rows(found, "Agent") == [["36", "36,000", "3,600", "0", "0", "0.1080", "0.0030", "20.0"]]
    assert rows(found, "Rules baseline") == [["12", "0", "0", "0", "0", "0.0000", "0.0000", "0.5"]]
    assert rows(found, "Total") == [["72", "60,000", "6,000", "0", "0", "0.1800", "-", "-"]]


# --- Expected and given

TITLES = {
    "wrong": "Every wrong diagnosis",
    "cause alone": "Every right cause without the right object",
    "no valid answer": "Every conversation without a valid answer",
}


def test_every_miss_is_printed(run, text) -> None:
    """Against the scorer, and against the letters: the agent has 3 W, 3 A and 2 N."""
    printed = {
        outcome: set(re.findall(r"\(\.\./runs/one/transcripts/(\S+)\.json\)", section(text, title)))
        for outcome, title in TITLES.items()
    }
    found = scores(load_run(run))
    assert printed == {o: {t.name for t, s in found if s.outcome == o} for o in TITLES}
    letters = {"wrong": "W", "cause alone": "A", "no valid answer": "N"}
    words = "".join(word for repetitions in WORDS.values() for word in repetitions)
    assert {o: len(names) for o, names in printed.items()} == {
        o: words.count(letter) for o, letter in letters.items()
    }


def case(text: str, title: str, name: str) -> str:
    [found] = [p for p in section(text, title).split("### ") if f"transcripts/{name}.json" in p]
    return found


def test_expected_and_given_are_side_by_side(text) -> None:
    found = case(text, TITLES["cause alone"], f"{IDS[7]}.agent.1")
    assert f"{IDS[7]}, Agent, repetition 1: another task" in found
    assert f"What happened in {IDS[7]}?" in found
    assert rows(found, "Cause") == [["resource_exhausted", "resource_exhausted"]]
    assert rows(found, "Object") == [[BUILD, "task transform_lakehouse.silver"]]
    assert rows(found, "Affected tables") == [["2", "1, of them 1 right"]]
    assert rows(found, "Tables only here") == [[FINDINGS, "none"]]
    assert rows(found, "Confidence") == [["-", "high"]]
    fact = "Trino stopped the query of the Gold build at its memory limit"
    ids = "logs/dbt_build-1:4, step_runs:3, lineage:1"
    assert rows(found, "Evidence") == [
        [f"{fact} ({ids})", "step_runs:3"],
        ["The findings table was skipped after it (logs/dbt_build-1:3)", "logs/dbt_build-1:3"],
    ]
    wrong = case(text, TITLES["wrong"], f"{IDS[8]}.agent.1")
    assert rows(wrong, "Cause") == [["resource_exhausted", "service_unavailable"]]
    assert rows(wrong, "Object") == [[BUILD, "service trino"]]
    assert rows(wrong, "Other evidence") == [["-", "airflow_runs:1"]]
    alarm = case(text, TITLES["wrong"], f"{HEALTHY[1]}.model_baseline.1")
    assert rows(alarm, "Cause") == [["healthy", "drop_not_delivered"]]
    assert rows(alarm, "Object") == [["none", "task transform_lakehouse.silver"]]


def test_no_valid_answer_shows_the_last_form(run, text, tmp_path) -> None:
    name = f"{IDS[9]}.agent.1"
    found = case(text, TITLES["no valid answer"], name)
    assert rows(found, "How it ended") == [
        ["-", "limit; forms sent back: 1 for its shape, 0 for an invented id"]
    ]
    assert rows(found, "Cause") == [["resource_exhausted", "resource_exhausted"]]
    assert rows(found, "Object") == [[BUILD, BUILD]]
    path = add_run(build_repo(tmp_path), "one")
    talk = conversation(form("unknown", None, []), "agent") | {"ended": "no answer", "steps": []}
    put(path, IDS[9], "agent", 1, talk)
    found = case(report(path), TITLES["no valid answer"], name)
    assert rows(found, "Cause") == [["resource_exhausted", "no form"]]


PLANTED = {
    "a table": "x.joao_silva",
    "an id": "step_runs:joao@example.org",
    "a log": "logs/joao_silva:1",
    "markdown": "a|b <img src=x> [joao](http://evil.example)",
}


def test_no_text_of_a_model_gets_into_the_report(tmp_path) -> None:
    """Row values that have the shape of a name, and Markdown, in answers and in refused forms."""
    run = add_run(build_repo(tmp_path), "one")
    wrong = form("invalid_records", "table x.joao_silva", ["x.joao_silva", MART], "step_runs:3")
    put(run, IDS[0], "agent", 1, conversation(wrong))
    invented = form("invalid_records", f"table {MART}", [], PLANTED["an id"], PLANTED["a log"])
    put(run, IDS[1], "agent", 1, conversation(invented))
    for i, cause, thing in (
        (IDS[2], PLANTED["markdown"], {"kind": "table", "name": PLANTED["a table"]}),
        (IDS[3], {"joao_silva": 1}, {"kind": PLANTED["markdown"], "name": ["joao_silva"]}),
        (IDS[4], ["joao_silva"], "joao_silva"),
    ):
        sent = form("unknown", None, [], refused="form")
        sent["input"] |= {"cause": cause, "object": thing}
        sent["problem"] = PLANTED["markdown"]
        put(run, i, "agent", 1, conversation(sent))
    sent = form("unknown", None, [], refused="form") | {"input": "joao_silva"}
    put(run, IDS[5], "agent", 1, conversation(sent))
    text = report(run)
    for part in ("joao", "evil", "<img", "words of the model", "words about the form"):
        assert part not in text
    found = case(text, TITLES["wrong"], f"{IDS[0]}.agent.1")
    unlisted = "a name that is not in the evidence"
    assert rows(found, "Object") == [[BUILD, f"table: {unlisted}"]]
    assert rows(found, "Tables only here") == [[f"{FINDINGS}, {SILVER}", unlisted]]
    found = case(text, TITLES["no valid answer"], f"{IDS[1]}.agent.1")
    assert "an invented evidence id" in found
    found = case(text, TITLES["no valid answer"], f"{IDS[2]}.agent.1")
    assert rows(found, "Cause") == [["resource_exhausted", "not one of the causes"]]
