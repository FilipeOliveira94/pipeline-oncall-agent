"""POA-7: the spending record and its limits, and the command that reports them."""

from __future__ import annotations

import json
import os
import pathlib
import pwd
import subprocess
import sys
from decimal import Decimal

import pytest
from conftest import REAL_RECORD
from model_standin import SONNET

from pipeline_oncall_agent import cli
from pipeline_oncall_agent.model import limits, spending
from pipeline_oncall_agent.model.errors import PaidRunError, SpendingLimit
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.spending import (
    RunSpending,
    Spending,
    spending_by_stage,
    spending_of_run,
)


def _spent(stage: Stage = Stage.DRY) -> Decimal:
    return spending_by_stage()[stage].spent


def _spend(stage: Stage, usd: str) -> None:
    run = Spending(stage, "r")
    run.settle(run.reserve(Decimal(usd), SONNET), Decimal(usd))


# --- the limits


def test_the_limits_are_what_filipe_approved() -> None:
    """2026-12-26. Changing these numbers needs his decision, named in the PR."""
    assert dict(limits.STAGE_LIMITS_USD) == {"dry": 5, "development": 35, "final": 20}
    assert sum(limits.STAGE_LIMITS_USD.values()) == limits.TOTAL_LIMIT_USD == 60


@pytest.mark.parametrize(("stage", "limit"), limits.STAGE_LIMITS_USD.items())
def test_a_stage_stops_at_its_limit_and_not_before(stage, limit) -> None:
    run = Spending(stage, "r")
    number = run.reserve(limit - 1, SONNET)
    with pytest.raises(SpendingLimit, match=f"the {stage} stage has 1.0000 left of {limit}"):
        run.reserve(Decimal("1.01"), SONNET)
    # A refused request leaves nothing behind, and exactly the limit is allowed.
    run.reserve(Decimal(1), SONNET)
    assert _spent(stage) == limit
    # What a request did not cost is free again.
    run.settle(number, Decimal(0))
    assert _spent(stage) == 1
    # Another stage has its own.
    assert sum(s.spent for s in spending_by_stage().values()) == 1


def test_the_total_holds_too(monkeypatch) -> None:
    monkeypatch.setattr(spending, "TOTAL_LIMIT_USD", Decimal(6))
    _spend(Stage.DRY, "5")
    with pytest.raises(SpendingLimit, match=r"v0.1 has 1.0000 left of 6"):
        Spending(Stage.FINAL, "r").reserve(Decimal(2), SONNET)
    Spending(Stage.FINAL, "r").reserve(Decimal(1), SONNET)


def test_a_restart_keeps_the_count() -> None:
    _spend(Stage.DRY, "4")
    Spending(Stage.DRY, "crashed").reserve(Decimal("0.5"), SONNET)
    with pytest.raises(SpendingLimit):
        Spending(Stage.DRY, "next").reserve(Decimal("0.51"), SONNET)


def test_nothing_from_outside_changes_a_limit_or_the_record(tmp_path) -> None:
    """A real process, with every variable that could move the record or the limits."""
    code = (
        "from pipeline_oncall_agent.model import limits, spending\n"
        "print(spending.record_path())\n"
        "print(*limits.STAGE_LIMITS_USD.values(), limits.TOTAL_LIMIT_USD)\n"
    )
    names = ("HOME", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "PIPELINE_ONCALL_LIMIT", "USER")
    done = _python(code, env={name: str(tmp_path) for name in names})
    home = pwd.getpwuid(os.getuid()).pw_dir
    expected = f"{home}/.local/share/pipeline-oncall-agent/spending.jsonl"
    assert done.stdout.splitlines() == [expected, "5 35 20 60"], done.stderr
    assert str(REAL_RECORD) == expected


@pytest.mark.parametrize("wrong", ["0", "-1", "NaN", "Infinity"])
def test_a_reservation_that_would_make_room_is_refused(wrong) -> None:
    with pytest.raises(ValueError, match="above 0"):
        Spending(Stage.DRY, "r").reserve(Decimal(wrong), SONNET)
    run = Spending(Stage.DRY, "r")
    number = run.reserve(Decimal(1), SONNET)
    if wrong != "0":
        with pytest.raises(ValueError, match="from 0"):
            run.settle(number, Decimal(wrong))
    assert _spent() == 1


def test_a_run_names_a_stage_and_itself() -> None:
    with pytest.raises(ValueError, match="everything"):
        Spending("everything", "r")
    for name in ("", "../x", "a b", "x" * 81, "a\n"):
        with pytest.raises(PaidRunError, match="name of a run"):
            Spending(Stage.DRY, name)


# --- the record


def test_the_two_lines_of_a_request(record) -> None:
    run = Spending(Stage.DRY, "2026-12-26-dry")
    run.settle(run.reserve(Decimal("0.5"), SONNET), Decimal("0.2"))
    reserved, settled = map(json.loads, record.read_text().splitlines())
    assert reserved.pop("at") and settled.pop("at")
    assert reserved == {
        "request": 1,
        "event": "reserved",
        "usd": "0.5",
        "stage": "dry",
        "run": "2026-12-26-dry",
        "model": SONNET,
    }
    assert settled == {"request": 1, "event": "settled", "usd": "0.2"}


def test_a_cost_over_its_reservation_is_recorded_and_stops_the_run() -> None:
    run = Spending(Stage.DRY, "r")
    with pytest.raises(PaidRunError, match="only 0.1000 was reserved"):
        run.settle(run.reserve(Decimal("0.1"), SONNET), Decimal("0.3"))
    assert _spent() == Decimal("0.3")


RESERVED = '{"request": 1, "event": "reserved", "usd": "1", "stage": "dry", "run": "r"}\n'
SETTLED = '{"request": 1, "event": "settled", "usd": "0.5"}\n'
BROKEN = {
    "a line cut short": RESERVED + '{"request": 1, "eve',
    "a last line without its end": RESERVED.rstrip(),
    "an empty line": RESERVED + "\n",
    "not JSON objects": "[]\n",
    "an unknown stage": RESERVED.replace("dry", "free"),
    "no name of the run": RESERVED.replace(', "run": "r"', ""),
    "an unknown event": RESERVED + SETTLED.replace("settled", "refunded"),
    "a negative cost": RESERVED + SETTLED.replace("0.5", "-9"),
    "no number": RESERVED + SETTLED.replace("0.5", "NaN"),
    "a cost with no reservation": SETTLED,
    "a cost given twice": RESERVED + SETTLED + SETTLED,
    "a reservation given twice": RESERVED + RESERVED,
    "a request without a number": RESERVED.replace('1, "event', 'null, "event'),
}


@pytest.mark.parametrize("content", BROKEN.values(), ids=BROKEN)
def test_a_record_that_cannot_be_read_stops_everything(content, record, capsys) -> None:
    record.parent.mkdir()
    record.write_text(content)
    with pytest.raises(PaidRunError, match="cannot be read"):
        Spending(Stage.DRY, "r").reserve(Decimal("0.01"), SONNET)
    assert record.read_text() == content
    # The report says so too, and never prints zeros.
    assert cli.main(["spending"]) == 1
    out, err = capsys.readouterr()
    assert out == "" and "what was spent is not known" in err


def test_the_lines_of_the_test_above_are_right_when_not_broken(record) -> None:
    record.parent.mkdir()
    record.write_text(RESERVED + SETTLED)
    assert _spent() == Decimal("0.5")


def test_what_one_run_has_spent(record) -> None:
    assert spending_of_run("r") == RunSpending(Decimal(0), Decimal(0), 0, 0)
    assert not record.exists()
    _spend(Stage.DRY, "0.5")
    _spend(Stage.DEVELOPMENT, "0.25")
    Spending(Stage.DRY, "r").reserve(Decimal("0.125"), SONNET)
    Spending(Stage.DRY, "r2").reserve(Decimal(1), SONNET)
    assert spending_of_run("r") == RunSpending(Decimal("0.75"), Decimal("0.125"), 1, 3)


def _python(code: str, *arguments: str, env: dict[str, str] | None = None):
    return subprocess.run(  # noqa: S603
        [sys.executable, "-c", code, *arguments],
        env={"PATH": os.environ["PATH"]} | (env or {}),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


# Each process tries to reserve the last dollar, and reads slowly enough for the others to come
# between its reading and its writing.
RACE = """
import contextlib, pathlib, sys, time
from decimal import Decimal
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.errors import SpendingLimit
spending.record_path = lambda: pathlib.Path(sys.argv[1])
read = spending._read
def slowly(file):
    found = read(file)
    time.sleep(0.3)
    return found
spending._read = slowly
if sys.argv[2] == "unlocked":
    spending.fcntl.flock = lambda *_: None
run = spending.Spending("dry", "r")
print("ready", flush=True)
sys.stdin.readline()
with contextlib.suppress(SpendingLimit):
    run.reserve(Decimal(1), "m")
    print("reserved")
"""


@pytest.mark.parametrize("lock", ["locked", "unlocked"])
def test_runs_at_the_same_time_cannot_pass_a_limit_together(lock, record) -> None:
    """With its control: without the lock, they do."""
    _spend(Stage.DRY, "4")
    processes = [
        subprocess.Popen(  # noqa: S603
            [sys.executable, "-c", RACE, str(record), lock],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        for _ in range(4)
    ]
    for process in processes:
        assert process.stdout.readline() == "ready\n"
    for process in processes:
        process.stdin.write("go\n")
        process.stdin.flush()
    reserved = sum(process.communicate(timeout=60)[0].count("reserved") for process in processes)
    assert reserved == 1 if lock == "locked" else reserved > 1


# --- the command


def test_the_report_without_a_record_needs_no_key_and_writes_nothing(record, capsys) -> None:
    assert cli.main(["spending"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "USD             limit     spent      left",
        "dry              5.00    0.0000    5.0000",
        "development     35.00    0.0000   35.0000",
        "final           20.00    0.0000   20.0000",
        "v0.1 total      60.00    0.0000   60.0000",
    ]
    assert not record.parent.exists()


def test_the_report_of_each_stage(capsys) -> None:
    """dry: 1.25 + 0.5 settled, 0.4 open. development: 10.0001 settled."""
    for usd in ("1.25", "0.5"):
        _spend(Stage.DRY, usd)
    Spending(Stage.DRY, "crashed").reserve(Decimal("0.4"), SONNET)
    _spend(Stage.DEVELOPMENT, "10.0001")
    assert cli.main(["spending"]) == 0
    assert capsys.readouterr().out.splitlines()[1:] == [
        "dry              5.00    2.1500    2.8500",
        "development     35.00   10.0001   24.9999",
        "final           20.00    0.0000   20.0000",
        "v0.1 total      60.00   12.1501   47.8499",
        "Requests with no known cost, counted at the most they could cost: 1, 0.4000 USD",
    ]


def test_the_command_has_no_way_to_raise_a_limit_or_give_a_key(capsys) -> None:
    for more in (["--limit", "100"], ["--max-usd", "100"], ["--key", "k"], ["100"]):
        with pytest.raises(SystemExit) as exit:
            cli.main(["spending", *more])
        assert exit.value.code == 2
    capsys.readouterr()
    with pytest.raises(SystemExit):
        cli.main(["spending", "--help"])
    assert capsys.readouterr().out.count("--") == 1  # --help


def test_the_installed_command_runs() -> None:
    script = pathlib.Path(sys.executable).parent / "pipeline-oncall"
    done = subprocess.run([script, "--help"], capture_output=True, text=True, check=False)  # noqa: S603
    assert (done.returncode, "spending" in done.stdout) == (0, True), done.stderr
