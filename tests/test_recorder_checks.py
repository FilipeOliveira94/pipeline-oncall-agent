"""The two checks, each with a planted leak: it stops the recording, and only the check does."""

import base64
import json
import random
import string
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from urllib.parse import quote, quote_plus

import pytest
from recorder_fixture import (
    ID,
    PASSWORDS,
    PATROL,
    REMARK,
    STACK,
    STAFF,
    an_entry,
    collectors,
    evidence,
    files,
    healthy,
    save,
    with_log,
)

from evals.recorder import recording
from evals.recorder.checks import (
    FEW_VALUES,
    Column,
    StackValues,
    _Values,
    check_answer_key,
    script_texts,
    texts,
)
from evals.recorder.outcome import NotRecorded, line
from pipeline_oncall_agent.collectors.redact import redact

INCIDENTS = Path(__file__).parents[1] / "incidents"
PASSWORD, OLD = PASSWORDS
LOGIN = base64.b64encode(f"viewer:{PASSWORD}".encode()).decode()

# What leaks -> what is printed.
VALUES = {
    PASSWORD: "a password of the stack",
    OLD: "a password of the stack",
    quote(OLD, safe=""): "a password of the stack",
    quote_plus(OLD): "a password of the stack",
    json.dumps(OLD)[1:-1]: "a password of the stack",
    f"Basic {LOGIN}": "a password of the stack",
    STAFF: "a value of staff.full_name",
    STAFF.upper(): "a value of staff.full_name",
    f"[{PATROL}]": "a value of patrols.patrol_id",
    REMARK: "a value of zones.remark",
    "ana.lima@example.org": "a text that the redaction changes",
}
ANSWER_KEY = {
    "s3://odp-evaluation/x": "a name from the answer key",
    "reading planted.json": "a name from the answer key",
    "record_defects": "a name from the answer key",
    "file_defects": "a name from the answer key",
    **dict.fromkeys(
        "duplicate_exact duplicate_conflict invalid_value malformed_timestamp null_required"
        " orphan_fk truncated_file missing_file".split(),
        "a name from the answer key",
    ),
    "a simulated outage": "a word that tells what was done",
    "scenario 9": "a word that tells what was done",
    "POA-14": "a word that tells what was done",
    "the store: the object store did not stay down": "a text of our scripts",
    # These two reach their error through a variable.
    "the log of the task before the failure was not saved": "a text of our scripts",
    "patrols: does not have only the problem of the entry": "a text of our scripts",
    "ORDER BY raw_object_key, CAST(record_index AS bigint) LIMIT 4": "a command of our scripts",
    "is_paused = true, is_draining = false": "a command of our scripts",
    "EXECUTE rollback_to_snapshot(12)": "a command of our scripts",
    "order by raw_object_key desc": "a command of our scripts",
    "docker compose stop minio": "a command of our scripts",
    "kafka-configs --alter": "a command of our scripts",
}
LEAKS = [(1, *one) for one in VALUES.items()] + [(2, *one) for one in ANSWER_KEY.items()]


def in_a_log(root: Path, leak: str) -> None:
    found = with_log(evidence(), f"before {leak} after")
    save(root, found=collectors(found, clean=str))


def in_a_record(root: Path, leak: str) -> None:
    found = evidence()
    steps = tuple(
        step.model_copy(update={"error_message": f"before {leak} after"}) if step.error_type
        else step
        for step in found.step_runs
    )  # fmt: skip
    save(root, found=collectors(replace(found, step_runs=steps), clean=str))


def in_an_answer(root: Path, leak: str) -> None:
    save(root, an_entry(question=f"Why {leak} now?"))


PLACES: dict[Callable[[Path, str], None], str] = {
    in_a_log: "logs/dbt_build-1:6",
    in_a_record: "step_runs:1",
    in_an_answer: "about.json",
}


def test_without_a_leak_it_is_saved(tmp_path: Path) -> None:
    for plant in PLACES:
        plant(tmp_path, "nothing")
    save(tmp_path, healthy())


@pytest.mark.parametrize("plant", PLACES, ids=lambda plant: plant.__name__)
@pytest.mark.parametrize(("check", "leak", "kind"), LEAKS, ids=[one[1][:20] for one in LEAKS])
def test_a_leak_stops_it_and_only_the_check_does(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, plant, check: int, leak: str, kind: str
) -> None:
    with pytest.raises(NotRecorded) as caught:
        plant(tmp_path, leak)
    assert caught.value.result == f"check {check} failed"
    assert caught.value.why == (f"{PLACES[plant]}: {kind}",)
    assert files(tmp_path) == {}
    printed = line(ID, caught.value.result, caught.value.why, kept_aside=False)
    assert leak not in printed and str(len(leak)) not in printed.split(PLACES[plant])[1]
    assert line(ID, caught.value.result, caught.value.why, kept_aside=True) == (
        f"{ID}: check {check} failed"
    )
    off = {1: "check_values", 2: "check_answer_key"}[check]
    monkeypatch.setattr(recording, off, lambda *_: None)
    plant(tmp_path, leak)
    assert files(tmp_path)


def test_a_leak_gets_past_the_real_redaction_and_not_past_the_check(tmp_path: Path) -> None:
    with pytest.raises(NotRecorded, match="check 1 failed"):
        save(tmp_path, found=with_log(evidence(), f"patrol of {STAFF}"))


@pytest.mark.parametrize(
    "text",
    [
        "odp-174-silver-scd2",  # A Spark job of the platform.
        "ODP-219: the landing ends here",
        "DELETE FROM iceberg.silver.t WHERE execution_id = ?",
        "default",
        "planted_on",
        "0047110",
        "Marina",
    ],
)
def test_an_ordinary_text_passes(tmp_path: Path, text: str) -> None:
    for plant in PLACES:
        plant(tmp_path, text)


def column(**more) -> StackValues:
    return replace(STACK, columns=(Column("a_table.a_column", **more),))


@pytest.mark.parametrize(
    ("given", "text", "stops"),
    [
        # As many different values as a status can have, and one more.
        ({"values": [f"state {n}" for n in range(FEW_VALUES)] * 2}, "state 7", False),
        ({"values": [f"state {n}" for n in range(FEW_VALUES + 1)]}, "state 7", True),
        ({"values": ["state 7"], "personal": True}, "state 7", True),
        ({"values": ["ana"], "personal": True}, "ana", False),
        ({"values": ["Souza"], "personal": True}, "Souza", False),
        ({"values": ["Moraes"], "personal": True}, "Moraes", True),
        ({"values": range(100_000, 100_100)}, "100007 rows", False),
        ({"values": [100_007], "key": True}, "id 100007", True),
        ({"values": [1_234_567.0], "key": True}, "id 1234567", True),
        ({"values": ["1234567.0"], "key": True}, "id 1234567", True),
        ({"values": [100_007], "key": True}, "1000071 rows, 9100007", False),
        ({"values": ["2026-12-19"], "key": True}, "2026-12-19", False),
        ({"values": ["2026-12-19T03:00:00Z"], "key": True}, "2026-12-19T03:00:00Z", False),
        ({"values": ["2026-12-19/A"], "key": True}, "2026-12-19/A", True),
        ({"values": [{"who": ["Moraes", None]}], "personal": True}, "Moraes", True),
        # The name of a table or column is no row value: a drop has a list of its own tables.
        ({"values": ["bioguardia_ops__patrols", "patrols"], "key": True}, "patrols", False),
    ],
)
def test_which_row_values_are_looked_for(
    tmp_path: Path, given: dict, text: str, stops: bool
) -> None:
    source = collectors(with_log(evidence(), f"has {text}"), clean=str)
    if not stops:
        save(tmp_path, found=source, stack=column(**given))
        return
    with pytest.raises(NotRecorded) as caught:
        save(tmp_path, found=source, stack=column(**given))
    assert caught.value.why == ("logs/dbt_build-1:6: a value of a_table.a_column",)


@pytest.mark.parametrize(
    "stack",
    [
        StackValues((), STACK.columns),
        StackValues(("",), STACK.columns),
        StackValues(("abc", PASSWORD), STACK.columns),
        StackValues(PASSWORDS, ()),
    ],
)
def test_a_check_without_anything_to_compare_does_not_pass(
    tmp_path: Path, stack: StackValues
) -> None:
    with pytest.raises(ValueError, match="needs the passwords and the rows"):
        save(tmp_path, stack=stack)
    assert files(tmp_path) == {}


def test_a_password_is_found_at_every_place_of_a_base64_text() -> None:
    rng = random.Random(14)  # noqa: S311
    for _ in range(300):
        secret = "".join(rng.choices(string.printable[:94], k=rng.randint(8, 40)))
        values = _Values(StackValues((secret,), STACK.columns), set())
        whole = rng.randbytes(rng.randint(0, 9)) + secret.encode() + rng.randbytes(3)
        for encode in (base64.b64encode, base64.urlsafe_b64encode):
            assert values.find(f"Basic {encode(whole).decode()} x") == "a password of the stack"


def test_many_hits_are_counted(tmp_path: Path) -> None:
    with pytest.raises(NotRecorded) as caught:
        save(tmp_path, found=with_log(evidence(), *[STAFF] * 15))
    assert len(caught.value.why) == 11
    assert caught.value.why[-1] == "and 5 more"


def test_the_texts_come_from_the_code_of_the_scripts() -> None:
    found = script_texts()
    assert "the new password is not accepted" in found  # batch.py
    assert "version 2 is not released yet" in found  # files.py
    assert "this is not the throwaway stack; nothing was done" in found  # stack.py
    assert not any("the table's current snapshot and the one before it" in one for one in found)


def test_what_the_stack_has_is_not_in_a_repr() -> None:
    assert not any(one in repr(STACK) for one in (*PASSWORDS, STAFF, PATROL))


def test_only_a_known_result_can_be_printed() -> None:
    for result in ("saved", "retired", "not made", "evidence not read", "fact 12 found nothing"):
        assert line(ID, result, kept_aside=True) == f"{ID}: {result}"
    for result in ("fact 0 found nothing", "check 3 failed", "the stream did not start", ""):
        with pytest.raises(ValueError, match="may be printed"):
            line(ID, result, kept_aside=True)


def test_every_committed_recording_is_still_clean() -> None:
    """A new rule of the redaction that would change one shows here. Check 1 has no stack left."""
    answers = INCIDENTS.parent / "evals/answers"
    for folder in sorted(INCIDENTS.glob("INC-*")):
        found = texts(folder / "evidence", answers / folder.name)
        assert [place for place, text in found if redact(text) != text] == []
        check_answer_key(folder / "evidence", answers / folder.name)
