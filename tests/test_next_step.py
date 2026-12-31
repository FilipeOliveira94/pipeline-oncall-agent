"""The next step: from the cause to the platform's runbook, out of the pinned copy in this repo."""

import hashlib
import json
import re
import shutil
from pathlib import Path

import pytest
from agent_fixture import RIGHT, UNKNOWN

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.causes import UNKNOWN as NO_CAUSE
from pipeline_oncall_agent.causes import Cause
from pipeline_oncall_agent.diagnosis.next_step import COMMIT, PLATFORM, next_step, section
from pipeline_oncall_agent.gate import Gate
from pipeline_oncall_agent.schema import FormatError, parse

# `git rev-parse <COMMIT>:docs/runbooks` in the platform's repo.
TREE = "3e93fa8de3bd2f7465ff9701c7a67d9bfe32ca71"
RUNBOOKS = PLATFORM / "docs/runbooks"
AT = f"https://github.com/FilipeOliveira94/open-data-platform/blob/{COMMIT}/docs/runbooks/"
# Not `healthy`, which has no step.
WITH_A_STEP = [*(cause.value for cause in Cause if cause != Cause.HEALTHY), NO_CAUSE]


def answer(cause: str, confidence: str = "high") -> Answer:
    given = UNKNOWN | {"cause": cause, "claims": RIGHT["claims"], "confidence": confidence}
    return parse(Answer, json.dumps(given), "answer")


def step(cause: str, confidence: str = "high", platform: Path = PLATFORM) -> str:
    return "\n".join(next_step(answer(cause, confidence), Gate(platform, "INC-0001", platform)))


@pytest.fixture
def copy(tmp_path: Path) -> Path:
    shutil.copytree(PLATFORM, tmp_path / "platform")
    return tmp_path / "platform"


def test_the_copy_is_the_folder_of_the_pinned_commit() -> None:
    """The id that git gives the folder, so one changed letter shows, and so does another file."""
    tree = b""
    for file in sorted(RUNBOOKS.iterdir()):
        text = file.read_bytes()
        blob = hashlib.sha1(b"blob %d\0" % len(text) + text, usedforsecurity=False)
        tree += b"100644 " + file.name.encode() + b"\0" + blob.digest()
    whole = hashlib.sha1(b"tree %d\0" % len(tree) + tree, usedforsecurity=False)
    assert whole.hexdigest() == TREE
    assert {file.parent for file in PLATFORM.rglob("*") if file.is_file()} == {RUNBOOKS}


@pytest.mark.parametrize("cause", WITH_A_STEP)
def test_each_cause_leads_to_sections_that_exist(cause: str) -> None:
    text = step(cause)
    links = re.findall(r"https://\S+", text)
    assert len(links) == (2 if cause == NO_CAUSE else 3)
    for link in links:
        name, anchor = link.removeprefix(AT).split("#")
        headings = re.findall(r"^## (.+)$", (RUNBOOKS / name).read_text(), re.MULTILINE)
        assert anchor in {heading.lower().replace(" ", "-") for heading in headings}
    wanted = "Types without a runbook" if cause == NO_CAUSE else "Next step"
    runbook = (RUNBOOKS / links[0].removeprefix(AT).split("#")[0]).read_text()
    # The whole section: each of its lines, up to the next heading.
    body = runbook.split(f"\n## {wanted}\n")[1].split("\n## ")[0].strip()
    assert "\n".join(line.removeprefix("  ") for line in text.split("\n")).endswith(f"\n{body}")


@pytest.mark.parametrize("cause", WITH_A_STEP)
@pytest.mark.parametrize("change", ["removed", "renamed", "repeated", "empty", "never closed"])
def test_a_section_that_disappears_is_noticed(copy: Path, cause: str, change: str) -> None:
    heading = "Types without a runbook" if cause == NO_CAUSE else "Next step"
    link = next(link for link in re.findall(r"https://\S+", step(cause)))
    file = copy / "docs/runbooks" / link.removeprefix(AT).split("#")[0]
    before, rest = file.read_text().split(f"## {heading}\n")
    body, after = rest.split("\n## ", 1)
    file.write_text(
        {
            "removed": f"{before}## {after}",
            "renamed": f"{before}## Next steps\n{rest}",
            "repeated": f"{before}## {heading}\n{body}\n## {heading}\n{rest}",
            "empty": f"{before}## {heading}\n\n## {after}",
            "never closed": f"{before}## {heading}\n{body}\n```\n## {after}",
        }[change]
    )
    with pytest.raises(FormatError, match=re.escape(file.name)):
        step(cause, platform=copy)


@pytest.mark.parametrize("fence", ["```", "~~~"])
def test_a_heading_inside_a_code_block_ends_nothing(copy: Path, fence: str) -> None:
    step = ["1. Run:", "", f"   {fence}bash", "## Do not", f"   {fence}", "", "2. Wait."]
    text = "\n".join(["# A", "", "## Next step", "", *step, "", "## Do not", "", "x", ""])
    (copy / "docs/runbooks/a.md").write_text(text)
    assert section(Gate(copy, "INC-0001", copy), "a", "Next step") == step


def test_healthy_has_no_step() -> None:
    assert step("healthy") == "Next step:   none, because nothing is wrong."


def test_only_a_cause_with_low_confidence_has_the_warning() -> None:
    warning = "The cause is not certain: confirm it before you act."
    assert warning in step("stream_stopped", "low")
    for cause, confidence in (
        ("stream_stopped", "medium"),
        ("stream_stopped", "high"),
        ("healthy", "low"),
        (NO_CAUSE, "low"),
    ):
        assert warning not in step(cause, confidence)
