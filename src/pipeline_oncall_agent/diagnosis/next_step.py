"""The next step of an answer, out of the platform's runbooks, to show to a person.

Code picks the runbook from the cause. The model reads no runbook and names none, and nothing here
runs a step. `docs/epics/diagnosis.md` says how to renew the copy.
"""

from pathlib import Path

from pipeline_oncall_agent.answer import Answer
from pipeline_oncall_agent.causes import UNKNOWN, Cause
from pipeline_oncall_agent.gate import Gate, Source
from pipeline_oncall_agent.schema import FormatError, lines_of

# An unchanged copy of the platform's docs/runbooks at this commit, and nothing else of it.
PLATFORM = Path(__file__).parents[1] / "platform"
COMMIT = "aad67bf7706c5bc453d257d5528332adad70f75d"

_RUNBOOKS = {
    Cause.FILE_CORRUPT: "source-file-rejected",
    Cause.FILE_MISSING: "source-file-rejected",
    Cause.DROP_NOT_DELIVERED: "drop-not-delivered",
    Cause.CONTRACT_MISMATCH: "contract-mismatch",
    Cause.INVALID_RECORDS: "invalid-records",
    Cause.SERVICE_UNAVAILABLE: "service-unavailable",
    Cause.RESOURCE_EXHAUSTED: "memory-or-disk-exhausted",
    Cause.CREDENTIAL_REJECTED: "credential-rejected",
    # The nearest one. The platform has none for a wrong Bronze or Silver script.
    Cause.TRANSFORM_DEFECT: "dbt-model-or-test-failed",
    Cause.BLOCKED_BY_OPEN_CHECK: "blocked-by-check",
    Cause.STREAM_STOPPED: "stream-stopped-or-behind",
    Cause.STREAM_DATA_EXPIRED: "stream-stopped-or-behind",
}


def next_step(answer: Answer, gate: Gate) -> list[str]:
    if answer.cause == Cause.HEALTHY:
        return ["Next step:   none, because nothing is wrong."]
    if answer.cause == UNKNOWN:
        name, heading = "README", "Types without a runbook"
        about = [
            "No single cause was found. If a step failed, look next at the `error_type` in its",
            "last line. Most types have a runbook:",
            f"  {_link('README', 'Runbooks')}",
            "The text below says where to look first for the others.",
        ]
    else:
        name, heading = _RUNBOOKS[Cause(answer.cause)], "Next step"
        about = [
            'This program runs none of it. Before a command, read "Confirm" and "Do not" there,',
            "and here what the commands need and what they can stop:",
            f"  {_link('README', 'Before you run a command')}",
            f"  {_link('README', 'Names in the commands')}",
        ]
        if answer.confidence == "low":
            about.insert(0, "The cause is not certain: confirm it before you act.")
    lines = [_link(name, heading), *about, "", *section(gate, name, heading)]
    return ["Next step, from the platform's runbooks:", *(f"  {line}".rstrip() for line in lines)]


def section(gate: Gate, name: str, heading: str) -> list[str]:
    """All of it: a cut could drop the condition of a command."""
    path = f"docs/runbooks/{name}.md"
    found: list[str] = []
    times, wanted, in_code = 0, False, False
    for line in lines_of(gate.read(Source.PLATFORM_DOCS, path)):
        if line.lstrip().startswith(("```", "~~~")):
            in_code = not in_code
        if line.startswith("## ") and not in_code:
            wanted = line == f"## {heading}"
            times += wanted
        elif wanted:
            found.append(line)
    text = "\n".join(found).strip("\n")
    if times != 1 or in_code or not text.strip():
        raise FormatError(f"{path}: needs one section with text: {heading}")
    return lines_of(text)


def _link(name: str, heading: str) -> str:
    repo = "https://github.com/FilipeOliveira94/open-data-platform"
    anchor = heading.lower().replace(" ", "-")
    return f"{repo}/blob/{COMMIT}/docs/runbooks/{name}.md#{anchor}"
