"""Reading a log: which lines matter, without ever holding the whole of it.

A log is untrusted text. Nothing here follows it: a line is only compared and cut.
"""

import json
import re
from collections import deque
from collections.abc import Callable, Iterable, Mapping

from pipeline_oncall_agent.collectors.items import Limits, LogLine, LogResult, Record

BEFORE_ERROR, AFTER_ERROR = 3, 6
LAST_LINES = 40
# Kept even when a search fills the result.
ALWAYS_LAST = 3
MATCHES = 20
FAILURES = 5

_COLOUR = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
# A line break inside a text would look like a line of its own.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]+")

# Airflow marks all of stderr as an error, and Spark writes its normal output there.
# So the level of the record says nothing, and the text decides.
_HARMLESS = re.compile(r"(?:\S* ){0,3}(?:WARN|WARNING|INFO|DEBUG)(?=[\s:])")
_ERROR = re.compile(
    r"\bevent=step_failed\b"
    r"|Traceback \(most recent call last\)"
    r"|(?:Error|Exception)\b"
    r"|\b(?:ERROR|FATAL|FAIL|FAILED|FAILURE)\b(?!=)"  # dbt ends a good run with ERROR=0
    r"|(?<!\b0 )(?<!\bno )\b[Ff]ailed\b(?!\s*[=:]\s*0\b)"
    r"|\btimed out\b|\brefused\b|\bdenied\b|\bNo space left\b"
    r"|\bexited with status [1-9]"
)

_TIME = r"(?:\d{4}-\d\d-\d\d[T ]\S+\s+)?"
# ODP-54. A value that is not a plain word is a JSON string.
_NEW_FORM = re.compile(
    rf"{_TIME}event=step_failed"
    r'(?P<fields>(?: [a-z_]+=(?:"(?:[^"\\]|\\.)*"|[A-Za-z0-9._-]+))+)'
)
_FIELD = re.compile(r' ([a-z_]+)=("(?:[^"\\]|\\.)*"|[A-Za-z0-9._-]+)')
# Older, and still what a landing writes, also for a corrected file that it turned down
# while it succeeded. The class of an exception is not one of ODP-54's error types.
_OLD_FORM = re.compile(rf"{_TIME}(?:ERROR )?stage=failed error_type=(\S+) message=(.*)")


def read_line(raw: str) -> tuple[str | None, str]:
    """The time and the text of a line. An Airflow line is a JSON record.

    Kept of an exception are its class and message; the stack frames are dropped.
    """
    time, text = None, raw
    if raw.startswith("{"):
        try:
            record = json.loads(raw)
        except (ValueError, RecursionError):
            record = None
        if isinstance(record, dict) and isinstance(record.get("event"), str):
            stamp = record.get("timestamp")
            time = _one_line(stamp[:40]) if isinstance(stamp, str) else None
            text = " | ".join([record["event"], *_exceptions(record.get("error_detail"))])
    return time, _one_line(text)


def _exceptions(detail: object) -> list[str]:
    found = detail if isinstance(detail, list) else []
    return [f"{e.get('exc_type')}: {e.get('exc_value')}" for e in found if isinstance(e, dict)]


def _one_line(text: str) -> str:
    return _CONTROL.sub(" ", _COLOUR.sub("", text)).rstrip()


def reports_error(text: str) -> bool:
    return _HARMLESS.match(text) is None and _ERROR.search(text) is not None


def failure_fields(text: str) -> Mapping[str, str] | None:
    """The fields of a failure line. None for any other line, and for one it cannot read."""
    if old := _OLD_FORM.fullmatch(text):
        return {"form": "stage=failed", "error_type": old[1], "message": old[2]}
    new = _NEW_FORM.fullmatch(text)
    if new is None:
        return None
    pairs = _FIELD.findall(new["fields"])
    try:
        fields = {name: json.loads(v) if v.startswith('"') else v for name, v in pairs}
    except ValueError:
        return None
    if len(fields) != len(pairs) or not {"error_type", "message"} <= fields.keys():
        return None
    return {**fields, "form": "event=step_failed"}


def _shorter(line: LogLine, limit: int) -> LogLine:
    if len(line.text) <= limit:
        return line
    return LogLine(line.id, line.link, line.time, line.text[:limit], cut=True)


def pick(
    log: Iterable[LogLine],
    search: str | None,
    limits: Limits,
    notes: Iterable[str],
    clean: Callable[[str], str],
) -> LogResult:
    """Go through the log once and keep what a person would look at first.

    The lines are clean already. The fields of a failure line are cleaned again, because
    a letter that is escaped in the line is a plain one only after it is taken apart.
    """
    wanted = search.strip().casefold() if search else ""
    total = matched = failed = 0
    before: deque[tuple[int, LogLine]] = deque(maxlen=BEFORE_ERROR)
    last: deque[tuple[int, LogLine]] = deque(maxlen=LAST_LINES)
    # The last ones: a landing can turn down corrected files before it fails.
    failures: deque[tuple[int, LogLine, Mapping[str, str]]] = deque(maxlen=FAILURES)
    around: list[tuple[int, LogLine]] = []
    matches: list[tuple[int, LogLine]] = []
    error: tuple[int, LogLine] | None = None
    last_match = ""

    for number, whole in enumerate(log, start=1):
        total = number
        entry = (number, _shorter(whole, limits.text))
        if error is not None and number <= error[0] + AFTER_ERROR:
            around.append(entry)
        if error is None and reports_error(whole.text):
            error = entry
            around += before
        if fields := failure_fields(whole.text):
            failed += 1
            failures.append((*entry, fields))
        if wanted and wanted in whole.text.casefold():
            matched += 1
            last_match = whole.id
            if len(matches) < MATCHES:
                matches.append(entry)
        before.append(entry)
        last.append(entry)

    if total == 0:
        return LogResult((), (), None, (), tuple(notes), missing="the log is empty")

    ends = list(reversed(last))
    # The most useful first: what comes last is left out when the result is full.
    order = [
        *([error] if error else []),
        *ends[:ALWAYS_LAST],
        *((number, line) for number, line, _ in reversed(failures)),
        *matches,
        *around,
        *ends[ALWAYS_LAST:],
    ]
    kept: dict[int, LogLine] = {}
    room = limits.characters
    full = False
    for number, line in order:
        if number in kept:
            continue
        size = len(line.id) + len(line.time or "") + len(line.text)
        if size > room:
            full = True
            break
        kept[number] = line
        room -= size

    records: list[Record] = []
    for number, line, fields in failures:
        short = {name: clean(_one_line(v))[: limits.text] for name, v in fields.items()}
        size = len(line.id) + sum(len(name) + len(value) for name, value in short.items())
        if number in kept and size <= room:
            records.append(Record(line.id, line.link, short))
            room -= size
    shown_matches = tuple(line.id for number, line in matches if number in kept)

    left_out = [*notes]
    if total > len(kept):
        left_out.append(f"{total - len(kept):,} of {total:,} lines are not shown")
    if full:
        left_out.append(f"the result reached its limit of {limits.characters:,} characters")
    if more := matched - len(shown_matches):
        left_out.append(f"{more:,} more matches, the last at {last_match}")
    if more := failed - len(records):
        left_out.append(f"{more:,} more failure lines")
    if cut := sum(line.cut for line in kept.values()):
        left_out.append(f"{cut:,} of the lines shown are cut at {limits.text:,} characters")
    return LogResult(
        lines=tuple(kept[number] for number in sorted(kept)),
        failures=tuple(records),
        first_error=error[1].id if error and error[0] in kept else None,
        matches=shown_matches,
        left_out=tuple(left_out),
    )
