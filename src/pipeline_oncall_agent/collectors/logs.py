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
# A line break inside a text would look like a line of its own, and half a surrogate pair,
# which JSON can hold, cannot be written to a file.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029\ud800-\udfff]+")
# A failure line has its message as JSON, where "ã" is \u00e3. The cleaning has to see "ã".
# The first two forms are an escaped backslash, which stays, and a letter in two halves.
_ESCAPED = re.compile(
    r"\\\\|\\u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}|\\u[0-9a-fA-F]{4}"
)
# Of an Airflow record, besides the text: the same on every line, or only a place in code.
_NOT_SHOWN = {"timestamp", "level", "event", "logger", "filename", "lineno", "error_detail"}
_NOT_SHOWN |= {"ti_id", "dag_id", "task_id", "run_id", "try_number", "map_index"}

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
_FAILURE_START = re.compile(rf"{_TIME}(?:event=step_failed|(?:ERROR )?stage=failed) ")
# ODP-54. A value that is not a plain word is a JSON string.
FAILURE_LINE = re.compile(
    rf"{_TIME}event=step_failed"
    r'(?P<fields>(?: [a-z_]+=(?:"(?:[^"\\]|\\.)*"|[A-Za-z0-9._-]+))+)'
)
FAILURE_FIELD = re.compile(r' ([a-z_]+)=("(?:[^"\\]|\\.)*"|[A-Za-z0-9._-]+)')
# Older, and still what a landing writes, also for a corrected file that it turned down
# while it succeeded. The class of an exception is not one of ODP-54's error types.
_OLD_FORM = re.compile(rf"{_TIME}(?:ERROR )?stage=failed error_type=(\S+) message=(.*)")


# In the text and not beside it, so a recording says it too.
_TOO_LONG = re.compile(r"\[a line of (?:more than )?[\d,]+ characters is not shown\]")


def too_long(size: str) -> str:
    return f"[a line of {size} characters is not shown]"


def read_line(raw: str) -> tuple[str | None, str]:
    """The time and the text of a line. An Airflow line is a JSON record.

    Its text goes on with its other plain fields, such as the ``exit_code`` of a killed
    process, and with the class and message of each exception. Lists and records, and so
    the stack frames, are dropped. A failure line stays as it is, so it can be taken apart.
    """
    time, text = None, raw
    if raw.startswith("{"):
        try:
            record = json.loads(raw)
        except (ValueError, RecursionError):
            record = None
        if isinstance(record, dict) and isinstance(record.get("event"), str):
            stamp = record.get("timestamp")
            time = _one_line(stamp) if isinstance(stamp, str) else None
            text = record["event"]
            if not _FAILURE_START.match(text):
                text = " | ".join([text, *_plain_fields(record), *_exceptions(record)])
    return time, _one_line(_ESCAPED.sub(_letter, text))


def _plain_fields(record: Mapping[str, object]) -> list[str]:
    return [
        f"{name}={value}"
        for name, value in record.items()
        if name not in _NOT_SHOWN and isinstance(value, str | int | float)
    ]


def _exceptions(record: Mapping[str, object]) -> list[str]:
    detail = record.get("error_detail")
    found = detail if isinstance(detail, list) else []
    return [f"{e.get('exc_type')}: {e.get('exc_value')}" for e in found if isinstance(e, dict)]


def _one_line(text: str) -> str:
    return _CONTROL.sub(" ", _COLOUR.sub("", text)).rstrip()


def _letter(escaped: re.Match[str]) -> str:
    letter = json.loads(f'"{escaped[0]}"')
    # A quote or a backslash would change where the message ends.
    return letter if letter.isprintable() and letter not in '"\\' else escaped[0]


def error_at(text: str) -> int:
    """Where the text reports an error, or -1."""
    found = None if _HARMLESS.match(text) else _ERROR.search(text)
    return found.start() if found else -1


def failure_fields(text: str) -> Mapping[str, str] | None:
    """The fields of a failure line. None for any other line, and for one it cannot read."""
    if old := _OLD_FORM.fullmatch(text):
        return {"form": "stage=failed", "error_type": old[1], "message": old[2]}
    new = FAILURE_LINE.fullmatch(text)
    if new is None:
        return None
    pairs = FAILURE_FIELD.findall(new["fields"])
    try:
        fields = {name: json.loads(v) if v.startswith('"') else v for name, v in pairs}
    except ValueError:
        return None
    if len(fields) != len(pairs) or not {"error_type", "message"} <= fields.keys():
        return None
    return {**fields, "form": "event=step_failed"}


def _shorter(line: LogLine, limit: int, at: int) -> LogLine:
    """The start of the line, or the part around ``at`` when that is further on."""
    if len(line.text) <= limit:
        return line
    start = at - limit // 2 if at > limit * 3 // 4 else 0
    return LogLine(line.id, line.link, line.time, line.text[start : start + limit], cut=True)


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
    term = search.strip() if search else ""
    # Plain text, not a pattern. In the text itself, so the place found is the right one.
    wanted = re.compile(re.escape(term), re.IGNORECASE) if term else None
    total = matched = failed = hidden = 0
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
        is_hidden = _TOO_LONG.fullmatch(whole.text) is not None
        hidden += is_hidden
        match = wanted.search(whole.text) if wanted and not is_hidden else None
        wrong_at = error_at(whole.text)
        entry = (number, _shorter(whole, limits.text, match.start() if match else wrong_at))
        if error is not None and number <= error[0] + AFTER_ERROR:
            around.append(entry)
        if error is None and wrong_at >= 0:
            error = entry
            around += before
        if fields := failure_fields(whole.text):
            failed += 1
            failures.append((*entry, fields))
        if match:
            matched += 1
            last_match = whole.id
            if len(matches) < MATCHES:
                matches.append(entry)
        before.append(entry)
        last.append(entry)

    if total == 0:
        return LogResult((), (), None, (), tuple(notes), missing="there is no line to read")

    facts: dict[int, Record] = {}
    for number, line, fields in failures:
        short = {name: clean(_one_line(v))[: limits.text] for name, v in fields.items()}
        facts[number] = Record(line.id, line.link, short)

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
        if fact := facts.get(number):  # A failure line comes with its fields, or not at all.
            size += len(fact.id) + len(str(fact.fields))
        if size > room:
            full = True
            continue
        kept[number] = line
        room -= size
    records = [fact for number, fact in facts.items() if number in kept]
    shown_matches = tuple(line.id for number, line in matches if number in kept)

    left_out = [*notes]
    if total > len(kept):
        left_out.append(f"{total - len(kept):,} of {total:,} lines are not shown")
    if hidden:
        left_out.append(
            f"{hidden:,} lines are too long to show, and a search does not look into them"
        )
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
