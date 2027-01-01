"""The two checks that a recording has to pass before it is saved.

Check 1 looks for values: text that the redaction would still change, the real passwords of the
stack, and real row values from it. Check 2 looks for the answer key: what the simulator calls
its defects, and the words, messages and commands of our own scripts. Both look at every text of
the evidence and of the answers. What they report is a place and a kind, never the value.
"""

import ast
import base64
import datetime as dt
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from urllib.parse import quote, quote_plus

from evals import produce
from evals.recorder.outcome import NotRecorded
from evals.settings import TELLING
from pipeline_oncall_agent.collectors.graph import TABLE_TYPES
from pipeline_oncall_agent.collectors.logs import read_line
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.evidence import ManifestNode

# A shorter value would be in ordinary log lines. Only the redaction looks for it (Filipe,
# 2027-01-01), as for dates, whole numbers and the columns below.
SHORTEST = 6
# A column with no more different values than this has statuses and types, not rows.
FEW_VALUES = 50
MOST_SHOWN = 10
# In the answer key these two say what the other check looks for, and have a closed form.
_OWN_FIELDS = {"incident_id", "origin"}
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
_WHOLE_NUMBER = re.compile(r"-?\d+(?:\.0+)?")
_DATE = re.compile(
    r"\d{4}-\d\d(?:-\d\d(?:[T ][\d:.,]+ ?(?:Z|UTC|[+-]\d\d:?\d\d)?)?)?|\d\d/\d\d/\d{4}"
)

_ANSWER_KEY = re.compile(
    r"odp-evaluation|planted\.json|file_defects|record_defects"
    r"|duplicate_exact|duplicate_conflict|invalid_value|malformed_timestamp|null_required"
    r"|orphan_fk|truncated_file|missing_file",
    re.IGNORECASE,
)
# Parts of what the scripts send to the stack. None of them is in the platform's own messages.
_COMMANDS = re.compile(
    r"rollback_to_snapshot|ORDER BY raw_object_key(?:,| DESC)|is_draining|docker (?:compose|exec)"
    r"|kafka-(?:configs|topics|delete-records)",
    re.IGNORECASE,
)
# The platform's own messages and one of its Spark jobs name an issue: odp-174-silver-scd2
_ODP_ISSUE = re.compile(r"odp[-_]?[0-9]", re.IGNORECASE)
_SHORTEST_TEXT = 18
_SQL = re.compile(r"\b(?:SELECT|FROM|JOIN|WHERE|AND|ORDER|UPDATE|INSERT|DELETE|ALTER)\b|\n|[{}<]")

type Look = Callable[[str], str | None]


@dataclass(frozen=True, slots=True)
class Column:
    """All values of a column of the stack's drops or stream tables. ``name`` is public."""

    name: str
    values: Iterable[object] = field(repr=False)
    personal: bool = False
    key: bool = False


@dataclass(frozen=True, slots=True)
class StackValues:
    """What the stack of this recording really has. A rotated password is there twice."""

    passwords: tuple[str, ...] = field(repr=False)
    columns: tuple[Column, ...]


def texts(evidence: Path, answers: Path) -> Iterator[tuple[str, str]]:
    """Every text of a recording with its place: an evidence id, or a file of the answers."""
    for path in sorted([*evidence.rglob("*"), *answers.rglob("*")]):
        if path.is_dir():
            continue
        content = path.read_text(encoding="utf-8")
        if path.suffix == ".json":
            yield from ((path.name, text) for text in _strings(json.loads(content)))
            continue
        for n, raw in enumerate(content.split("\n")[:-1], start=1):
            if path.suffix == ".jsonl":
                yield from ((f"{path.stem}:{n}", text) for text in _strings(json.loads(raw)))
            else:
                place = f"logs/{path.name.removesuffix('.log')}:{n}"
                yield from ((place, text) for text in read_line(raw) if text)


def _strings(value: object) -> Iterator[str]:
    match value:
        case str():
            yield value
        case dict():
            for name, inner in value.items():
                if name not in _OWN_FIELDS:
                    yield from _strings(inner)
        case list() | tuple():
            for inner in value:
                yield from _strings(inner)


def check_values(
    evidence: Path, answers: Path, stack: StackValues, names: Iterable[ManifestNode]
) -> None:
    """Check 1. ``names`` are the tables of the platform: one of their names is no row value."""
    known = {
        word.lower()
        for node in names
        if node.resource_type in TABLE_TYPES  # The name of a dbt test has its arguments.
        for name in (node.name, node.schema_name or "", *node.columns)
        for word in (name, *name.split("__"))
    }
    values = _Values(stack, known)

    def look(text: str) -> str | None:
        return values.find(text) or ("a text that the redaction changes" if _dirty(text) else None)

    _report("check 1 failed", texts(evidence, answers), look)


def check_answer_key(evidence: Path, answers: Path) -> None:
    """Check 2."""
    _report("check 2 failed", texts(evidence, answers), _tells)


def _report(result: str, found: Iterable[tuple[str, str]], look: Look) -> None:
    hits = list(dict.fromkeys(f"{place}: {what}" for place, text in found if (what := look(text))))
    if hits:
        more = [f"and {len(hits) - MOST_SHOWN:,} more"] if len(hits) > MOST_SHOWN else []
        raise NotRecorded(result, *hits[:MOST_SHOWN], *more)


def _dirty(text: str) -> bool:
    return redact(text) != text


def _tells(text: str) -> str | None:
    if _ANSWER_KEY.search(text):
        return "a name from the answer key"
    if any(not _ODP_ISSUE.match(word[0]) for word in TELLING.finditer(text)):
        return "a word that tells what was done"
    if _COMMANDS.search(text):
        return "a command of our scripts"
    lower = text.lower()
    if any(message in lower for message in script_texts()):
        return "a text of our scripts"
    return None


@cache
def script_texts() -> frozenset[str]:
    """Every sentence in ``evals/produce``, read from the code, so a new one is in by itself. An
    error text can reach its ``raise`` through a variable, so all of them count. Not the
    docstrings, and no SQL or program: pieces of those are in the platform's own logs too, and
    ``_COMMANDS`` has what is only ours."""
    found: set[str] = set()
    for file in Path(produce.__file__).parent.glob("*.py"):
        tree = ast.parse(file.read_text(encoding="utf-8"))
        alone = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                text = node.value.strip().lower()
                sentence = len(text) >= _SHORTEST_TEXT and text.count(" ") >= 2
                if sentence and not _SQL.search(node.value) and id(node) not in alone:
                    found.add(text)
    if not found:
        raise ValueError("the scripts have no text to look for")
    return frozenset(found)


class _Values:
    """Finds any of many values in a text, in one pass: by the first characters, then whole."""

    def __init__(self, stack: StackValues, known: set[str]) -> None:
        # With nothing to compare, or a password too short to look for, a leak would pass.
        if not stack.passwords or min(map(len, stack.passwords)) < SHORTEST or not stack.columns:
            raise ValueError("check 1 needs the passwords and the rows of the stack")
        self._kinds: dict[str, str] = {}
        for column in stack.columns:
            for value in _worth_looking_for(column, known):
                for form in _as_written(value):
                    self._kinds.setdefault(form, f"a value of {column.name}")
        for password in stack.passwords:
            for form in (*_as_written(password), *_in_base64(password)):
                self._kinds[form] = "a password of the stack"
        self._lengths: dict[str, set[int]] = {}
        for form in self._kinds:
            self._lengths.setdefault(form[:SHORTEST], set()).add(len(form))

    def find(self, text: str) -> str | None:
        text = text.lower()
        for start in range(len(text) - SHORTEST + 1):
            for length in self._lengths.get(text[start : start + SHORTEST], ()):
                form = text[start : start + length]
                if (kind := self._kinds.get(form)) and not _in_a_number(text, start, form):
                    return kind
        return None


def _in_a_number(text: str, start: int, form: str) -> bool:
    """A number inside a longer one is another number."""
    around = text[start - 1 : start] + text[start + len(form) : start + len(form) + 1]
    return _NUMBER.fullmatch(form) is not None and any(one.isdigit() for one in around)


def _worth_looking_for(column: Column, known: set[str]) -> Iterator[str]:
    values = {text for value in column.values for text in _leaves(value)}
    if not (column.personal or column.key) and len(values) <= FEW_VALUES:
        return
    for text in values:
        number = _WHOLE_NUMBER.fullmatch(text)
        # A date of a person is a date too. An id or a phone can be a whole number.
        skip = number and not (column.personal or column.key) or _DATE.fullmatch(text)
        if len(text) >= SHORTEST and not skip and text.lower() not in known:
            yield text


def _leaves(value: object) -> Iterator[str]:
    match value:
        case Mapping():
            for inner in value.values():
                yield from _leaves(inner)
        case list() | tuple():
            for inner in value:
                yield from _leaves(inner)
        case None | dt.date():
            return
        case float() if value.is_integer():
            yield str(int(value))
        case _:
            text = str(value).strip()
            # A whole number that was read as a decimal one: 1234567.0
            yield text.partition(".")[0] if _WHOLE_NUMBER.fullmatch(text) else text


def _as_written(value: str) -> set[str]:
    """As it is, in an address, and inside JSON."""
    in_json = {json.dumps(value, ensure_ascii=ascii_)[1:-1] for ascii_ in (True, False)}
    forms = {value, quote(value, safe=""), quote(value), quote_plus(value), *in_json}
    return {form.lower() for form in forms if len(form) >= SHORTEST}


def _in_base64(value: str) -> Iterator[str]:
    """What is the same whatever stands before and after it, as in ``user:password``."""
    data = value.encode()
    for before in range(3):
        text = base64.b64encode(b"\0" * before + data).decode()
        end = (before + len(data)) * 8 // 6
        part = text[-(-before * 8 // 6) : end]
        if len(part) >= SHORTEST:
            yield from {part.lower(), part.replace("+", "-").replace("/", "_").lower()}
