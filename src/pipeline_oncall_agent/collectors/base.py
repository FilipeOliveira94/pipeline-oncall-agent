"""The interface of the collectors, the same over a recording and the live platform.

A backend only yields raw records and lines. ``Collectors`` is the one place that hands
them out: it cleans, then searches and cuts, and says what it left out. In that order,
because a cut before the cleaning could leave half of a value that is not recognised.
"""

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from itertools import islice
from typing import Protocol

from pipeline_oncall_agent.collectors.items import Limits, LogLine, LogResult, Record, Result
from pipeline_oncall_agent.collectors.logs import pick, read_line
from pipeline_oncall_agent.evidence import ServiceSource, TaskSource

# A longer line is cut here, before the cleaning. Its last part is then dropped, because
# the cut can be in the middle of a value.
MAX_LINE = 100_000
_DROPPED_AT_A_CUT = 1_000
_LONGEST_TIME = 40


def clean(text: str) -> str:
    """The place of the redaction (POA-10). It changes nothing yet, so nothing that comes
    out of here may reach a model before that issue is done."""
    return text


@dataclass(frozen=True, slots=True)
class Found[T]:
    """What a backend has for one question. ``missing`` says why it has nothing."""

    items: Iterable[T] = ()
    total: int = 0
    notes: tuple[str, ...] = ()
    missing: str | None = None


@dataclass(frozen=True, slots=True)
class RawLine:
    id: str
    link: str
    text: str


class Backend(Protocol):
    """Reads through the gate, and gives ids and links. Newest first, except log lines."""

    def runs(self, dag_id: str | None, state: str | None) -> Found[Record]: ...

    def tasks(self, dag_id: str, run_id: str) -> Found[Record]: ...

    def service_logs(self, service: str) -> Found[Record]: ...

    def lines(self, source: TaskSource | ServiceSource) -> Found[RawLine]:
        """The whole log, line by line. The total is not known."""
        ...


class Collectors:
    """What the agent and the recorder call. A new collector is a method here, and builds
    its result with ``_result``."""

    def __init__(
        self,
        backend: Backend,
        limits: Limits | None = None,
        clean: Callable[[str], str] = clean,
    ) -> None:
        self._backend = backend
        self._limits = limits or Limits()
        self._clean = clean

    def list_runs(self, dag_id: str | None = None, state: str | None = None) -> Result:
        """The runs of a DAG or of all of them, newest first."""
        return self._result(self._backend.runs(dag_id, state))

    def run_states(self, dag_id: str, run_id: str) -> Result:
        """Each attempt of each task of a run, and whether it has a log."""
        return self._result(self._backend.tasks(dag_id, run_id))

    def service_logs(self, service: str) -> Result:
        """The starts of a service that have a log, newest first."""
        return self._result(self._backend.service_logs(service))

    def read_log(self, source: TaskSource | ServiceSource, search: str | None = None) -> LogResult:
        """The failure lines, the first error, the end, and the lines with ``search``."""
        found = self._backend.lines(source)
        if found.missing:
            return LogResult((), (), None, (), found.notes, missing=found.missing)
        lines = self._clean_lines(found.items)
        return pick(lines, search, self._limits, found.notes, self._clean)

    def log_lines(self, source: TaskSource | ServiceSource) -> Iterator[LogLine]:
        """Every line of a log, clean, and shortened only when it is longer than ``MAX_LINE``.
        For the recorder, not for a model.

        A log that is not there is a ``LookupError``, so nobody takes it for an empty one.
        """
        found = self._backend.lines(source)
        if found.missing:
            raise LookupError(found.missing)
        return self._clean_lines(found.items)

    def _clean_lines(self, raw: Iterable[RawLine]) -> Iterator[LogLine]:
        for line in raw:
            time, text = read_line(line.text)
            cut = len(text) > MAX_LINE
            text = self._clean(text[:MAX_LINE])
            if cut:
                text = text[:-_DROPPED_AT_A_CUT]
            time = time and self._clean(time)[:_LONGEST_TIME]
            yield LogLine(line.id, line.link, time, text, cut)

    def _result(self, found: Found[Record]) -> Result:
        items: list[Record] = []
        left_out = [*found.notes]
        room, cut = self._limits.characters, 0
        for raw in islice(found.items, self._limits.records):
            fields, longer = self._clean_fields(raw.fields)
            size = len(raw.id) + len(str(fields))
            if size > room:
                left_out.append(
                    f"the result reached its limit of {self._limits.characters:,} characters"
                )
                break
            items.append(Record(raw.id, raw.link, fields))
            room -= size
            cut += longer
        if more := found.total - len(items):
            left_out.append(f"{more:,} of {found.total:,} records are not shown")
        if cut:
            left_out.append(f"{cut:,} texts are cut at {self._limits.text:,} characters")
        return Result(tuple(items), tuple(left_out), found.missing)

    def _clean_fields(self, fields: Mapping[str, object]) -> tuple[dict[str, object], int]:
        """Every text in the record, also inside lists and records, clean and then cut.
        And how many were cut."""
        cut = 0

        def go(value: object) -> object:
            nonlocal cut
            match value:
                case str():
                    text = self._clean(value)
                    cut += len(text) > self._limits.text
                    return text[: self._limits.text]
                case Mapping():
                    return {name: go(inner) for name, inner in value.items()}
                case list() | tuple():
                    return [go(inner) for inner in value]
            return value

        return {name: go(value) for name, value in fields.items()}, cut
