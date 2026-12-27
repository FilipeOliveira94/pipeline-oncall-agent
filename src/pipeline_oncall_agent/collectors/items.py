"""What the collectors hand out, and how much of it at most."""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Limits:
    """Of one result. The recorder (POA-14) passes higher ones to get whole records."""

    records: int = 50
    # About 6,000 tokens. The ids count, the links do not: they are for people.
    characters: int = 20_000
    text: int = 1_000


@dataclass(frozen=True, slots=True)
class Record:
    id: str
    link: str
    fields: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Result:
    items: tuple[Record, ...]
    left_out: tuple[str, ...]
    # Why there is nothing. Nothing found is not the same as nothing wrong.
    missing: str | None = None


@dataclass(frozen=True, slots=True)
class LogLine:
    id: str
    link: str
    time: str | None
    text: str
    # The text goes on in the log.
    cut: bool = False


@dataclass(frozen=True, slots=True)
class LogResult:
    """Parts of a log, each line once and in the order of the log."""

    lines: tuple[LogLine, ...]
    # The lines that report a failure in the platform's own form, taken apart.
    failures: tuple[Record, ...]
    # Ids of lines above.
    first_error: str | None
    matches: tuple[str, ...]
    left_out: tuple[str, ...]
    missing: str | None = None
