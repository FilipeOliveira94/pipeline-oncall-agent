"""Which windows of time have nothing."""

import datetime as dt
from collections.abc import Iterable

type Window = tuple[dt.datetime, dt.datetime]


def gaps(windows: Iterable[Window], until: dt.datetime) -> dict[Window, dict[str, object]]:
    """The windows before a gap, each with the gap. All windows are of the same length.

    The last gap goes up to ``until``, and counts only windows that have ended by then.
    """
    ordered = sorted(set(windows))
    nexts = [*(start for start, _ in ordered[1:]), until]
    found: dict[Window, dict[str, object]] = {}
    for (start, end), following in zip(ordered, nexts, strict=True):
        length = end - start
        missing = (following - end) // length if length > dt.timedelta(0) else 0
        if missing > 0:
            found[start, end] = {
                "from": _text(end),
                "to": _text(end + missing * length),
                "windows": missing,
            }
    return found


def _text(time: dt.datetime) -> str:
    return time.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
