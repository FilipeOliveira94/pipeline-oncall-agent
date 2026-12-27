"""Which windows of time have nothing."""

import datetime as dt
from collections.abc import Iterable

type Window = tuple[dt.datetime, dt.datetime]


def gaps(windows: Iterable[Window], until: dt.datetime) -> dict[Window, dict[str, object]]:
    """The windows before a gap, each with the gap.

    The last gap goes up to ``until``, and counts only windows that have ended by then.
    """
    ordered = sorted(set(windows))
    nexts = [*(start for start, _ in ordered[1:]), until]
    found: dict[Window, dict[str, object]] = {}
    covered = dt.datetime.min.replace(tzinfo=dt.UTC)
    for (start, end), following in zip(ordered, nexts, strict=True):
        covered = max(covered, end)  # A longer window can cover the ones after it.
        length = end - start
        missing = (following - covered) // length if length > dt.timedelta(0) else 0
        if missing > 0:
            to = covered + missing * length
            found[start, end] = {"from": _text(covered), "to": _text(to), "windows": missing}
    return found


def _text(time: dt.datetime) -> str:
    return time.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
