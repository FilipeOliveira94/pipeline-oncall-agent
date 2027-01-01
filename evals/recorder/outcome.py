"""How a recording ended, and what may be printed of it."""

import re

SAVED, RETIRED = "saved", "retired"
# For a kept-aside id nothing but these may be printed (Filipe, 2027-01-01). "not made" covers the
# stack and the failure together: apart, the second would say that the id is not a healthy run.
_RESULT = re.compile(
    r"saved|retired|not made|evidence not read|fact [1-9]\d* found nothing|check [12] failed"
)


class NotRecorded(Exception):
    """Nothing was saved. ``why`` names a place and a kind, never a value, and still is only for
    an incident that everybody may see."""

    def __init__(self, result: str, *why: str) -> None:
        super().__init__(result)
        self.result, self.why = result, why


def line(incident_id: str, result: str, why: tuple[str, ...] = (), *, kept_aside: bool) -> str:
    """``kept_aside`` has no default: a caller that forgot it would print a reason."""
    if not _RESULT.fullmatch(result):
        raise ValueError("this result is not one of those that may be printed")
    if kept_aside or not why:
        return f"{incident_id}: {result}"
    return f"{incident_id}: {result}: {'; '.join(why)}"
