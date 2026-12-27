"""Statements in a text of the platform. They are not evidence, and can hold row values."""

import re

_TABLE = r'[\w."]+'
_STATEMENT = re.compile(
    r"\bselect\s+(?:distinct\b|\*|[\w.\"]+\s*(?:,|\(|\bas\b|\bfrom\b)).{0,5000}?\bfrom\b"
    rf"|\bwith\s+{_TABLE}\s+as\s*\("
    rf"|\binsert\s+into\s+{_TABLE}\s*(?:\(|select\b|values\b|with\b)"
    rf"|\bmerge\s+into\s+{_TABLE}\s+(?:\w+\s+)?(?:as\b|using\b)"
    rf"|\bcreate\s+(?:or\s+replace\s+)?(?:temporary\s+)?(?:table|view)\s+(?:if\s+not\s+exists\s+)?"
    rf"{_TABLE}\s*(?:\(|as\b)"
    rf"|\bdelete\s+from\s+{_TABLE}(?:\s+where\b|\s*;|\s*$)"
    rf"|\bupdate\s+{_TABLE}\s+set\s+{_TABLE}\s*=",
    re.IGNORECASE | re.DOTALL,
)


def without_sql(text: str) -> str:
    """The text up to its first statement. Where a statement ends cannot be told."""
    found = _STATEMENT.search(text)
    return f"{text[: found.start()]}[SQL not shown]" if found else text
