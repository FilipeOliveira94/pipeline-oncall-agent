"""Statements in a text of the platform. They are not evidence, and can hold row values."""

import re

NOT_SHOWN = "[SQL not shown]"
_TABLE = r'[\w."]+'
# Words of a sentence, such as "cannot select a run from the list", stay when no table is named.
_COLUMN = rf"(?:distinct\b|case\b|\*|'|\(|{_TABLE}\s*(?:[,(|+*/%]|::|-[\s>-]|\bas\b|(?=\bfrom\b)))"
_STATEMENT = re.compile(
    rf"\bselect\s+(?:{_COLUMN}.{{0,5000}}?\bfrom\b|.{{1,5000}}?\bfrom\s+\"?\w+\"?\.\"?\w)"
    rf"|\bwith\s+{_TABLE}\s+(?:\([^)]*\)\s*)?as\s*\("
    rf"|\binsert\s+into\s+{_TABLE}\s*(?:\(|select\b|values\b|with\b)"
    rf"|\bmerge\s+into\s+{_TABLE}\s+(?:\w+\s+)?(?:as\b|using\b)"
    rf"|\bcreate\s+(?:or\s+replace\s+)?(?:temporary\s+)?(?:table|view)\s+(?:if\s+not\s+exists\s+)?"
    rf"{_TABLE}\s*(?:\(|as\b)"
    rf"|\bdelete\s+from\s+{_TABLE}(?:\s+(?:(?:as\s+)?\w+\s+)?where\b|\s*;|\s*$)"
    rf"|\bupdate\s+{_TABLE}\s+(?:(?:as\s+)?\w+\s+)?set\s+{_TABLE}\s*=",
    re.IGNORECASE | re.DOTALL,
)


def without_sql(text: str) -> str:
    """The text up to its first statement. Where a statement ends cannot be told."""
    found = _STATEMENT.search(text)
    return f"{text[: found.start()]}{NOT_SHOWN}" if found else text
