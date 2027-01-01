"""Records the benchmark's incidents.

``questions`` needs no stack: it says whether each question can be asked as it is written.
"""

import argparse
import re
import sys
import warnings
from collections.abc import Sequence

from evals.catalogue import Entry, load_entry
from evals.settings import TELLING
from evals.split import MISSING, KeptAside, Places, real_places
from pipeline_oncall_agent.collectors.redact import redact
from pipeline_oncall_agent.schema import parse, read_text

_IN_THE_STREAM = {10, 13, 19, 20}
_MONTH = (
    r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?"
    r"|sept?(?:ember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\b\.?"
)
# A new day of an entry replaces its date only where it stands as 2026-12-19.
_DATE_IN_WORDS = re.compile(
    rf"\b\d{{1,2}}(?:st|nd|rd|th)?[\s-]+(?:of\s+)?{_MONTH}"
    rf"|\b{_MONTH}[\s-]+(?:the\s+)?\d{{1,2}}(?:st|nd|rd|th)?\b"
    r"|\b\d{1,2}/\d{1,2}(?:/\d{2,4})?\b|\b\d{1,2}[.-]\d{1,2}[.-]\d{2,4}\b"
    r"|\b20\d\d([./]?)\d\d\1\d\d\b"
    r"|\b(?:since|on|from|until|before|after|by|of)\s+the\s+\d{1,2}(?:st|nd|rd|th)\b",
    re.IGNORECASE,
)


def day_moves(entry: Entry) -> bool:
    """The stream runs on the real clock, and the other source that an open check holds back
    always fetches today. So these may not keep the day that the entry has."""
    return entry.scenario in _IN_THE_STREAM or "other_source" in entry.settings.parameters


def problem(entry: Entry) -> str | None:
    """Why the recording of this entry would be refused, or its question changed."""
    texts = [entry.question, *(fact.fact for fact in entry.facts)]
    if redact(entry.question) != entry.question:
        return "the redaction changes the question"
    if any(redact(text) != text for text in texts):
        return "the redaction changes a fact"
    if day_moves(entry) and any(_DATE_IN_WORDS.search(text) for text in texts):
        return "the day of this one can move, and its question or a fact has it in words"
    if any(TELLING.search(text) for text in texts):
        return "the question or a fact has a word that tells what was done"
    return None


def questions(places: Places) -> bool:
    """A line for each public id, and one yes or no for the whole kept-aside half."""
    all_ok = True
    for path in sorted(places.public.iterdir()):
        try:
            found = problem(load_entry(path))
            print(f"{path.stem}: {found or 'question ok'}")
        except ValueError as error:
            found = str(error)
            print(f"failed: {error}")
        all_ok &= found is None
    if not places.private.is_dir():
        print(f"failed: {MISSING}")
        return False
    hidden_ok = _hidden_ok(places)
    print(f"the questions of the kept-aside half are ok: {'yes' if hidden_ok else 'no'}")
    return all_ok and hidden_ok


def _hidden_ok(places: Places) -> bool:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # A warning about a pattern would tell of it.
        try:
            text = read_text(places.kept_aside, "kept_aside.json")
            committed = parse(KeptAside, text, "kept_aside.json").hashes
            entries = [load_entry(path) for path in sorted(places.hidden.iterdir())]
            # All of them, whatever the first one has: the time may not tell which.
            found = [problem(entry) for entry in entries]
            return not any(found) and {one.incident_id for one in entries} == set(committed)
        except Exception:  # Whatever it is, it could say what an entry has.
            return False


def main(argv: Sequence[str] | None, places: Places) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.recorder", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("questions", help="whether each question can be asked as it is")
    parser.parse_args(argv)
    return 0 if questions(places) else 1


if __name__ == "__main__":
    sys.exit(main(None, real_places()))
