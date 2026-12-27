"""Repeats the benchmark's failures on a throwaway stack.

``python -m evals.produce ready`` needs no stack.
"""

import argparse
import sys
import warnings
from collections.abc import Sequence

from evals.catalogue import load_entry
from evals.settings import follows, settings_of
from evals.split import KeptAside, Places
from pipeline_oncall_agent.schema import parse, read_text


def ready(places: Places) -> bool:
    """Whether the entries follow the settings contract.

    The kept-aside half gets one answer for all 12. An answer per id, or a reason,
    would say something about an entry.
    """
    all_ok = True
    for path in sorted(places.public.iterdir()):
        try:
            settings_of(load_entry(path))
            print(f"{path.stem}: settings ok")
        except ValueError as error:  # A FormatError, or a file with the wrong name.
            all_ok = False
            print(f"failed: {error}")
    hidden_ok = _hidden_follow(places)
    print(f"the kept-aside half follows the settings contract: {'yes' if hidden_ok else 'no'}")
    return all_ok and hidden_ok


def _hidden_follow(places: Places) -> bool:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # A warning about a pattern would tell of it.
        try:
            text = read_text(places.kept_aside, "kept_aside.json")
            committed = parse(KeptAside, text, "kept_aside.json").hashes
            entries = [load_entry(path) for path in sorted(places.hidden.iterdir())]
            # A list, not a generator: a wrong first entry must not take less time.
            all_follow = all([*map(follows, entries)])
            return all_follow and {entry.incident_id for entry in entries} == set(committed)
        except Exception:  # Whatever it is, it could say what an entry has.
            return False


def main(argv: Sequence[str] | None = None, places: Places | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.produce", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ready", help="whether the entries follow the settings contract")
    parser.parse_args(argv)
    return 0 if ready(places or Places()) else 1


if __name__ == "__main__":
    sys.exit(main())
