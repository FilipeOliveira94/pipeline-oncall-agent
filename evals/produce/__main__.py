"""Repeats the benchmark's failures on a throwaway stack of the platform.

``ready`` needs no stack. ``up`` starts one of its own and refuses beside another.
"""

import argparse
import sys
import warnings
from collections.abc import Sequence

from evals.catalogue import load_entry
from evals.produce.batch import names_the_task
from evals.produce.incident import Incidents, outcome
from evals.produce.stack import LandingObjects, Stack, StackError
from evals.produce.stream_lab import StreamLab
from evals.settings import follows, settings_of
from evals.split import MISSING, KeptAside, Places, real_places
from pipeline_oncall_agent.schema import FormatError, parse, read_text


def ready(places: Places) -> bool:
    """Whether the entries follow the settings contract, and name the task that fails.

    The kept-aside half gets one answer for all 12. An answer per id, or a reason,
    would say something about an entry.
    """
    all_ok = True
    for path in sorted(places.public.iterdir()):
        try:
            entry = load_entry(path)
            settings_of(entry)
            if not names_the_task(entry):
                wrong = "failing_task: is not the one that the check wants"
                raise FormatError(f"{entry.incident_id}: {wrong}")
            print(f"{path.stem}: ready")
        except ValueError as error:  # A FormatError, or a file with the wrong name.
            all_ok = False
            print(f"failed: {error}")
    if not places.private.is_dir():
        print(f"failed: {MISSING}")
        return False
    hidden_ok = _hidden_follow(places)
    print(f"the kept-aside half is ready: {'yes' if hidden_ok else 'no'}")
    return all_ok and hidden_ok


def _hidden_follow(places: Places) -> bool:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # A warning about a pattern would tell of it.
        try:
            text = read_text(places.kept_aside, "kept_aside.json")
            committed = parse(KeptAside, text, "kept_aside.json").hashes
            entries = [load_entry(path) for path in sorted(places.hidden.iterdir())]
            # A list, not a generator: a wrong first entry must not take less time.
            all_ready = all([follows(entry) and names_the_task(entry) for entry in entries])
            return all_ready and {entry.incident_id for entry in entries} == set(committed)
        except Exception:  # Whatever it is, it could say what an entry has.
            return False


def main(
    argv: Sequence[str] | None,
    places: Places,
    stack: Stack | None = None,
    incidents: Incidents | None = None,
) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.produce", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ready", help="whether the scripts can follow the entries")
    up = commands.add_parser("up", help="start a fresh throwaway stack")
    up.add_argument("--commit", default="origin/main", help="of the platform")
    commands.add_parser("down", help="remove the throwaway stack and its data")
    for action, what in (
        ("start", "make the failure of an incident"),
        ("check", "whether the failure is in place, and its run ended as the entry says"),
        ("undo", "put back what the start changed"),
    ):
        commands.add_parser(action, help=what).add_argument("incident")
    args = parser.parse_args(argv)
    if args.command == "ready":
        return 0 if ready(places) else 1
    stack = stack or Stack()
    incidents = incidents or Incidents(LandingObjects(stack), places, lab=StreamLab(stack))
    if args.command in ("start", "check", "undo"):
        ok, line = outcome(incidents, args.command, args.incident)
        print(line)
        return 0 if ok else 1
    try:
        if args.command == "up":
            done = f"up, on the platform's commit {stack.up(args.commit)}"
        else:
            stack.down()
            done = "down, and its data is gone"
        incidents.forget()  # What was saved is of a stack that is gone.
        print(done)
    except StackError as error:
        print(f"failed: {error}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(None, real_places()))
