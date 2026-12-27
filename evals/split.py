"""Draws the kept-aside half of the benchmark, checks it and corrects it, unseen.

``python -m evals.split draw|check|amend``. Nothing here prints what an incident
is: only ids, "ok" and reasons that must give nothing away. The kept-aside
entries, both random seeds and the salt are in ``PRIVATE``, which no agent reads.
"""

import argparse
import datetime as dt
import hashlib
import json
import random
import re
import secrets
import shutil
import sys
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field, StringConstraints

from evals.catalogue import HEALTHY, Entry, hard, is_a_half, load_entry
from pipeline_oncall_agent.schema import IncidentId, Strict, Text, parse, read_text

HARD_ASIDE = 4
Sha256 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Hashes = Annotated[dict[IncidentId, Sha256], Field(min_length=12, max_length=12)]


class SplitError(RuntimeError):
    """Safe to print: names an id at most."""


class Correction(Strict):
    date: dt.date
    reason: Text
    hashes_before: Hashes


class KeptAside(Strict):
    """``evals/kept_aside.json``: SHA-256 of the salt followed by the entry's file."""

    hashes: Hashes
    corrections: tuple[Correction, ...]


class Secret(Strict):
    split_seed: Text
    salt: Sha256


@dataclass(frozen=True, slots=True)
class Places:
    public: Path = Path("evals/incidents")
    kept_aside: Path = Path("evals/kept_aside.json")
    private: Path = Path.home() / ".local/share/pipeline-oncall-agent/heldout"

    @property
    def hidden(self) -> Path:
        return self.private / "incidents"

    @property
    def secret(self) -> Path:
        return self.private / "secret.json"


def split(
    development: Sequence[Mapping[str, Any]], aside: Sequence[Mapping[str, Any]], split_seed: str
) -> tuple[list[Entry], list[Entry]]:
    """Both lists hold all 24 scenarios, each with the settings for its own half."""
    rng = random.Random(split_seed)  # noqa: S311 - has to be repeatable; the seed is secret
    by_kind: defaultdict[str, list[int]] = defaultdict(list)
    for position, scenario in enumerate(development):
        by_kind[scenario["kind"]].append(position)
    ids = [f"INC-{number:04x}" for number in rng.sample(range(0x1000, 0x10000), 24)]
    for _ in range(10_000):
        chosen = {
            position
            for kind, positions in sorted(by_kind.items())
            for position in rng.sample(positions, 2 if kind == HEALTHY else 1)
        }
        halves = [
            [
                Entry.model_validate_json(json.dumps({**scenario, "incident_id": ids[position]}))
                for position, scenario in enumerate(scenarios)
                if (position in chosen) == is_aside
            ]
            for scenarios, is_aside in ((development, False), (aside, True))
        ]
        if hard(halves[1]) == HARD_ASIDE:
            return halves[0], halves[1]
    raise SplitError("no split has the wanted number of hard incidents")


def draw(places: Places, prepared: Path, keep: Sequence[Path] = ()) -> None:
    """Once. ``keep``: what else is published with the final run."""
    if places.private.exists() or places.kept_aside.exists() or places.public.exists():
        raise SplitError("there is a split already; nothing was changed")
    scenarios = json.loads(prepared.read_text())
    split_seed = secrets.token_hex(16)
    public, hidden = split(scenarios["development"], scenarios["kept_aside"], split_seed)
    if not (is_a_half(public) and is_a_half(hidden)):
        raise SplitError("the scenarios do not make two valid halves; nothing was changed")
    try:
        places.private.mkdir(parents=True, mode=0o700)
        places.hidden.mkdir(mode=0o700)
        for file in (prepared, *keep):
            shutil.copyfile(file, places.private / file.name)
        for entry in hidden:
            _write_entry(places.hidden, entry)
        _write(places.secret, Secret(split_seed=split_seed, salt=secrets.token_hex(32)))
        for path in places.private.rglob("*"):
            path.chmod(0o700 if path.is_dir() else 0o600)
        places.public.mkdir(parents=True)
        for entry in public:
            _write_entry(places.public, entry)
        _write(places.kept_aside, KeptAside(hashes=_hashes(places), corrections=()))
    except BaseException:
        # None of these existed before. Half a split would block the next draw.
        shutil.rmtree(places.private, ignore_errors=True)
        shutil.rmtree(places.public, ignore_errors=True)
        places.kept_aside.unlink(missing_ok=True)
        raise


def check(places: Places) -> tuple[dict[str, bool], dict[str, bool]]:
    """Per kept-aside id whether its file is unchanged, and what holds for the whole."""
    committed = _kept_aside(places).hashes
    now = _hashes(places)
    unchanged = {id_: now.get(id_) == sha for id_, sha in sorted(committed.items())}
    public, hidden = (_entries(folder) for folder in (places.public, places.hidden))
    ids = {entry.incident_id for entry in public or ()}
    return unchanged, {
        "no other file is in the private folder": set(now) == set(committed),
        "the 12 development entries are a valid half": public is not None and is_a_half(public),
        "the 12 kept-aside entries are a valid half": hidden is not None and is_a_half(hidden),
        "no id is in both halves": not ids & set(committed),
        "the halves have different simulator seeds": bool(public and hidden)
        and public[0].settings.seed != hidden[0].settings.seed,
        f"{HARD_ASIDE} hard failures were kept aside": hidden is not None
        and hard(hidden) == HARD_ASIDE,
    }


def amend(places: Places, which: int | str, changes: Mapping[str, Any], reason: str) -> None:
    """Set fields of one entry, in either half, without showing it.

    ``which`` is a scenario number or an id. ``facts.2`` sets the second fact, and
    ``settings.parameters.table`` one setting. In a new value, ``{export_date}`` and
    ``{table}``, or another parameter, stand for the entry's own, which nobody knows.
    Every hash changes, so the new ones do not show which entry did.
    """
    if not reason.strip():
        raise SplitError("a correction needs a reason")
    # Trying seeds until one is accepted would find the hidden one.
    if {"incident_id", "scenario", "kind", "settings", "settings.seed"} & set(changes):
        raise SplitError("id, scenario, kind and seed cannot be corrected")
    before = _kept_aside(places)
    if _hashes(places) != before.hashes:
        raise SplitError("the kept-aside files are not the committed ones; nothing was changed")
    halves = {folder: _entries(folder) for folder in (places.public, places.hidden)}
    if None in halves.values():
        raise SplitError("a file does not follow the schema; nothing was changed")
    found = [
        (folder, half, entry)
        for folder, half in halves.items()
        for entry in half
        if which in (entry.scenario, entry.incident_id)
    ]
    if not found:
        raise SplitError("there is no such entry")
    folder, half, entry = found[0]
    corrected = _corrected(entry, changes)
    after = [corrected if other is entry else other for other in half]
    if not is_a_half(after) or hard(after) != hard(half):
        raise SplitError("the correction breaks the rules of the split; nothing was changed")
    changed = (folder / f"{entry.incident_id}.json", places.secret, places.kept_aside)
    contents = [path.read_bytes() for path in changed]
    old = places.private / f"before-{len(before.corrections) + 1}"
    secret = parse(Secret, read_text(places.secret, "secret.json"), "secret.json")
    correction = Correction(
        date=dt.datetime.now(dt.UTC).date(), reason=reason, hashes_before=before.hashes
    )
    old.mkdir(mode=0o700)
    try:
        shutil.copytree(places.hidden, old / "incidents")
        shutil.copy2(places.secret, old)
        _write_entry(folder, corrected)
        _write(places.secret, secret.model_copy(update={"salt": secrets.token_hex(32)}))
        _write(
            places.kept_aside,
            KeptAside(hashes=_hashes(places), corrections=(*before.corrections, correction)),
        )
    except BaseException:
        for path, content in zip(changed, contents, strict=True):
            path.write_bytes(content)
        shutil.rmtree(old, ignore_errors=True)
        raise


def _corrected(entry: Entry, changes: Mapping[str, Any]) -> Entry:
    data = entry.model_dump(mode="json")
    settings = data["settings"]
    own = {"export_date": settings["export_date"], **settings["parameters"]}
    text = json.dumps(changes)
    for name, value in own.items():
        text = text.replace(f"{{{name}}}", json.dumps(str(value))[1:-1])
    if re.search(r"\{[a-z_]+\}", text):
        raise SplitError("the correction stands for a parameter that the entry does not have")
    for name, value in json.loads(text).items():
        first, *rest = name.split(".")
        match first, rest:
            case "facts", [number] if number in map(str, range(1, len(data["facts"]) + 1)):
                data["facts"][int(number) - 1] = value
            case "settings", ["parameters", parameter] if parameter in settings["parameters"]:
                settings["parameters"][parameter] = value
            case "settings", [field] if field in settings:
                settings[field] = value
            case field, [] if field in data:
                data[field] = value
            case _:
                raise SplitError("the correction names a field or fact that is not there")
    try:
        return Entry.model_validate_json(json.dumps(data))
    except ValueError:
        pass
    raise SplitError("the corrected entry is not valid; nothing was changed")


def _kept_aside(places: Places) -> KeptAside:
    return parse(KeptAside, read_text(places.kept_aside, "kept_aside.json"), "kept_aside.json")


def _hashes(places: Places) -> dict[str, str]:
    secret = parse(Secret, read_text(places.secret, "secret.json"), "secret.json")
    salt = bytes.fromhex(secret.salt)
    return {
        path.stem: hashlib.sha256(salt + path.read_bytes()).hexdigest()
        for path in sorted(places.hidden.iterdir())
    }


def _entries(folder: Path) -> list[Entry] | None:
    """None when a file is not valid. The error would say what the entry has."""
    try:
        return [load_entry(path) for path in sorted(folder.iterdir())]
    except (ValueError, OSError):
        return None


def _write_entry(folder: Path, entry: Entry) -> None:
    _write(folder / f"{entry.incident_id}.json", entry)


def _write(path: Path, content: Strict) -> None:
    path.write_text(content.model_dump_json(indent=2) + "\n")


def main(argv: Sequence[str] | None = None, places: Places | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.split", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    drawing = commands.add_parser("draw", help="once: split the prepared scenarios")
    drawing.add_argument("prepared", type=Path)
    drawing.add_argument("--keep", type=Path, action="append", default=[])
    commands.add_parser("check", help="whether the kept-aside files are the committed ones")
    amending = commands.add_parser("amend", help="correct an entry without showing it")
    which = amending.add_mutually_exclusive_group(required=True)
    which.add_argument("--scenario", type=int)
    which.add_argument("--incident")
    amending.add_argument("--set", type=Path, required=True, help="JSON: field to new value")
    amending.add_argument(
        "--reason", required=True, help="published: must not name a scenario, cause or object"
    )
    args = parser.parse_args(argv)
    places = places or Places()
    try:
        if args.command == "draw":
            draw(places, args.prepared, args.keep)
            print("drawn: 12 development and 12 kept-aside incidents")
        elif args.command == "amend":
            changes = json.loads(args.set.read_text())
            amend(places, args.scenario or args.incident, changes, args.reason)
            print("corrected, and all 12 hashes are new")
        else:
            unchanged, whole = check(places)
            for incident_id, ok in unchanged.items():
                print(f"{incident_id}: {'hash ok' if ok else 'CHANGED OR MISSING'}")
            for what, ok in whole.items():
                print(f"{'yes' if ok else 'NO '}  {what}")
            return 0 if all((*unchanged.values(), *whole.values())) else 1
    except SplitError as error:
        print(f"failed: {error}")
        return 1
    except Exception as error:  # Its message could hold what an entry says.
        print(f"failed: {type(error).__name__}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
