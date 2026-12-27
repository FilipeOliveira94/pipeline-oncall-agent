"""What every schema of this project shares: strict models and errors without values."""

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, StringConstraints, ValidationError

_INCIDENT_ID = r"INC-[0-9a-f]{4}"

IncidentId = Annotated[str, StringConstraints(pattern=rf"^{_INCIDENT_ID}$")]
# One word: a sentence, an SQL statement or a log line does not pass as a name.
Name = Annotated[str, StringConstraints(pattern=r"^\S+$", max_length=300)]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
# As in Trino: silver.bioguardia_ops__incidents
TableName = Annotated[str, StringConstraints(pattern=r"^[a-z0-9_]+\.[a-z0-9_]+$")]
# <source>:<key>. In a recording, the file and the line: step_runs:3, logs/silver-1:412
EvidenceId = Annotated[
    str, StringConstraints(pattern=r"^[a-z_]+(/[A-Za-z0-9._-]+)?:\S+$", max_length=500)
]


class FormatError(ValueError):
    """A file does not follow its schema. Names the file, line and field, never the value."""


class Strict(BaseModel):
    """No unknown field, no conversion between types, no value in an error."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        allow_inf_nan=False,
        hide_input_in_errors=True,
    )


def shown(name: str) -> str:
    """A field or file name from the input, unless it could be a value."""
    known = re.fullmatch(r"[a-z_]{1,40}(_sha256|\.[a-z]{1,5})?", name)
    return name if known else "<unknown name>"


def _problem(error: Mapping[str, Any]) -> str:
    message = error["msg"]
    # A name can be a key of the input, as in a dictionary or an unknown field.
    place = [str(part) if isinstance(part, int) else shown(part) for part in error["loc"]]
    if error["type"] == "union_tag_invalid":  # Its message repeats the value.
        message = "Input is not one of the known kinds"
    return ": ".join([".".join(place), message]) if place else message


def _repeated_key(data: str) -> str | None:
    """JSON keeps the last of two equal keys, so the first would go unchecked."""
    repeated: list[str] = []

    def collect(pairs: list[tuple[str, Any]]) -> None:
        keys = [key for key, _ in pairs]
        repeated.extend(key for key in keys if keys.count(key) > 1)

    try:
        json.loads(data, object_pairs_hook=collect)
    except (ValueError, RecursionError):
        return None  # Not JSON: the schema reports it.
    return repeated[0] if repeated else None


def parse[M: Strict](model: type[M], data: str, where: str) -> M:
    """Read one JSON object. ``where`` is the file, and the line when there are several."""
    if (key := _repeated_key(data)) is not None:
        raise FormatError(f"{where}: {shown(key)}: is there twice")
    try:
        return model.model_validate_json(data)
    except ValidationError as error:
        problems = [
            _problem(e)
            for e in error.errors(include_input=False, include_context=False, include_url=False)
        ]
    # Outside the except block: the original error, which knows the values, is not chained.
    raise FormatError(f"{where}: {'; '.join(problems)}")


def check_incident_id(incident_id: str) -> None:
    if not re.fullmatch(_INCIDENT_ID, incident_id):
        raise FormatError("incident id: must be INC- and four hexadecimal digits")


def check_folder(folder: Path, where: str) -> None:
    if folder.is_symlink():
        raise FormatError(f"{where}: is a link")
    if not folder.is_dir():
        raise FormatError(f"{where}: is missing")


def read_text(path: Path, where: str) -> str:
    """Read a regular file. A link is refused: it can point outside the incident."""
    if path.is_symlink():
        raise FormatError(f"{where}: is a link")
    if not path.is_file():
        raise FormatError(f"{where}: is missing")
    try:
        return path.read_bytes().decode("utf-8")
    except UnicodeDecodeError:
        pass
    raise FormatError(f"{where}: is not UTF-8")


def lines_of(text: str) -> list[str]:
    """Lines as an editor numbers them. ``splitlines`` also breaks at other characters."""
    lines = text.split("\n")
    return lines[:-1] if lines[-1] == "" else lines
