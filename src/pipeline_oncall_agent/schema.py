"""What every schema of this project shares: strict models and errors without values."""

import re
from pathlib import Path
from typing import Annotated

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


def parse[M: Strict](model: type[M], data: str | bytes, where: str) -> M:
    """Read one JSON object. ``where`` is the file, and the line when there are several."""
    try:
        return model.model_validate_json(data)
    except ValidationError as error:
        problems = [
            ": ".join([*filter(None, [".".join(map(str, e["loc"]))]), e["msg"]])
            for e in error.errors(include_input=False, include_context=False, include_url=False)
        ]
    # Outside the except block: the original error, which knows the values, is not chained.
    raise FormatError(f"{where}: {'; '.join(problems)}")


def check_incident_id(incident_id: str) -> None:
    if not re.fullmatch(_INCIDENT_ID, incident_id):
        raise FormatError("incident id: must be INC- and four hexadecimal digits")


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
