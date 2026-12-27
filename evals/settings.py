"""The settings contract: which parameters the entry of each failure has, and their form.

Written from the public entries, the public list of scenarios and the platform's code.
It covers all 20 failures alike, and says nothing about which ones are kept aside.
An entry has every setting of its scenario and no other. Healthy runs are not in it.
"""

import datetime as dt
import json
import re
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, model_validator

from evals.catalogue import Entry, TaskName
from pipeline_oncall_agent.schema import FormatError, Strict, TableName, parse

LOOKBACK_DAYS = 7  # The landing looks for corrections of this many earlier days.

# Settings end up in file headers, tables and logs, which the agent reads.
# The platform's own planted_on, planted_month, lots_planted and seedlings_planted are
# about trees.
TELLING = re.compile(
    r"(?<!(?<![a-z])lots_)(?<!(?<![a-z])seedlings_)planted(?!_(on|month)(?![a-z]))"
    r"|(?<!de)fault|inject|drill|scenario|defect|simulat|sabotag|chaos|benchmark"
    r"|kept.?aside|held.?out"
    r"|(?<![a-z])(inc[-_]?[0-9a-f]{4}|(poa|odp)[-_]?[0-9])",
    re.IGNORECASE,
)

# One word: a table without its schema and source, a column, a dbt model or a Gold schema.
Word = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$", max_length=63)]
Source = Literal["bioguardia_ops", "bioguardia_finance"]
Hours = Annotated[int, Field(ge=1, le=24 * 14)]
Rows = Annotated[int, Field(ge=1)]
ContractType = Annotated[
    str,
    StringConstraints(
        pattern=r"^(boolean|date|integer|json|number|string|timestamp|decimal\([0-9]+,[0-9]+\))$"
    ),
]


class File(Strict):
    table: Word


class ReferredFile(File):
    table: Literal["species", "zones"]  # The ones that other tables refer to.


class LateDrop(Strict):
    source: Source
    hours_past_the_deadline: Hours


class CorrectedDrop(Strict):
    corrected_date: dt.date  # 1 to 7 days before the export date.
    table: Word


class ExtraColumn(CorrectedDrop):
    extra_column: Word


class FewerRecords(CorrectedDrop):
    records_missing: Rows


class TypeChange(Strict):
    table: Word
    column: Word
    new_type: ContractType
    schema_: Annotated[Word, Field(alias="schema")]
    model: Word
    model_column: Word | None = None  # Only when the mart has another name for it.


class LandingOutage(Strict):
    source: Source


class Outage(Strict):
    hours_down: Hours


class OutOfMemory(Outage):
    heap_mb: Annotated[int, Field(ge=64, le=2048)]


class FullVolume(Strict):
    task: TaskName
    full: Literal["work volume"]


class Rotation(Strict):
    rotated_after_task: TaskName


class ModelChange(Strict):
    schema_: Annotated[Word, Field(alias="schema")]
    model: Word
    source_table: Word
    change: str  # <old text> => <new text>
    good_builds_before: Annotated[int, Field(ge=1)]

    @model_validator(mode="after")
    def _replaces_one_text(self) -> "ModelChange":
        old, *new = self.change.split(" => ")
        if len(new) != 1 or not old.strip() or not new[0].strip() or old == new[0]:
            raise ValueError("change: is not <old text> => <new text>")
        return self


class OpenCheck(Strict):
    table: Word
    # Another source and a mart of it that the open check holds back too: both or neither.
    other_source: Word | None = None
    other_mart: TableName | None = None

    @model_validator(mode="after")
    def _names_both(self) -> "OpenCheck":
        if (self.other_source is None) != (self.other_mart is None):
            raise ValueError("other_source and other_mart: only one of them is there")
        return self


class BronzeCheck(OpenCheck):
    layer: Literal["bronze"]
    rows_removed: Rows


class SilverCheck(OpenCheck):
    layer: Literal["silver"]
    rows_repeated: Rows


class Stop(Strict):
    stopped_hours: Hours
    signal: Literal["SIGTERM", "SIGKILL"]


class LongStop(Strict):
    stopped_hours: Hours
    retention_hours: Hours

    @model_validator(mode="after")
    def _outlasts_the_retention(self) -> "LongStop":
        if self.stopped_hours <= self.retention_hours:
            raise ValueError("stopped_hours: is not longer than retention_hours")
        return self


CONTRACT: dict[int, type[Strict]] = {
    1: File,
    2: File,
    3: LateDrop,
    4: LateDrop,
    5: ExtraColumn,
    6: TypeChange,
    7: FewerRecords,
    8: ReferredFile,
    9: LandingOutage,
    10: Outage,
    11: OutOfMemory,
    12: FullVolume,
    13: Outage,
    14: Rotation,
    15: ModelChange,
    16: ModelChange,
    17: BronzeCheck,
    18: SilverCheck,
    19: Stop,
    20: LongStop,
}


def settings_of(entry: Entry) -> Strict | None:
    """The settings, checked. None for a healthy run. An error never shows a value."""
    contract = CONTRACT.get(entry.scenario)
    if contract is None:
        return None
    where = f"{entry.incident_id}: settings"
    parameters = entry.settings.parameters
    found = parse(contract, json.dumps(parameters), where)
    day = entry.settings.export_date
    if day is None:
        raise FormatError(f"{where}: export_date: is missing")
    if isinstance(found, CorrectedDrop):
        if not 1 <= (day - found.corrected_date).days <= LOOKBACK_DAYS:
            raise FormatError(f"{where}: corrected_date: is not 1 to 7 days before export_date")
    for name, value in parameters.items():
        if isinstance(value, str) and TELLING.search(value):
            raise FormatError(f"{where}: {name}: has a word that tells what was done")
    return found


def follows(entry: Entry) -> bool:
    try:
        settings_of(entry)
    except FormatError:
        return False
    return True
