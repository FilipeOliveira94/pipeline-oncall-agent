"""Where each setting of an entry comes from, when all entries get the contract's form.

The rules are a JSON file that is not public: its names and values are ones that the
settings could have had. They treat all 20 failures alike, because nobody may know which
ones are kept aside. Whoever calls this must not show its errors.
"""

import json
import secrets
from collections import defaultdict
from typing import Annotated, Literal

from pydantic import Field, model_validator

from evals.catalogue import Entry
from evals.settings import CONTRACT, ModelChange, follows
from pipeline_oncall_agent.schema import Strict

Value = str | int
# How long or how big something was. No answer depends on them.
DRAWN = {
    "hours_past_the_deadline",
    "hours_down",
    "heap_mb",
    "good_builds_before",
    "stopped_hours",
    "retention_hours",
}
# The answer may depend on these, or they are optional: the entry has them, or nobody has.
ONLY_OWN = {
    "corrected_date",
    "records_missing",
    "rows_removed",
    "rows_repeated",
    "change",
    "model_column",
    "other_source",
    "other_mart",
}


class Own(Strict):
    """A setting that the entry has: all of it or a part, as it is or translated."""

    own: str
    part: Literal[0, 1] | None = None  # Of <schema>.<table>
    values: dict[str, Value] | None = None

    def of(self, value: Value) -> Value:
        if self.part is not None:
            first, second = str(value).split(".")
            value = (first, second)[self.part]
        return value if self.values is None else self.values[str(value)]


class Fixed(Strict):
    fixed: Value


class Between(Strict):
    """A random whole number. Every one in the range must fit every text of the entry."""

    between: tuple[int, int]

    @model_validator(mode="after")
    def _is_a_range(self) -> "Between":
        if self.between[0] > self.between[1]:
            raise ValueError("between: ends before it starts")
        return self


class Rule(Strict):
    # Per setting of the contract, the sources in order. The first one that is there counts.
    settings: dict[str, Annotated[tuple[Own | Fixed | Between, ...], Field(min_length=1)]]
    drop: tuple[str, ...] = ()  # Settings that the contract does not have.

    @model_validator(mode="after")
    def _starts_with_what_the_entry_has(self) -> "Rule":
        for name, (first, *others) in self.settings.items():
            kinds = {type(source) for source in others}
            if (
                not isinstance(first, Own)
                or (Between in kinds and name not in DRAWN)
                or (Fixed in kinds and name in ONLY_OWN)
            ):
                raise ValueError("settings: a source is not allowed for this setting")
        ranges = {
            name: source.between
            for name, sources in self.settings.items()
            for source in sources
            if isinstance(source, Between)
        }
        if {"stopped_hours", "retention_hours"} <= ranges.keys():
            # The contract wants the first to be longer, so no draw may give another order.
            if ranges["stopped_hours"][0] <= ranges["retention_hours"][1]:
                raise ValueError("settings: the ranges of stopped and retention hours overlap")
        return self


class Rules(Strict):
    scenarios: dict[int, Rule]
    # Per dbt model, the SQL change in words and as <old text> => <new text>.
    changes: dict[str, dict[str, str]]


def rewritten(entry: Entry, rules: Rules) -> Entry:
    """The entry with the settings that the rules give. A healthy run stays as it is."""
    if entry.scenario not in CONTRACT:
        return entry
    rule = rules.scenarios[entry.scenario]
    had = entry.settings.parameters
    expected = set(rule.drop)
    parts: defaultdict[str, set[int]] = defaultdict(set)
    parameters: dict[str, Value] = {}
    for name, sources in rule.settings.items():
        for source in sources:
            match source:
                case Own(own=own) if own not in had:
                    continue
                case Own(own=own, part=part):
                    parts[own] |= {0, 1} if part is None else {part}
                    parameters[name] = source.of(had[own])
                case Fixed(fixed=value):
                    parameters[name] = value
                case Between(between=(low, high)):
                    parameters[name] = low + secrets.randbelow(high - low + 1)
            break
    # Of <schema>.<table>, one half alone would lose the other.
    expected |= {name for name, used in parts.items() if used == {0, 1}}
    if set(had) - expected:
        raise ValueError("the entry has a setting that no rule expects")
    if CONTRACT[entry.scenario] is ModelChange:
        # The contract accepts any two texts. Only these were compared with the platform.
        texts = rules.changes[str(parameters["model"])]
        change = str(parameters["change"])
        parameters["change"] = texts.get(change, change)
        if parameters["change"] not in texts.values():
            raise ValueError("the rules do not list this SQL change for this model")
    raw = entry.model_dump(mode="json")
    raw["settings"]["parameters"] = parameters
    return Entry.model_validate_json(json.dumps(raw))


def follows_and_is_the_same(before: Entry, after: Entry) -> bool:
    """Whether it follows the contract, and nothing but its settings has changed."""
    old, new = before.model_dump(), after.model_dump()
    del old["settings"]["parameters"], new["settings"]["parameters"]
    return follows(after) and old == new
