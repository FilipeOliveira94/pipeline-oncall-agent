"""What v0.1 may spend on the model API.

A change to this file needs Filipe's decision, and the PR names it. Nothing else sets a limit: no
option, no environment variable, no argument.
"""

from collections.abc import Mapping
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType


class Stage(StrEnum):
    DRY = "dry"
    DEVELOPMENT = "development"
    FINAL = "final"


# Filipe, 2026-12-26.
TOTAL_LIMIT_USD = Decimal(60)
STAGE_LIMITS_USD: Mapping[Stage, Decimal] = MappingProxyType(
    {Stage.DRY: Decimal(5), Stage.DEVELOPMENT: Decimal(35), Stage.FINAL: Decimal(20)}
)
