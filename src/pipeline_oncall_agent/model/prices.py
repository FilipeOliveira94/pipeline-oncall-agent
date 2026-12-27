"""What a request costs, from the token counts the API returns, and the most it can cost.

Adapted from `evals/harness/cost.py` of governed-metrics-mcp at e1dbbde.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import astuple, dataclass
from decimal import Decimal
from types import MappingProxyType

from pipeline_oncall_agent.model.errors import PaidRunError


@dataclass(frozen=True)
class Usage:
    """The API's own names. `input_tokens` leaves out the cached ones."""

    input_tokens: int
    output_tokens: int
    cache_read_input_tokens: int
    cache_creation_input_tokens: int

    def __post_init__(self) -> None:
        if any(type(count) is not int or count < 0 for count in astuple(self)):
            raise ValueError("a token count is a whole number from 0")

    @property
    def prompt_tokens(self) -> int:
        return self.input_tokens + self.cache_read_input_tokens + self.cache_creation_input_tokens


@dataclass(frozen=True)
class Price:
    """USD per million tokens. A cache write is one that lives 5 minutes."""

    input: Decimal
    cache_write: Decimal
    cache_read: Decimal
    output: Decimal

    def __post_init__(self) -> None:
        if not all(usd.is_finite() and usd > 0 for usd in astuple(self)):
            raise ValueError("a price is an amount above 0")


def _price(input: str, cache_write: str, cache_read: str, output: str) -> Price:
    return Price(Decimal(input), Decimal(cache_write), Decimal(cache_read), Decimal(output))


PRICES_SOURCE = "https://platform.claude.com/docs/en/about-claude/pricing"
PRICES_READ_ON = "2026-12-26"
PRICES: Mapping[str, Price] = MappingProxyType(
    {
        "claude-haiku-5-5": _price("0.10", "0.125", "0.01", "0.50"),
        "claude-sonnet-5-6": _price("2", "2.50", "0.10", "10"),
        "claude-opus-5-6": _price("4", "5", "0.20", "20"),
    }
)
# A prompt over this length, cached tokens included, pays the price below for all of its tokens
# and for its output. A model that is not listed has one price for every length.
LONG_PROMPT_TOKENS = 100_000
LONG_PROMPT_PRICES: Mapping[str, Price] = MappingProxyType(
    {"claude-haiku-5-5": _price("0.50", "0.625", "0.05", "2.50")}
)


def price_of(model: str, prompt_tokens: int) -> Price:
    if model not in PRICES:
        raise PaidRunError(f"{model} has no price in prices.py, so its cost would not be known")
    if prompt_tokens > LONG_PROMPT_TOKENS:
        return LONG_PROMPT_PRICES.get(model, PRICES[model])
    return PRICES[model]


def cost_usd(model: str, usage: Usage) -> Decimal:
    return cost_at(price_of(model, usage.prompt_tokens), usage)


def cost_at(price: Price, usage: Usage) -> Decimal:
    """For a recorded run, which keeps the prices it was made at."""
    return (
        usage.input_tokens * price.input
        + usage.cache_creation_input_tokens * price.cache_write
        + usage.cache_read_input_tokens * price.cache_read
        + usage.output_tokens * price.output
    ) / 1_000_000


def most_usd(model: str, prompt_tokens: int, output_tokens: int) -> Decimal:
    """The cost if every prompt token is written to the cache, the most one can cost."""
    return cost_usd(model, Usage(0, output_tokens, 0, prompt_tokens))
