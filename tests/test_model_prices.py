"""POA-7: what a request costs. The amounts are worked out by hand from the official prices."""

from __future__ import annotations

from decimal import Decimal

import pytest
from model_standin import HAIKU, OPUS, SONNET

from pipeline_oncall_agent.model.errors import PaidRunError
from pipeline_oncall_agent.model.prices import PRICES, Usage, cost_usd, most_usd


@pytest.mark.parametrize(
    ("model", "usd"),
    [
        # 2,000 input, 10,000 written, 50,000 read, 3,000 output. Per million:
        (SONNET, "0.064"),  # 2,000 x 2 + 10,000 x 2.50 + 50,000 x 0.10 + 3,000 x 10
        (OPUS, "0.128"),  # 2,000 x 4 + 10,000 x 5 + 50,000 x 0.20 + 3,000 x 20
        (HAIKU, "0.00345"),  # 2,000 x 0.10 + 10,000 x 0.125 + 50,000 x 0.01 + 3,000 x 0.50
    ],
)
def test_cost_by_hand(model, usd) -> None:
    assert cost_usd(model, Usage(2_000, 3_000, 50_000, 10_000)) == Decimal(usd)


def test_haiku_costs_more_over_100_000_prompt_tokens() -> None:
    """Cached tokens count for the length, and the whole request pays the higher price."""
    # 1,000 x 0.10 + 98,000 x 0.01 + 1,000 x 0.125 + 1,000 x 0.50
    assert cost_usd(HAIKU, Usage(1_000, 1_000, 98_000, 1_000)) == Decimal("0.001705")
    # 1,000 x 0.50 + 98,001 x 0.05 + 1,000 x 0.625 + 1,000 x 2.50
    assert cost_usd(HAIKU, Usage(1_000, 1_000, 98_001, 1_000)) == Decimal("0.00852505")
    # Output does not count for the length.
    assert cost_usd(HAIKU, Usage(100_000, 16_000, 0, 0)) == Decimal("0.018")


@pytest.mark.parametrize(("model", "usd"), [(SONNET, "1.8"), (OPUS, "3.6")])
def test_the_others_have_one_price_for_every_length(model, usd) -> None:
    assert cost_usd(model, Usage(900_000, 0, 0, 0)) == Decimal(usd)


@pytest.mark.parametrize("model", ["claude-sonnet-5-5", "claude-fable-5-2", ""])
def test_a_model_without_a_price_is_refused(model) -> None:
    with pytest.raises(PaidRunError, match="no price"):
        cost_usd(model, Usage(1, 1, 0, 0))


@pytest.mark.parametrize("model", PRICES)
@pytest.mark.parametrize("size", [1_000, 100_000, 100_001, 500_000])
def test_no_way_to_use_the_same_tokens_costs_more_than_the_most(model, size) -> None:
    most = most_usd(model, size, 16_000)
    for usage in (
        Usage(size, 16_000, 0, 0),
        Usage(0, 16_000, size, 0),
        Usage(0, 16_000, 0, size),
        Usage(0, 16_000, 0, size // 2),
    ):
        assert cost_usd(model, usage) <= most


@pytest.mark.parametrize("wrong", [-1, 1.5, None, "7", True])
def test_a_token_count_is_a_whole_number(wrong) -> None:
    with pytest.raises(ValueError, match="whole number"):
        Usage(wrong, 0, 0, 0)
