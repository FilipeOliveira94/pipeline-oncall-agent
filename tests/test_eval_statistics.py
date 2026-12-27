"""The two calculations behind what a report may claim. The values are from scipy's `binomtest`."""

import pytest

from evals.statistics import differs, exact_range, sign_test


@pytest.mark.parametrize(
    ("count", "of", "low", "high"),
    [
        (9, 12, 0.4281, 0.9451),
        (0, 12, 0.0, 0.2646),
        (12, 12, 0.7354, 1.0),
        (3, 6, 0.1181, 0.8819),
        (1, 2, 0.0126, 0.9874),
        (0, 2, 0.0, 0.8419),
    ],
)
def test_the_exact_range_of_a_count(count, of, low, high) -> None:
    assert exact_range(count, of) == pytest.approx((low, high), abs=0.00005)


@pytest.mark.parametrize(
    ("better", "worse", "p", "said_to_differ"),
    [
        (6, 0, 0.03125, True),
        (0, 6, 0.03125, True),
        (5, 0, 0.0625, False),
        (8, 1, 0.0390625, True),
        (7, 1, 0.0703125, False),
        (3, 3, 1.0, False),
        (0, 0, 1.0, False),
    ],
)
def test_six_to_nothing_is_the_smallest_clean_win(better, worse, p, said_to_differ) -> None:
    assert sign_test(better, worse) == p
    assert differs(p) is said_to_differ


@pytest.mark.parametrize(("count", "of"), [(-1, 2), (3, 2), (0, 0)])
def test_a_count_that_cannot_be_has_no_range(count, of) -> None:
    with pytest.raises(ValueError, match="count"):
        exact_range(count, of)
