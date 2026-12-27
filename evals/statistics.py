"""What a count can say: its exact 95% range, and whether two arms differ."""

from collections.abc import Callable
from math import comb

_OUTSIDE = 0.05


def exact_range(count: int, of: int) -> tuple[float, float]:
    """The true rates that fit `count` of `of`, from 0 to 1 (Clopper-Pearson, 95%)."""
    if not 0 <= count <= of or of == 0:
        raise ValueError("a count is from 0 to the number of cases, and there is a case")

    def at_least(least: int, rate: float) -> float:
        return sum(comb(of, n) * rate**n * (1 - rate) ** (of - n) for n in range(least, of + 1))

    low = _where(lambda rate: at_least(count, rate), _OUTSIDE / 2) if count else 0.0
    high = _where(lambda rate: at_least(count + 1, rate), 1 - _OUTSIDE / 2) if count < of else 1.0
    return low, high


def _where(rising: Callable[[float], float], target: float) -> float:
    low, high = 0.0, 1.0
    for _ in range(60):
        middle = (low + high) / 2
        low, high = (middle, high) if rising(middle) < target else (low, middle)
    return low


def sign_test(better: int, worse: int) -> float:
    """The two-sided p. Incidents where both arms did the same are not in either count."""
    of = better + worse
    tail = sum(comb(of, n) for n in range(max(better, worse), of + 1)) / 2**of
    return min(1.0, 2 * tail)


def differs(p: float) -> bool:
    return p < _OUTSIDE
