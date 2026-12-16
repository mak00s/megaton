"""Regression coverage for centered integer weights in monthly slopes."""

from fractions import Fraction
from math import copysign, fsum, isclose
from random import Random

import pandas as pd
import pytest

from megaton.transform import monthly_slope


def _last_slope(values, groups, *, window=None, min_periods=3):
    frame = pd.DataFrame({
        "m": pd.period_range("2024-01", periods=len(values), freq="M"),
        "v": values,
        "g": "a",
    })
    result = monthly_slope(
        frame, month="m", value="v", groups=groups,
        window=len(values) if window is None else window, min_periods=min_periods,
    )
    return result.iloc[-1]


@pytest.mark.parametrize("groups", [None, "g"])
@pytest.mark.parametrize("values,minimum", [
    ([1, 4, 1, 2], 3),
    ([3, 1, 1, 3], 3),
    ([3, 1, float("nan"), 1, 3], 3),
    ([0.1, 0.1, 0.1, 0.1], 3),
    ([0.1, float("nan"), 0.1, 0.1], 3),
    ([2, 7, float("nan"), 3], 3),
])
def test_zero_slope_is_exact_and_never_negative(values, minimum, groups):
    result = _last_slope(values, groups, min_periods=minimum)
    assert result == 0.0
    assert copysign(1.0, result) == 1.0


@pytest.mark.parametrize("groups", [None, "g"])
def test_slope_with_missing_point_keeps_the_small_residual(groups):
    result = _last_slope([100000001, -399999998, float("nan"), 1], groups)
    assert isclose(result, -1 / 14, rel_tol=1e-12, abs_tol=0.0)


@pytest.mark.parametrize("groups", [None, "g"])
def test_slope_after_large_value_has_left_the_window(groups):
    assert _last_slope([1e16, 2, 3], groups, window=2, min_periods=2) == 1.0


def _exact_slope(values):
    points = [(Fraction(i), Fraction(value)) for i, value in enumerate(values) if value is not None]
    count = len(points)
    mean_x = sum(x for x, _ in points) / count
    mean_y = sum(y for _, y in points) / count
    return sum((x - mean_x) * (y - mean_y) for x, y in points) / sum(
        (x - mean_x) ** 2 for x, _ in points
    )


@pytest.mark.parametrize("groups,seed", [(None, 7403), ("g", 20270102)])
def test_practical_slopes_against_exact_reference(groups, seed):
    rng = Random(seed)
    for case in range(180):
        size = rng.randint(4, 72)
        values = []
        for _ in range(size):
            magnitude = rng.randint(1, 10 ** rng.randint(1, 9) - 1)
            value = magnitude + rng.random() if rng.random() < 0.5 else magnitude
            values.append(value if rng.random() < 0.5 else -value)
        values[rng.randrange(size)] = None
        for offset in rng.sample(range(size), rng.randrange(size - 2)):
            if sum(value is not None for value in values) <= 3:
                break
            values[offset] = None
        expected = float(_exact_slope(values))
        actual = _last_slope(values, groups)
        assert isclose(actual, expected, rel_tol=1e-12, abs_tol=0.0), (case, actual, expected)


def test_long_windows_preserve_group_boundaries_and_output_positions():
    window = 256
    groups = {
        "dense": [12000 + 3 * i + (i % 13) / 7 for i in range(300)],
        "sparse": [None if i % 11 == 0 else (-1)**i * (1e8 + i / 3) for i in range(340)],
        "short": [5.0, 6.0],
    }
    frames = [
        pd.DataFrame({"m": pd.period_range("2024-01", periods=len(values), freq="M"), "v": values,
                      "g": group, "offset": range(len(values))})
        for group, values in groups.items()
    ]
    frame = pd.concat(frames, ignore_index=True).sample(frac=1, random_state=7)
    result = monthly_slope(frame, month="m", value="v", groups="g", window=window, min_periods=128)
    assert result.index.equals(frame.index)
    for group, values in groups.items():
        for end in {0, min(127, len(values) - 1), len(values) - 1}:
            window_values = values[max(0, end - window + 1):end + 1]
            actual = result.loc[frame["g"].eq(group) & frame["offset"].eq(end)].iloc[0]
            if sum(value is not None for value in window_values) < 128:
                assert pd.isna(actual)
            else:
                assert isclose(actual, float(_exact_slope(window_values)), rel_tol=1e-12, abs_tol=0.0)


def test_batched_numerator_matches_fsum_when_large_products_cancel():
    window = 256
    values = [1e9 - 20 + (i % 13) / 7 for i in range(300)]
    offsets = range(window)
    total = sum(offsets)
    denominator = window * sum(x**2 for x in offsets) - total**2
    numerator = fsum((window * x - total) * y for x, y in zip(offsets, values[-window:]))
    assert _last_slope(values, None, window=window) == numerator / denominator
