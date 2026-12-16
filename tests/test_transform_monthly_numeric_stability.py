"""Numeric stability and input validation for monthly transforms."""

from fractions import Fraction
from pathlib import Path
import warnings

import pandas as pd
import pytest

from megaton.transform import (
    consecutive_months,
    monthly_change,
    monthly_slope,
    prepare_monthly,
    relative_change,
    rolling_monthly,
    safe_divide,
)


def _series(amounts):
    return pd.DataFrame({
        "month": pd.period_range("2024-01", periods=len(amounts), freq="M"),
        "amount": amounts,
        "g": "a",
        "flag": True,
    })


@pytest.mark.parametrize("groups", [None, "g"])
def test_slope_only_uses_the_current_window(groups):
    raw = _series([1e16, 2, 3])
    slope = monthly_slope(raw, month="month", value="amount", window=2, groups=groups)
    assert slope.iloc[-1] == 1


@pytest.mark.parametrize("amounts,window,expected", [
    ([1e308, 1, 2], 2, 1),
    ([-1e308, 1e308], 2, float("inf")),
    ([-1e308, 0, 1e308], 3, 1e308),
    ([1e308, 1, 2, 1e308], 4, 0.1),
    ([1e16, 1, 2, 1e16], 4, 0.1),
    ([1e308, float("nan"), 1e308], 3, 0),
])
def test_slope_for_extreme_windows(amounts, window, expected):
    slope = monthly_slope(
        _series(amounts), month="month", value="amount", window=window, min_periods=2,
    )
    assert slope.iloc[-1] == expected


@pytest.mark.parametrize("groups", [None, "g"])
@pytest.mark.parametrize("agg,expected", [("sum", 1), ("mean", 1 / 3)])
def test_rolling_retains_small_terms_during_cancellation(groups, agg, expected):
    raw = _series([1e16, 1, -1e16])
    result = rolling_monthly(raw, month="month", value="amount", window=3, groups=groups, agg=agg)
    assert result["value"].iloc[-1] == expected
    assert result["complete"].tolist() == [False, False, True]


@pytest.mark.parametrize("groups", [None, "g"])
@pytest.mark.parametrize("agg,overflow_window,expected", [
    ("sum", float("inf"), 1e308),
    ("mean", 1e308, 5e307),
])
def test_rolling_recovers_after_an_overflowing_window(groups, agg, overflow_window, expected):
    raw = _series([1e308, 1e308, 1])
    result = rolling_monthly(raw, month="month", value="amount", window=2, groups=groups, agg=agg)
    assert result["value"].iloc[-1] == expected
    assert result["value"].iloc[1] == overflow_window
    assert result["complete"].tolist() == [False, True, True]


@pytest.mark.parametrize("agg,expected", [("sum", 1), ("mean", 0.2)])
def test_rolling_cancels_even_when_an_intermediate_sum_would_overflow(agg, expected):
    raw = _series([1e308, 1e308, -1e308, -1e308, 1])
    result = rolling_monthly(raw, month="month", value="amount", window=5, agg=agg)
    assert result["value"].iloc[-1] == expected


def test_design_fixture_documents_the_confirmed_half_life_result():
    design = Path(__file__).resolve().parents[1] / "docs/design/period-compare-trend.md"
    row = next(line for line in design.read_text().splitlines() if line.startswith(
        "| Same four months | Half-life 1 EWMA"
    ))
    assert "EWMA `2, 1, NaN, 17/3`" in row


@pytest.mark.parametrize("calculate", [safe_divide, relative_change])
def test_fraction_is_not_a_supported_numeric_scalar(calculate):
    with pytest.raises(TypeError, match="integer or floating-point"):
        calculate(Fraction(1, 2), 2)


def test_infinity_is_rejected_when_pandas_treats_it_as_missing():
    option = "mode.use_inf_as_na"
    # Older pandas exposes this deprecated option. Ignore its own warning while
    # checking that numeric validation is independent of the option.
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", "use_inf_as_na option is deprecated", FutureWarning)
        try:
            pd.get_option(option)
        except pd.errors.OptionError:
            pytest.skip("pandas has removed mode.use_inf_as_na")
        with pd.option_context(option, True):
            with pytest.raises(ValueError, match="finite"):
                safe_divide(float("inf"), 1)
            with pytest.raises(ValueError, match="finite"):
                safe_divide(1, -float("inf"))
            with pytest.raises(ValueError, match="finite"):
                rolling_monthly(_series([1, float("inf")]), month="month", value="amount", window=2)
            objects = _series([1, 2]).assign(amount=pd.Series([1, float("inf")], dtype=object))
            with pytest.raises(ValueError, match="finite"):
                prepare_monthly(objects, month="month", values="amount")


@pytest.fixture
def multilevel_columns():
    return pd.DataFrame(
        [[pd.Period("2024-01", "M"), 2, 3]],
        columns=pd.MultiIndex.from_tuples([("m", "x"), ("v", "x"), ("v", "y")]),
    )


def test_column_hierarchy_rejects_partial_labels(multilevel_columns):
    with pytest.raises(ValueError, match="Flatten.*columns"):
        safe_divide("v", ("v", "x"), df=multilevel_columns)


def test_column_hierarchy_rejects_fully_specified_labels(multilevel_columns):
    with pytest.raises(ValueError, match="Flatten.*columns"):
        prepare_monthly(multilevel_columns, month=("m", "x"), values=[("v", "x")])


def test_column_hierarchy_is_rejected_by_analytics(multilevel_columns):
    with pytest.raises(ValueError, match="Flatten.*columns"):
        monthly_change(multilevel_columns, month=("m", "x"), value=("v", "y"))


@pytest.mark.parametrize("groups", [None, "g"])
@pytest.mark.parametrize("calculate,arguments,parameter", [
    (monthly_change, {"value": "amount", "lag": 2**31}, "lag"),
    (rolling_monthly, {"value": "amount", "window": 1201}, "window"),
    (monthly_slope, {"value": "amount", "window": 1201}, "window"),
    (consecutive_months, {"condition": "flag", "periods": 1201}, "periods"),
])
def test_oversized_month_counts_have_the_same_validation(calculate, arguments, parameter, groups):
    with pytest.raises(ValueError, match=rf"{parameter} must be <= 1200 months"):
        calculate(_series([1]), month="month", groups=groups, **arguments)


@pytest.mark.parametrize("groups", [None, "g"])
def test_month_count_limit_is_inclusive(groups):
    raw = _series([1])
    keys = dict(month="month", groups=groups)
    assert monthly_change(raw, value="amount", lag=1200, **keys).isna().all()
    assert rolling_monthly(raw, value="amount", window=1200, **keys)["value"].isna().all()
    assert monthly_slope(raw, value="amount", window=1200, **keys).isna().all()
    assert consecutive_months(raw, condition="flag", periods=1200, **keys).tolist() == [False]
