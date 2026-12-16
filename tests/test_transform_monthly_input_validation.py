"""Regression tests for integer parameters and missing month labels."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

from megaton.transform import (
    consecutive_months,
    monthly_change,
    monthly_slope,
    prepare_monthly,
    rolling_monthly,
)


def _frame(amounts):
    return pd.DataFrame({
        "month": pd.period_range("2024-01", periods=len(amounts), freq="M"),
        "amount": amounts,
        "group": "a",
        "flag": True,
    })


@pytest.mark.parametrize("groups", [None, "group"])
def test_unsigned_windows_keep_the_valid_partial_window(groups):
    keys = dict(month="month", value="amount", groups=groups)
    rolling = rolling_monthly(_frame([1]), window=np.uint64(2), min_periods=1, **keys)
    assert rolling["value"].tolist() == [1.0]
    assert rolling["complete"].tolist() == [False]
    slope = monthly_slope(_frame([1, 2]), window=np.uint64(3), min_periods=2, **keys)
    assert slope.iloc[-1] == 1.0


@pytest.mark.parametrize("groups", [None, "group"])
def test_unsigned_consecutive_periods(groups):
    result = consecutive_months(
        _frame([1]), month="month", condition="flag", groups=groups, periods=np.uint64(1),
    )
    assert result.tolist() == [True]


@pytest.mark.parametrize("groups", [None, "group"])
@pytest.mark.parametrize("lag", [np.int64(1), np.uint64(1), pd.array([1], dtype="UInt64")[0]])
def test_numpy_and_pandas_integer_lags(groups, lag):
    result = monthly_change(_frame([2, 4]), month="month", value="amount", groups=groups, lag=lag)
    assert pd.isna(result.iloc[0])
    assert result.iloc[1] == 1.0


def test_unsigned_pandas_minimum_is_accepted_by_both_window_calculations():
    minimum = pd.array([2], dtype="UInt64")[0]
    keys = dict(month="month", value="amount", window=np.int64(3), min_periods=minimum)
    assert rolling_monthly(_frame([1, 2]), **keys)["value"].iloc[-1] == 3.0
    assert monthly_slope(_frame([1, 2]), **keys).iloc[-1] == 1.0


@pytest.mark.parametrize("groups", [None, "group"])
@pytest.mark.parametrize("invalid", [True, np.bool_(True), np.timedelta64(1, "D"), 1.5])
@pytest.mark.parametrize("calculate,kwargs,parameter", [
    (monthly_change, {"value": "amount"}, "lag"),
    (rolling_monthly, {"value": "amount"}, "window"),
    (monthly_slope, {"value": "amount", "window": 3}, "min_periods"),
    (consecutive_months, {"condition": "flag"}, "periods"),
])
def test_noninteger_month_counts_are_rejected(calculate, kwargs, parameter, invalid, groups):
    with pytest.raises((ValueError, TypeError), match=rf"{parameter} must be an integer"):
        calculate(_frame([1]), month="month", groups=groups, **kwargs, **{parameter: invalid})


@pytest.mark.parametrize("missing", [None, pd.NaT, np.nan])
def test_missing_object_month_labels_have_a_uniform_error(missing):
    months = pd.Series([date(2024, 1, 1), missing], dtype=object)
    frame = _frame([1, 2]).assign(month=months)
    with pytest.raises(ValueError, match="Month labels cannot be missing"):
        prepare_monthly(frame, month="month", values="amount")
    with pytest.raises(ValueError, match="Month labels cannot be missing"):
        monthly_change(frame, month="month", value="amount")


def test_centered_slope_on_a_constant_series_keeps_the_falling_signal_false():
    raw = _frame([0.1] * 5)
    slope = monthly_slope(raw, month="month", value="amount", window=6, min_periods=3)
    assert slope.dropna().tolist() == [0.0, 0.0, 0.0]
    falling = consecutive_months(
        raw.assign(falling=slope.lt(0)), month="month", condition="falling", periods=3,
    )
    assert not falling.iloc[-1]
