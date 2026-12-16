import numpy as np
import pandas as pd
import pytest

from megaton.transform import monthly_change, monthly_lag, relative_change, rolling_monthly


KEYS = {"month": "month", "value": "value"}
NAN = float("nan")


def _frame(months, values):
    return pd.DataFrame({"month": pd.PeriodIndex(months, freq="M"), "value": values})


def _assert_values(actual, expected, index):
    pd.testing.assert_series_equal(actual, pd.Series(expected, index=index, dtype="float64"))


def _reference(frame, group_columns, lag):
    rows = list(frame[[*group_columns, "month", "value"]].itertuples(index=False, name=None))
    values = {}
    for *group, month, value in rows:
        values[(*group, month.year * 12 + month.month)] = NAN if pd.isna(value) else float(value)
    result = []
    for *group, month, _ in rows:
        result.append(values.get((*group, month.year * 12 + month.month - lag), NAN))
    return result


def test_dense_series_with_or_without_a_constant_group():
    frame = _frame(["2024-01", "2024-02", "2024-03", "2024-04"], [2, 0, pd.NA, 8])
    frame["group"] = "a"
    for groups in (None, [], "group", ["group"]):
        _assert_values(monthly_lag(frame, groups=groups, **KEYS), [NAN, 2, 0, NAN], frame.index)


def test_sparse_months_count_by_calendar():
    frame = _frame(["2024-01", "2024-03", "2024-04"], [2, 8, 10])
    _assert_values(monthly_lag(frame, **KEYS), [NAN, NAN, 8], frame.index)
    _assert_values(monthly_lag(frame, lag=2, **KEYS), [NAN, 2, NAN], frame.index)


def test_annual_lag_with_staggered_groups_duplicate_index_and_shuffled_rows():
    frame = _frame(["2023-12", "2024-12", "2025-01", "2024-01", "2024-12", "2025-01"],
                   [2, 8, 10, 4, 12, 14])
    frame["group"] = pd.Categorical(["a", "a", "a", "b", "b", "b"], categories=["b", "c", "a"])
    frame.index = pd.Index([7, 7, 4, 4, 7, 4], name="row")
    original = frame.copy(deep=True)
    expected = pd.Series([NAN, 2, NAN, NAN, NAN, 4], index=frame.index)
    options = dict(KEYS, groups="group", lag=12)
    pd.testing.assert_series_equal(monthly_lag(frame, **options), expected)
    order = [4, 0, 5, 2, 1, 3]
    shuffled = frame.iloc[order]
    pd.testing.assert_series_equal(monthly_lag(shuffled, **options), expected.iloc[order])
    pd.testing.assert_frame_equal(frame, original)
    pd.testing.assert_frame_equal(shuffled, original.iloc[order])


@pytest.mark.parametrize("group_columns", [[], ["group", "segment"]])
def test_randomized_lag_against_reference_and_monthly_change(group_columns):
    rng = np.random.default_rng(531)
    for _ in range(110):
        parts = []
        for group in range(4 if group_columns else 1):
            start = pd.Period("2022-01", freq="M") + int(rng.integers(0, 12))
            size = int(rng.integers(15, 30))
            months = pd.period_range(start, periods=size, freq="M")
            values = rng.integers(-50, 51, size=size) / 4
            values[0] = 0
            parts.append(_frame(months, values).assign(group=group // 2, segment=group % 2))
        frame = pd.concat(parts, ignore_index=True)
        frame = frame.iloc[rng.permutation(len(frame))]
        frame.index = rng.integers(0, 9, size=len(frame))
        lag = int(rng.integers(1, 15))
        options = dict(KEYS, groups=group_columns or None, lag=lag)
        previous = monthly_lag(frame, **options)
        _assert_values(previous, _reference(frame, group_columns, lag), frame.index)
        change = [relative_change(current, base) for current, base in zip(frame["value"], previous)]
        _assert_values(monthly_change(frame, **options), change, frame.index)

        sparse = frame.iloc[rng.random(len(frame)) > 0.25].copy()
        sparse.loc[rng.random(len(sparse)) < 0.2, "value"] = NAN
        _assert_values(monthly_lag(sparse, **options), _reference(sparse, group_columns, lag), sparse.index)


def test_lag_of_three_month_rolling_sum():
    months = pd.period_range("2023-01", periods=16, freq="M")
    frame = _frame(months, range(1, 17))
    rolling = rolling_monthly(frame, window=3, **KEYS)
    frame["sum_3m"] = rolling["value"]
    actual = monthly_lag(frame, month="month", value="sum_3m", lag=12)
    _assert_values(actual, [NAN] * 14 + [6, 9], frame.index)


@pytest.mark.parametrize("lag", [0, -1, 1201, True, False, np.bool_(True), 2.0, "2"])
def test_invalid_lags_raise(lag):
    frame = _frame(["2024-01"], [2])
    with pytest.raises(ValueError, match="lag must be"):
        monthly_lag(frame, lag=lag, **KEYS)


@pytest.mark.parametrize("lag", [1200, np.uint64(1200), pd.array([1200], dtype="Int64")[0]])
def test_maximum_lag_and_integer_scalars(lag):
    frame = _frame(["1924-01", "2024-01"], [2, 8])
    _assert_values(monthly_lag(frame, lag=lag, **KEYS), [NAN, 2], frame.index)


@pytest.mark.parametrize("groups", [None, "group"])
def test_lag_earlier_than_the_first_representable_month(groups):
    lower = -(2**63)
    ordinals = np.array([lower + 2, lower + 5, 2**63 - 1], dtype="int64")
    months = pd.PeriodIndex(pd.arrays.PeriodArray(ordinals, dtype="period[M]"))
    frame = _frame(months, [4, 8, 16]).assign(group="a")
    options = dict(KEYS, groups=groups, lag=3)
    _assert_values(monthly_lag(frame.iloc[:1], **options), [NAN], frame.index[:1])
    _assert_values(monthly_lag(frame, **options), [NAN, 4, NAN], frame.index)


@pytest.mark.parametrize("value", [np.inf, -np.inf])
def test_infinite_values_raise_even_if_never_used_as_a_base(value):
    frame = _frame(["2024-01", "2024-03"], [2, value])
    with pytest.raises(ValueError, match="finite values"):
        monthly_lag(frame, **KEYS)


@pytest.mark.parametrize("months, message", [
    (["2024-01", "2024-02"], r"dtype Period\[M\]"),
    (pd.PeriodIndex(["2024-01", None], freq="M"), "Month labels cannot be missing"),
    (pd.PeriodIndex(["2024-01", "2024-01"], freq="M"), "Duplicate"),
])
def test_invalid_month_columns_raise(months, message):
    frame = pd.DataFrame({"month": months, "value": [1, 2]})
    with pytest.raises(ValueError, match=message):
        monthly_lag(frame, **KEYS)


@pytest.mark.parametrize("groups", [None, "group"])
def test_empty_series(groups):
    frame = _frame([], pd.Series(dtype="Int64")).assign(group="a")
    _assert_values(monthly_lag(frame, groups=groups, **KEYS), [], frame.index)
