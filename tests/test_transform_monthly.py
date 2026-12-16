from datetime import date, datetime
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

from megaton.transform import (
    consecutive_months,
    monthly_change,
    monthly_ewma,
    monthly_slope,
    prepare_monthly,
    relative_change,
    rolling_monthly,
    safe_divide,
)


NAN = float("nan")
KEY = {"month": "month"}
VALUE = dict(KEY, value="amount")


def raw_series(values, start="2024-01"):
    months = pd.period_range(start, periods=len(values), freq="M")
    return pd.DataFrame({"month": months, "amount": values})


def grid_with_gap():
    raw = raw_series([2, 0, 0, 8]).drop(index=2)
    return prepare_monthly(raw, values="amount", **KEY)


def assert_values(actual, expected):
    np.testing.assert_allclose(actual, expected, rtol=1e-11, atol=1e-11, equal_nan=True)


@pytest.mark.parametrize(
    "current,previous,policy,ratio,change",
    [
        (4, -2, "nonzero", -2, -3),
        (4, -2, "positive", NAN, NAN),
        (0, 2, "nonzero", 0, -1),
        (0, 0, "nonzero", NAN, NAN),
        (0, None, "nonzero", NAN, NAN),
        (0, 0, "positive", NAN, NAN),
        (0, pd.NA, "positive", NAN, NAN),
    ],
)
def test_hand_calculated_scalars(current, previous, policy, ratio, change):
    assert_values(safe_divide(current, previous, denominator_policy=policy), ratio)
    assert_values(relative_change(current, previous, denominator_policy=policy), change)


def test_hand_calculated_gaps_and_zero():
    grid = grid_with_gap()
    assert grid["month_observed"].tolist() == [True, True, False, True]
    assert_values(monthly_change(grid, **VALUE), [NAN, -1, NAN, NAN])
    full = rolling_monthly(grid, window=2, **VALUE)
    partial = rolling_monthly(grid, window=2, min_periods=1, **VALUE)
    assert_values(full["value"], [NAN, 2, NAN, NAN])
    assert_values(partial["value"], [2, 2, 0, 8])
    assert full["complete"].tolist() == partial["complete"].tolist() == [False, True, False, False]
    assert_values(monthly_ewma(grid, halflife=1, **VALUE), [2, 1, NAN, 17 / 3])
    assert_values(monthly_slope(grid, window=2, **VALUE), [NAN, -2, NAN, NAN])
    grid = grid.assign(low=grid["amount"].le(2).where(grid["month_observed"]))
    runs = consecutive_months(grid, condition="low", periods=2, **KEY)
    assert runs.tolist() == [False, True, False, False]


def test_hand_calculated_cutoff():
    raw = raw_series([2, 0, 0, 8]).drop(index=2)
    opts = dict(KEY, values="amount", closed_through=date(2024, 4, 20))
    dropped = prepare_monthly(raw, **opts)
    flagged = prepare_monthly(raw, incomplete="flag", **opts)
    assert dropped["month"].astype(str).tolist() == ["2024-01", "2024-02"]
    # Explicit report bounds expose the closed but unobserved trailing month.
    bounded = prepare_monthly(raw, bounds=("202401", "202404"), **opts)
    assert bounded["month"].astype(str).tolist() == ["2024-01", "2024-02", "2024-03"]
    assert flagged["month_closed"].tolist() == [True, True, True, False]
    assert prepare_monthly(raw, bounds=("202401", "202404"), incomplete="flag", **opts)[
        "month_closed"
    ].tolist() == [True, True, True, False]
    assert_values(monthly_change(flagged.loc[flagged["month_closed"]], **VALUE), [NAN, -1, NAN])


def test_hand_calculated_annual_comparisons():
    grid = prepare_monthly(raw_series(range(1, 25)), values="amount", **KEY)
    mom = monthly_change(grid, **VALUE)
    yoy = monthly_change(grid, lag=12, **VALUE)
    ttm = rolling_monthly(grid, window=12, **VALUE)
    sum3 = rolling_monthly(grid, window=3, **VALUE)
    grid = grid.assign(ttm=ttm["value"], sum3=sum3["value"])
    ttm_change = monthly_change(grid, month="month", value="ttm", lag=12)
    yoy3m = monthly_change(grid, month="month", value="sum3", lag=12)
    assert_values(
        [mom.iloc[-1], yoy.iloc[-1], ttm["value"].iloc[-1], ttm["value"].iloc[11],
         ttm_change.iloc[-1], yoy3m.iloc[-1]],
        [1 / 23, 1, 222, 78, 24 / 13, 12 / 11],
    )
    assert ttm["value"].iloc[:11].isna().all()
    assert ttm["complete"].tolist() == [False] * 11 + [True] * 13
    assert_values(yoy.iloc[:13], [NAN] * 12 + [12])
    assert_values(yoy3m.iloc[:15], [NAN] * 14 + [6])
    assert ttm_change.iloc[:23].isna().all()


def test_hand_calculated_ewma_and_slope():
    grid = raw_series([2, 4, 8, 10])
    smoothed = monthly_ewma(grid, halflife=1, **VALUE)
    assert_values(smoothed, [2, 3, 5.5, 7.75])
    assert_values(
        monthly_slope(grid.assign(ewma=smoothed), month="month", value="ewma", window=3),
        [NAN, NAN, 1.75, 2.375],
    )
    missing = raw_series([2, NAN, 8])
    assert_values(monthly_ewma(missing, halflife=1, **VALUE), [2, NAN, 6])
    assert_values(monthly_slope(missing, window=3, min_periods=2, **VALUE), [NAN, NAN, 3])
    assert_values(monthly_ewma(raw_series([NAN, 2, 4]), halflife=1, **VALUE), [NAN, 2, 3])


def test_flat_slope_is_exactly_zero():
    raw = pd.concat([
        raw_series([2, 0.1, 0.1, 0.1]).assign(group="a"),
        raw_series([1e308, 1e308, 1e308]).assign(group="b"),
    ])
    result = monthly_slope(raw, window=3, groups="group", **VALUE)
    assert result.isna().tolist() == [True, True, False, False, True, True, False]
    assert result.iloc[3] == result.iloc[-1] == 0


def test_hand_calculated_runs():
    grid = raw_series([0] * 6).assign(ok=[True, True, pd.NA, True, True, True])
    result = consecutive_months(grid, condition="ok", periods=2, **KEY)
    assert result.tolist() == [False, True, False, False, True, True]


@pytest.mark.parametrize("partial", [False, True])
def test_hand_calculated_component_rate(partial):
    raw = raw_series([1, 3]).assign(base=[NAN if partial else 2, 10])
    paired = raw["amount"].notna() & raw["base"].notna()
    raw = raw.assign(amount=raw["amount"].where(paired), base=raw["base"].where(paired))
    counts = rolling_monthly(raw, window=2, min_periods=1 if partial else 2, **VALUE)
    bases = rolling_monthly(raw, month="month", value="base", window=2, min_periods=1 if partial else 2)
    totals = pd.DataFrame({"counts": counts["value"], "bases": bases["value"]})
    assert_values(safe_divide("counts", "bases", df=totals).iloc[-1], 3 / 10 if partial else 1 / 3)


def test_lag_is_calendar_based_on_sparse_input():
    raw = raw_series(range(1, 16)).drop(index=1)
    grid = prepare_monthly(raw, values="amount", **KEY)
    actual = monthly_change(grid, lag=12, **VALUE)
    assert_values(actual.iloc[12:15], [12, NAN, 4])
    row_position_reference = raw["amount"].div(raw["amount"].shift(12)).sub(1)
    assert_values(row_position_reference.iloc[-2:], [13, 4])
    with pytest.raises(ValueError, match="Missing monthly keys"):
        prepare_monthly(raw, values="amount", gaps="raise", **KEY)
    with pytest.raises(ValueError, match="grid has gaps"):
        monthly_change(raw, lag=12, **VALUE)


@pytest.mark.parametrize("previous", [2.0, 0.0, -2.0])
def test_reference_p1(previous):
    current = 1.0
    rate = (current - previous) / previous if previous > 0 else float("nan")
    label = "—" if pd.isna(rate) else f"{rate:.1%}"

    actual = relative_change(current, previous, denominator_policy="positive")
    actual_label = "—" if pd.isna(actual) else f"{actual:.1%}"
    assert_values(actual, rate)
    assert actual_label == label


@pytest.mark.parametrize("base", [2.0, 0.0, -2.0, None, NAN])
def test_reference_p2(base):
    n = current = 3.0
    d = previous = base
    ratio = n / d if pd.notna(d) and d != 0 else float("nan")
    rate = current / previous - 1 if pd.notna(previous) and previous != 0 else float("nan")

    assert_values(safe_divide(n, d, denominator_policy="nonzero"), ratio)
    assert_values(relative_change(current, previous, denominator_policy="nonzero"), rate)


def before_p3(wide, end):
    months = pd.period_range(end=end, periods=24, freq="M")
    if not months.isin(wide.index).all():
        raise ValueError("Expected all 24 months")
    window = wide.reindex(months, fill_value=0)

    def change(num, den):
        return num.div(den.where(den.ne(0))).sub(1)

    current = window.iloc[-1]
    recent = window.iloc[-12:].sum(min_count=12)
    prior = window.iloc[:12].sum(min_count=12)
    return pd.DataFrame({
        "yoy": change(current, window.iloc[-13]),
        "year_total_change": change(recent, prior),
        "mom": change(current, window.iloc[-2]),
    })


def after_p3(wide, end):
    grid = prepare_monthly(wide.rename_axis("month").reset_index(), month="month", values=list(wide.columns), bounds=(end - 23, end), gaps="raise")
    out = grid.melt("month", value_vars=list(wide.columns), var_name="segment", value_name="amount")
    keys = dict(month="month", groups="segment")
    out["yoy"] = monthly_change(out, value="amount", lag=12, **keys)
    out["ttm"] = rolling_monthly(out, value="amount", window=12, **keys)["value"]
    out["mom"] = monthly_change(out, value="amount", **keys)
    out["year_total_change"] = monthly_change(out, value="ttm", lag=12, **keys)
    return out.loc[out["month"].eq(end)].set_index("segment")[["yoy", "year_total_change", "mom"]]


def test_reference_p3():
    wide = pd.DataFrame(
        {"a": range(1, 25), "b": [0] * 12 + list(range(12)), "c": [NAN] + list(range(1, 24))},
        index=pd.period_range("2023-01", periods=24, freq="M"),
    )
    end = wide.index[-1]
    actual = after_p3(wide, end)
    expected = before_p3(wide, end).rename_axis("segment")
    pd.testing.assert_frame_equal(actual, expected)
    for sparse in (wide.iloc[1:], wide.iloc[:0]):
        with pytest.raises(ValueError, match="Expected all 24 months"):
            before_p3(sparse, end)
        with pytest.raises(ValueError, match="Missing monthly keys"):
            after_p3(sparse, end)


@pytest.mark.parametrize(
    "cutoff,end,expected",
    [(date(2024, 3, 15), "2024-02", 0.5), (date(2024, 3, 31), "2024-03", 9.0)],
)
def test_reference_p4(cutoff, end, expected):
    raw = raw_series([2, 3, 30, 1000])
    end = pd.Period(end, freq="M")
    closed = raw.loc[raw["month"].le(end)].set_index("month")
    two = closed.reindex(pd.period_range(end=end, periods=2, freq="M"))["amount"]
    base, current = two
    rate = current / base - 1 if pd.notna(base) and base != 0 else float("nan")

    two = prepare_monthly(raw, month="month", values="amount", bounds=(end - 1, end),
                          closed_through=cutoff)
    actual = monthly_change(two, month="month", value="amount").iloc[-1]
    assert_values(actual, rate)
    assert_values(actual, expected)


def test_p4_unaligned_group_spans():
    raw = pd.concat([
        raw_series([2, 3, 30, 100]).assign(group="a"),
        raw_series([4, 12], start="2024-02").assign(group="b"),
        raw_series([5], start="2024-04").assign(group="c"),
    ])
    keys = dict(month="month", groups="group")
    grid = prepare_monthly(
        raw, values="amount", bounds=("202401", "202404"), closed_through=date(2024, 3, 15), **keys
    )
    assert grid["group"].tolist() == ["a", "a", "b", "b"]
    assert grid["month_observed"].tolist() == [True, True, False, True]
    assert_values(monthly_change(grid, value="amount", **keys), [NAN, 0.5, NAN, NAN])


def before_p5(raw, yoy_weight, slope_weight, yoy_threshold):
    out = raw.sort_values(["group", "month"]).copy()
    out["amount"] = pd.to_numeric(out["amount"], errors="coerce").fillna(0)
    series = out.groupby("group")["amount"]
    out["ttm"] = series.transform(lambda s: s.rolling(12, min_periods=1).sum())
    out["sum3"] = series.transform(lambda s: s.rolling(3, min_periods=1).sum())
    prior = out.groupby("group")["sum3"].shift(12)
    out["yoy_3m"] = out["sum3"].div(prior.where(prior.gt(0))).sub(1)
    out["ewma"] = series.transform(lambda s: s.ewm(halflife=3, adjust=False).mean())
    out["slope"] = out.groupby("group")["ewma"].transform(
        lambda s: s.rolling(6, min_periods=3).apply(lambda y: np.polyfit(range(len(y)), y, 1)[0], raw=True))
    mean12 = series.transform(lambda s: s.rolling(12, min_periods=1).mean())
    out["slope_norm"] = out["slope"].div(mean12.clip(lower=1))
    out["trend_score"] = yoy_weight * out["yoy_3m"].fillna(0) + slope_weight * out["slope_norm"].fillna(0)
    low = out["yoy_3m"].lt(yoy_threshold).groupby(out["group"]).transform(lambda s: s.rolling(2).sum().eq(2))
    falling = out["slope"].lt(0).groupby(out["group"]).transform(lambda s: s.rolling(3).sum().eq(3))
    out["alert"] = low | falling
    return out


def after_p5(raw, yoy_weight, slope_weight, yoy_threshold):
    keys = dict(month="month", groups="group")
    clean = raw.assign(amount=pd.to_numeric(raw["amount"], errors="coerce").fillna(0))
    out = prepare_monthly(clean, values="amount", gaps="raise", **keys)
    ttm = rolling_monthly(out, value="amount", window=12, min_periods=1, **keys)
    out = out.assign(ttm=ttm["value"], ttm_complete=ttm["complete"], sum3=rolling_monthly(out, value="amount", window=3, min_periods=1, **keys)["value"])
    out["yoy_3m"] = monthly_change(out, value="sum3", lag=12, denominator_policy="positive", **keys)
    out["ewma"] = monthly_ewma(out, value="amount", halflife=3, **keys)
    out["slope"] = monthly_slope(out, value="ewma", window=6, min_periods=3, **keys)
    mean12 = rolling_monthly(out, value="amount", window=12, agg="mean", min_periods=1, **keys)["value"]
    out["slope_norm"] = out["slope"].div(mean12.clip(lower=1))
    out["trend_score"] = yoy_weight * out["yoy_3m"].fillna(0) + slope_weight * out["slope_norm"].fillna(0)
    out = out.assign(low=out["yoy_3m"].lt(yoy_threshold), falling=out["slope"].lt(0))
    out["alert"] = consecutive_months(out, condition="low", periods=2, **keys) | consecutive_months(out, condition="falling", periods=3, **keys)
    return out


def test_reference_p5():
    groups = [
        raw_series([str(20 + step * 3) for step in range(29)] + ["bad"]).assign(group="g1"),
        raw_series(range(110, 80, -1), start="2024-03").assign(group="g2"),
        raw_series([30 - step % 7 + step / 3 for step in range(24)]).assign(group="g3"),
    ]
    raw = pd.concat(groups).sample(frac=1, random_state=7)
    expected = before_p5(raw, 0.6, 0.4, -0.10).reset_index(drop=True)
    actual = after_p5(raw, 0.6, 0.4, -0.10)
    columns = ["ttm", "sum3", "yoy_3m", "ewma", "slope", "slope_norm", "trend_score"]
    assert_values(actual[columns], expected[columns])
    pd.testing.assert_series_equal(actual["alert"], expected["alert"])
    assert actual["alert"].any() and (~actual["alert"]).any()
    assert actual["ttm_complete"].tolist() == sum(([False] * 11 + [True] * (len(g) - 11) for g in groups), [])


def test_p5_sparse_ewma_keeps_calendar_weights_and_group_boundaries():
    sparse = pd.concat([
        raw_series([2, 0, 8]).drop(index=1).assign(group="a"),
        raw_series([4, 6], start="2024-05").assign(group="b"),
    ], ignore_index=True)
    with pytest.raises(ValueError, match="Missing monthly keys"):
        after_p5(sparse, 0.6, 0.4, -0.10)
    grid = prepare_monthly(sparse, values="amount", groups="group", **KEY)
    result = monthly_ewma(grid, halflife=1, groups="group", **VALUE)
    assert_values(result, [2, NAN, 6, 4, 5])
    legacy = sparse.groupby("group")["amount"].transform(
        lambda series: series.ewm(halflife=1, adjust=False).mean()
    )
    assert_values(legacy, [2, 5, 4, 5])


def test_prepare_month_formats():
    raw = pd.DataFrame({
        "month": pd.Series(
            ["202401", "2024-02", date(2024, 3, 31), datetime(2024, 4, 25, 23, 50),
             pd.Timestamp("2024-05-30 05:00"), pd.Period("2024-06", "M")],
            dtype=object,
        ),
        "amount": range(6),
    })
    grid = prepare_monthly(raw, values="amount", **KEY)
    assert grid["month"].tolist() == pd.period_range("2024-01", periods=6, freq="M").tolist()
    assert grid["amount"].tolist() == list(range(6))
    timestamp = pd.Timestamp("2024-02-01 00:30", tz="UTC")
    with pytest.raises(ValueError, match="timezone-aware"):
        prepare_monthly(raw.assign(month=timestamp), values="amount", **KEY)
    with pytest.raises(ValueError, match="timezone-aware"):
        prepare_monthly(raw.assign(month=raw["month"].where(raw.index != 0, timestamp)), values="amount", **KEY)
    local = timestamp.tz_convert("America/New_York").tz_localize(None)
    converted = prepare_monthly(raw.iloc[:1].assign(month=local), values="amount", **KEY)
    assert str(converted["month"].iloc[0]) == "2024-01"


@pytest.mark.parametrize("month", ["202413", "2024/02", "2024-2", "2024-02-01", 202402, None, pd.NaT,
                                  pd.Period("2024Q2", freq="Q")])
def test_invalid_month_labels(month):
    raw = pd.DataFrame({"month": [month], "amount": [1]})
    with pytest.raises(ValueError, match="[Mm]onth"):
        prepare_monthly(raw, values="amount", **KEY)


def test_group_membership_bounds_and_categoricals():
    raw = pd.DataFrame({
        "month": ["202402", "202405", "202403", "202403"],
        "segment": pd.Categorical(["a", "b", "a", "a"], categories=["a", "b", "unseen"]),
        "kind": ["x", "y", "z", "z"],
        "amount": [1, 2, 0, 3],
    })
    with pytest.raises(ValueError, match="Duplicate"):
        prepare_monthly(raw, values="amount", groups=["segment", "kind"], **KEY)
    raw = raw.iloc[:3]
    grid = prepare_monthly(
        raw, values="amount", groups=["segment", "kind"], bounds=("202402", "202403"), **KEY
    )
    assert list(zip(grid["segment"], grid["kind"])) == [("a", "x")] * 2 + [("a", "z")] * 2 + [("b", "y")] * 2
    assert grid["month_observed"].tolist() == [True, False, False, True, False, False]
    assert_values(grid["amount"], [1, NAN, NAN, 0, NAN, NAN])
    with pytest.raises(ValueError, match="Missing monthly keys"):
        prepare_monthly(raw, values="amount", groups=["segment", "kind"],
                        bounds=("202402", "202403"), gaps="raise", **KEY)


def test_cutoff_leap_february_and_invalid_cutoff():
    raw = raw_series([1, 2, 3, 4])
    opts = dict(KEY, values="amount", bounds=("202401", "202404"))
    assert len(prepare_monthly(raw, closed_through=date(2024, 2, 28), **opts)) == 1
    assert len(prepare_monthly(raw, closed_through=date(2024, 2, 29), **opts)) == 2
    assert len(prepare_monthly(raw, closed_through=date(2024, 1, 1), **opts)) == 0
    with pytest.raises(TypeError, match="datetime.date"):
        prepare_monthly(raw, closed_through=datetime(2024, 2, 29), **opts)
    with pytest.raises(ValueError, match="requires closed_through"):
        prepare_monthly(raw, incomplete="flag", **opts)


def test_empty_inputs_and_missing_cells():
    raw = raw_series([]).assign(group=pd.Series([], dtype="object"))
    bounds = ("202401", "202402")
    grid = prepare_monthly(raw, values="amount", bounds=bounds, **KEY)
    assert grid["month_observed"].tolist() == [False, False]
    assert_values(grid["amount"], [NAN, NAN])
    assert_values(rolling_monthly(grid, window=2, min_periods=1, **VALUE)["value"], [NAN, NAN])
    with pytest.raises(ValueError, match="Missing monthly keys"):
        prepare_monthly(raw, values="amount", bounds=bounds, gaps="raise", **KEY)
    empty = prepare_monthly(raw, values="amount", groups="group", bounds=bounds, **KEY)
    assert empty.empty and str(empty["month"].dtype) == "period[M]"
    keys = dict(VALUE, groups="group")
    assert monthly_change(empty, **keys).empty
    assert monthly_ewma(empty, halflife=1, **keys).empty
    assert monthly_slope(empty, window=2, **keys).empty
    assert rolling_monthly(empty, window=2, **keys)["complete"].dtype == bool
    assert consecutive_months(empty.assign(ok=False), condition="ok", periods=2, month="month", groups="group").empty
    observed_nan = prepare_monthly(raw_series([NAN]), values="amount", **KEY)
    assert observed_nan["month_observed"].tolist() == [True]
    assert observed_nan["amount"].isna().all()


@pytest.mark.parametrize("bad", [True, float("inf"), -float("inf"), Decimal("1"), "1", 1 + 2j])
def test_numeric_rejections(bad):
    with pytest.raises((TypeError, ValueError), match="real|finite"):
        prepare_monthly(raw_series([bad]), values="amount", **KEY)
    with pytest.raises((TypeError, ValueError), match="real|finite"):
        safe_divide(1, bad)


def test_nullable_and_explicit_numeric_conversion():
    raw = raw_series([1, 2, 3]).assign(amount=pd.array([1, pd.NA, 0], dtype="Int64"))
    grid = prepare_monthly(raw, values="amount", **KEY)
    assert_values(grid["amount"], [1, NAN, 0])
    assert grid["amount"].dtype == "float64"
    strings = raw.assign(amount=["1.25", "purposely invalid", "0"])
    converted = strings.assign(amount=pd.to_numeric(strings["amount"], errors="coerce"))
    assert_values(prepare_monthly(converted, values="amount", **KEY)["amount"], [1.25, NAN, 0])
    denominators = raw.assign(base=pd.array([0.5, -1.5, pd.NA], dtype="Float64"))
    for policy in ("nonzero", "positive"):
        from_cols = safe_divide("amount", "base", df=denominators, denominator_policy=policy)
        from_scalars = [safe_divide(n, d, denominator_policy=policy) for n, d in zip(raw["amount"], denominators["base"])]
        assert_values(from_cols, from_scalars)
    with pytest.raises(TypeError, match="Boolean"):
        consecutive_months(raw, condition="amount", periods=2, **KEY)


def test_validation_and_collisions():
    raw = raw_series([1, 2]).assign(group=["a", None])
    with pytest.raises(ValueError, match="cannot be missing"):
        prepare_monthly(raw, values="amount", groups="group", **KEY)
    mixed = raw.assign(group=["a", 2], kind=["x", "x"])
    with pytest.raises(ValueError, match="sortable"):
        prepare_monthly(mixed, values="amount", groups=["group", "kind"], **KEY)
    with pytest.raises(ValueError, match="reserved"):
        prepare_monthly(raw.assign(month_observed=False), values="month_observed", **KEY)
    with pytest.raises(ValueError, match="Duplicate"):
        prepare_monthly(raw.assign(month=["202401", "2024-01"]), values="amount", **KEY)
    with pytest.raises(ValueError, match="labels must be unique"):
        prepare_monthly(pd.concat([raw, raw[["amount"]]], axis=1), values="amount", **KEY)
    with pytest.raises(ValueError, match="Missing columns"):
        prepare_monthly(raw, values="unknown", **KEY)
    with pytest.raises(ValueError, match="chronological order"):
        prepare_monthly(raw, values="amount", bounds=("202402", "202401"), **KEY)
    with pytest.raises(ValueError, match="first and last"):
        prepare_monthly(raw, values="amount", bounds=("202402",), **KEY)
    with pytest.raises(ValueError, match="gaps"):
        prepare_monthly(raw, values="amount", gaps="skip", **KEY)
    with pytest.raises(ValueError, match="Period"):
        monthly_change(raw.assign(month=["202401", "202402"]), **VALUE)


@pytest.mark.parametrize(
    "calculate,kwargs,error",
    [
        (monthly_change, {"lag": 0}, "lag"),
        (monthly_change, {"denominator_policy": "ignore"}, "denominator_policy"),
        (rolling_monthly, {"window": 0}, "window"),
        (rolling_monthly, {"window": 2, "min_periods": 3}, "min_periods"),
        (rolling_monthly, {"window": 2, "agg": "median"}, "agg"),
        (monthly_ewma, {"halflife": 0}, "halflife"),
        (monthly_ewma, {"halflife": NAN}, "halflife"),
        (monthly_slope, {"window": 1}, "window"),
        (monthly_slope, {"window": 2, "min_periods": 1}, "min_periods"),
    ],
)
def test_invalid_calculation_options(calculate, kwargs, error):
    with pytest.raises(ValueError, match=error):
        calculate(raw_series([1, 2]), **VALUE, **kwargs)


def outputs(frame):
    keys = dict(month="month", groups=["group", "kind"])
    values = dict(keys, value="amount")
    rolling = rolling_monthly(frame, window=2, **values)
    return frame.assign(
        change=monthly_change(frame, **values),
        total=rolling["value"],
        complete=rolling["complete"],
        ewma=monthly_ewma(frame, halflife=1, **values),
        slope=monthly_slope(frame, window=2, **values),
        run=consecutive_months(frame, condition="flag", periods=2, **keys),
    )


def test_shuffle_group_partition_position_and_immutability():
    raw = pd.concat([
        raw_series([2, 3, NAN, 4]).assign(group="a", kind=1, flag=[True, True, False, True]),
        raw_series([2, 3], start="2024-03").assign(group="a", kind=2, flag=True),
        raw_series([5, 0], start="2024-02").assign(group="b", kind=1, flag=True),
    ])
    before = raw.copy(deep=True)
    expected = outputs(raw)
    shuffled = raw.sample(frac=1, random_state=2)
    actual = outputs(shuffled)
    assert actual.index.equals(shuffled.index)
    sort = ["group", "kind", "month"]
    pd.testing.assert_frame_equal(actual.sort_values(sort), expected.sort_values(sort))
    split = pd.concat([outputs(part) for _, part in raw.groupby(["group", "kind"])])
    pd.testing.assert_frame_equal(split.sort_values(sort), expected.sort_values(sort))
    projected = raw.drop(columns="flag")
    preparation = dict(month="month", values="amount", groups=["group", "kind"], bounds=("202401", "202405"))
    together = prepare_monthly(projected, **preparation)
    separate = pd.concat([prepare_monthly(part, **preparation) for _, part in projected.groupby(["group", "kind"])])
    pd.testing.assert_frame_equal(together, separate.reset_index(drop=True))
    pd.testing.assert_frame_equal(raw, before)
    assert expected["run"].tolist() == [False, True, False, False, False, True, False, True]


def test_positive_scale_properties():
    raw = raw_series(range(1, 25))
    scaled = raw.assign(amount=raw["amount"] * 9)

    def changes(frame):
        ttm = rolling_monthly(frame, window=12, **VALUE)["value"]
        sum3 = rolling_monthly(frame, window=3, **VALUE)["value"]
        frame = frame.assign(ttm=ttm, sum3=sum3)
        return [
            monthly_change(frame, **VALUE), monthly_change(frame, lag=12, **VALUE),
            monthly_change(frame, month="month", value="ttm", lag=12),
            monthly_change(frame, month="month", value="sum3", lag=12),
        ]

    assert_values(changes(scaled), changes(raw))
    assert_values(rolling_monthly(scaled, window=12, **VALUE)["value"],
                  rolling_monthly(raw, window=12, **VALUE)["value"] * 9)
    assert_values(monthly_slope(scaled, window=6, **VALUE), monthly_slope(raw, window=6, **VALUE) * 9)
    totals = raw.assign(base=raw["amount"] + 10)[["amount", "base"]]
    assert_values(safe_divide("amount", "base", df=totals * 9), safe_divide("amount", "base", df=totals))
