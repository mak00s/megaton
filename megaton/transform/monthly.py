"""Calendar-aligned comparisons and trends for monthly pandas tables."""

from __future__ import annotations

import re
from calendar import monthrange
from collections.abc import Hashable, Iterator, Sequence
from datetime import date, datetime
from functools import lru_cache
from itertools import groupby
from math import exp2, expm1, fsum, isinf, isnan, log
from operator import itemgetter
from sys import float_info

import pandas as pd
from pandas.api import types as ptypes

_MONTH = pd.PeriodDtype("M")
_MAX_MONTHS = 1200
_SLOPE_SCALE = 2.0**31
_SLOPE_SCALE_DOWN = 2.0**-31
_SLOPE_OVERFLOW_LIMIT = float_info.max * _SLOPE_SCALE_DOWN
_RESERVED = {"month_observed", "month_closed"}
_MONTH_LABEL = re.compile(r"[0-9]{4}-?(?:0[1-9]|1[0-2])")
Columns = str | Sequence[Hashable]


def _names(columns: Columns | None) -> list[Hashable]:
    if columns is None:
        return []
    return [columns] if isinstance(columns, str) else list(columns)


def _require_columns(df: pd.DataFrame, columns: list[Hashable]) -> None:
    if isinstance(df.columns, pd.MultiIndex):
        raise ValueError("Flatten MultiIndex columns before passing the DataFrame")
    if not df.columns.is_unique:
        raise ValueError("Input column labels must be unique")
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise ValueError(f"Missing columns: {missing}")


def _option(value: str, options: tuple[str, ...], name: str) -> None:
    if value not in options:
        raise ValueError(f"{name} must be one of {options}")


def _integer(value: int, name: str, minimum: int = 1) -> int:
    if not ptypes.is_integer(value):
        raise ValueError(f"{name} must be an integer >= {minimum}")
    value = int(value)
    if value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    if value > _MAX_MONTHS:
        raise ValueError(f"{name} must be <= {_MAX_MONTHS} months")
    return value


def _window_limits(window: int, min_periods: int | None, least: int) -> tuple[int, int]:
    window = _integer(window, "window", least)
    minimum = window if min_periods is None else _integer(min_periods, "min_periods", least)
    if minimum > window:
        raise ValueError("min_periods cannot exceed window")
    return window, minimum


def _month_label(value: object) -> pd.Period:
    if isinstance(value, pd.Period) and value.freqstr == "M":
        return value
    if value is pd.NaT:
        raise ValueError("Month labels cannot be missing")
    if isinstance(value, datetime) and value.utcoffset() is not None:
        raise ValueError("Convert timezone-aware timestamps to timezone-naive local months first")
    if isinstance(value, date):
        return pd.Period(year=value.year, month=value.month, freq="M")
    if isinstance(value, str) and _MONTH_LABEL.fullmatch(value):
        year = int(value[:4])
        if year:
            return pd.Period(year=year, month=int(value[-2:]), freq="M")
    raise ValueError(f"Invalid month label {value!r}; use YYYYMM, YYYY-MM, a date, or Period[M]")


def _check_missing_months(months: pd.Series) -> None:
    if months.isna().any():
        raise ValueError("Month labels cannot be missing")


def _normalize_months(months: pd.Series) -> pd.Series:
    _check_missing_months(months)
    if isinstance(months.dtype, pd.DatetimeTZDtype):
        raise ValueError("Convert timezone-aware timestamps to timezone-naive local months first")
    if months.dtype == _MONTH:
        return months
    if ptypes.is_datetime64_any_dtype(months.dtype):
        return months.dt.to_period("M")
    return pd.Series((_month_label(value) for value in months), index=months.index, dtype=_MONTH)


def _number(value: object, name: Hashable) -> float:
    if value is None or value is pd.NA:
        return float("nan")
    if not (ptypes.is_integer(value) or ptypes.is_float(value)):
        raise TypeError(f"{name!r} must contain real integer or floating-point values")
    try:
        number = float(value)
    except OverflowError as exc:
        raise ValueError(f"{name!r} must contain finite float64 values or missing values") from exc
    if isinf(number):
        raise ValueError(f"{name!r} must contain finite values or missing values")
    return number


def _numbers(values: pd.Series) -> pd.Series:
    if ptypes.is_integer_dtype(values.dtype) or ptypes.is_float_dtype(values.dtype):
        numbers = values.astype("float64")
        if (abs(numbers.to_numpy()) == float("inf")).any():
            raise ValueError(f"{values.name!r} must contain finite values or missing values")
        return numbers
    return pd.Series(
        (_number(value, values.name) for value in values),
        index=values.index,
        name=values.name,
        dtype="float64",
    )


def _sort_grid(frame: pd.DataFrame, month: Hashable, group_columns: list[Hashable]) -> pd.DataFrame:
    keys = [*group_columns, month]
    for key in group_columns:
        column = frame[key]
        if column.isna().any():
            raise ValueError(f"Group key {key!r} cannot be missing")
        if ptypes.infer_dtype(column, skipna=True).startswith("mixed"):
            try:
                sorted(column.unique())
            except TypeError as exc:
                raise ValueError(f"Group key {key!r} must be sortable") from exc
    if frame.duplicated(keys).any():
        raise ValueError("Duplicate (groups, month) rows; aggregate to one row per month first")
    return frame.sort_values(keys)


def _group_codes(frame: pd.DataFrame, groups: list[Hashable]) -> pd.Series | None:
    if not groups:
        return None
    return frame.groupby(groups, sort=False, observed=True).ngroup()


def _has_gaps(months: pd.Series, codes: pd.Series | None) -> bool:
    gaps = months.astype("int64").diff().gt(1)
    return bool(gaps.any() if codes is None else (gaps & codes.eq(codes.shift())).any())


def _last_closed(cutoff: date) -> pd.Period:
    if isinstance(cutoff, datetime) or not isinstance(cutoff, date):
        raise TypeError("closed_through must be a datetime.date")
    current = _month_label(cutoff)
    return current if cutoff.day == monthrange(cutoff.year, cutoff.month)[1] else current - 1


def _grid_rows(
    frame: pd.DataFrame,
    month: Hashable,
    groups: list[Hashable],
    limits: tuple[pd.Period, pd.Period] | None,
) -> pd.DataFrame:
    if limits is None:
        if groups:
            spans = frame.groupby(groups, sort=False, observed=True)[month].agg(["min", "max"])
            first, last = spans["min"], spans["max"]
            keys = spans.index.to_frame(index=False)
        else:
            first = pd.Series([frame[month].min()], dtype=_MONTH)
            last = pd.Series([frame[month].max()], dtype=_MONTH)
            keys = pd.DataFrame(index=pd.RangeIndex(1))
    else:
        keys = frame[groups].drop_duplicates().reset_index(drop=True) if groups else pd.DataFrame(
            index=pd.RangeIndex(1)
        )
        first = pd.Series(limits[0], index=keys.index, dtype=_MONTH)
        last = pd.Series(limits[1], index=keys.index, dtype=_MONTH)
    starts = first.astype("int64").reset_index(drop=True)
    lengths = last.astype("int64").reset_index(drop=True) - starts + 1
    repeated = keys.loc[keys.index.repeat(lengths)].reset_index(drop=True)
    offsets = pd.RangeIndex(len(repeated)) - lengths.cumsum().shift(fill_value=0).repeat(lengths).to_numpy()
    ordinals = starts.repeat(lengths).to_numpy() + offsets
    repeated[month] = pd.arrays.PeriodArray(ordinals.to_numpy(), dtype=_MONTH)
    return repeated


def prepare_monthly(
    df: pd.DataFrame,
    *,
    month: Hashable,
    values: Columns,
    groups: Columns | None = None,
    bounds: tuple[object, object] | None = None,
    gaps: str = "keep",
    closed_through: date | None = None,
    incomplete: str = "drop",
) -> pd.DataFrame:
    """Return a sorted monthly grid with observation and optional closure flags."""
    _option(gaps, ("keep", "raise"), "gaps")
    _option(incomplete, ("drop", "flag"), "incomplete")
    if incomplete == "flag" and closed_through is None:
        raise ValueError("incomplete='flag' requires closed_through")
    closed = _last_closed(closed_through) if closed_through is not None else None
    limits = None
    if bounds is not None:
        if not isinstance(bounds, (tuple, list)) or len(bounds) != 2:
            raise ValueError("bounds must contain a first and last month")
        first, last = map(_month_label, bounds)
        if first > last:
            raise ValueError("bounds must be in chronological order")
        if incomplete == "drop" and closed is not None:
            last = min(last, closed)
        limits = (first, last)

    group_columns = _names(groups)
    value_columns = _names(values)
    keys = [*group_columns, month]
    columns = [*keys, *value_columns]
    _require_columns(df, columns)
    if len(set(columns)) != len(columns) or _RESERVED.intersection(columns):
        raise ValueError("Selected columns must be distinct and cannot use reserved metadata names")

    frame = df[columns].reset_index(drop=True)
    frame[month] = _normalize_months(frame[month])
    for column in value_columns:
        frame[column] = _numbers(frame[column])
    frame = _sort_grid(frame, month, group_columns)
    if incomplete == "drop" and closed is not None:
        frame = frame.loc[frame[month].le(closed)]
    frame = frame.assign(month_observed=True)

    empty = (limits is not None and limits[0] > limits[1]) or (
        frame.empty and (limits is None or bool(group_columns))
    )
    if empty:
        frame = frame.iloc[:0]
    elif limits is not None or _has_gaps(frame[month], _group_codes(frame, group_columns)):
        grid = _grid_rows(frame, month, group_columns, limits)
        frame = grid.merge(frame, on=keys, how="left", sort=False)
        frame["month_observed"] = frame["month_observed"].eq(True)
        missing = ~frame["month_observed"]
        if gaps == "raise" and missing.any():
            examples = frame.loc[missing, keys].head().to_dict("records")
            raise ValueError(f"Missing monthly keys (up to five shown): {examples}")

    if incomplete == "flag":
        frame = frame.assign(month_closed=frame[month].le(closed))
    return frame.reset_index(drop=True)


def _divide_series(numerator: pd.Series, denominator: pd.Series, policy: str) -> pd.Series:
    valid = denominator.ne(0) if policy == "nonzero" else denominator.gt(0)
    return numerator.div(denominator.where(valid))


def safe_divide(
    numerator: object,
    denominator: object,
    *,
    df: pd.DataFrame | None = None,
    denominator_policy: str = "nonzero",
) -> float | pd.Series:
    """Divide scalars or named columns, returning NaN for an invalid base."""
    _option(denominator_policy, ("nonzero", "positive"), "denominator_policy")
    if df is not None:
        _require_columns(df, [numerator, denominator])
        return _divide_series(_numbers(df[numerator]), _numbers(df[denominator]), denominator_policy)
    n = _number(numerator, "numerator")
    d = _number(denominator, "denominator")
    if isnan(d) or d == 0 or (denominator_policy == "positive" and d < 0):
        return float("nan")
    return n / d


def relative_change(current: object, previous: object, *, denominator_policy: str = "nonzero") -> float:
    """Return fractional change between two scalar observations."""
    return safe_divide(current, previous, denominator_policy=denominator_policy) - 1


def _monthly_grid(
    df: pd.DataFrame, month: Hashable, groups: Columns | None, value: Hashable
) -> tuple[pd.DataFrame, pd.Series | None]:
    group_columns = _names(groups)
    keys = [*group_columns, month]
    if len(set(keys)) != len(keys) or value in keys:
        raise ValueError("Month, group, and value columns must be distinct")
    columns = [*keys, value]
    _require_columns(df, columns)
    _check_missing_months(df[month])
    if df[month].dtype != _MONTH:
        raise ValueError("Month column must have dtype Period[M]; use prepare_monthly first")
    frame = _sort_grid(df[columns].reset_index(drop=True), month, group_columns)
    return frame, _group_codes(frame, group_columns)


def _grid_values(
    df: pd.DataFrame, month: Hashable, groups: Columns | None, value: Hashable
) -> tuple[pd.Series, pd.Series | None]:
    frame, codes = _monthly_grid(df, month, groups, value)
    if _has_gaps(frame[month], codes):
        raise ValueError("Monthly grid has gaps; use prepare_monthly first")
    return frame[value], codes


def _aligned(result: pd.Series, positions: pd.Index, index: pd.Index) -> pd.Series:
    return pd.Series(result.to_numpy(), index=positions).reindex(pd.RangeIndex(len(index))).set_axis(index)


def monthly_change(
    df: pd.DataFrame, *, month: Hashable, value: Hashable, groups: Columns | None = None,
    lag: int = 1, denominator_policy: str = "nonzero",
) -> pd.Series:
    """Compare with the same group's value exactly lag calendar months ago."""
    lag = _integer(lag, "lag")
    _option(denominator_policy, ("nonzero", "positive"), "denominator_policy")
    raw, codes = _grid_values(df, month, groups, value)
    current = _numbers(raw)
    previous = current.shift(lag) if codes is None else current.groupby(codes, sort=False).shift(lag)
    return _aligned(_divide_series(current, previous, denominator_policy) - 1, raw.index, df.index)


def monthly_lag(
    df: pd.DataFrame, *, month: Hashable, value: Hashable, groups: Columns | None = None,
    lag: int = 1,
) -> pd.Series:
    """Return the same group's value exactly lag calendar months ago, if present."""
    lag = _integer(lag, "lag")
    frame, codes = _monthly_grid(df, month, groups, value)
    current = _numbers(frame[value])
    months = pd.PeriodIndex(frame[month])
    try:
        earlier = months - lag
    except OverflowError:
        # Map out-of-range targets to the NaT ordinal without overflowing int64.
        ordinals = months.asi8.clip(pd.NaT.value + lag, None) - lag
        earlier = pd.PeriodIndex(pd.arrays.PeriodArray(ordinals, dtype=_MONTH))
    if codes is None:
        previous = current.set_axis(months).reindex(earlier)
    else:
        keys = pd.MultiIndex.from_arrays([codes, months])
        targets = pd.MultiIndex.from_arrays([codes, earlier])
        previous = current.set_axis(keys).reindex(targets)
    return _aligned(previous, frame.index, df.index)


def _rolling(data, codes: pd.Series | None, window: int, min_periods: int):
    if codes is not None:
        data = data.groupby(codes, sort=False)
    return data.rolling(window, min_periods=min_periods)


def _windows(series: pd.Series, codes: pd.Series | None, window: int) -> Iterator[list[float]]:
    if codes is None:
        groups = (series.tolist(),)
    else:
        grouped_rows = groupby(zip(codes, series), key=itemgetter(0))
        groups = ([value for _, value in rows] for _, rows in grouped_rows)
    for values in groups:
        for end in range(1, len(values) + 1):
            yield values[max(0, end - window):end]


def _sum_window(values: list[float], divisor: int) -> float:
    try:
        return fsum(values) / divisor
    except OverflowError:
        # A power-of-two scale leaves room for every intermediate sum.
        scale = 1 << len(values).bit_length()
        return fsum(value / scale for value in values) / divisor * scale


def rolling_monthly(
    df: pd.DataFrame, *, month: Hashable, value: Hashable, window: int,
    groups: Columns | None = None, agg: str = "sum", min_periods: int | None = None,
) -> pd.DataFrame:
    """Return trailing values and a flag indicating every slot has a value."""
    window, minimum = _window_limits(window, min_periods, 1)
    _option(agg, ("sum", "mean"), "agg")
    raw, codes = _grid_values(df, month, groups, value)
    values = []
    complete = []
    for slots in _windows(_numbers(raw), codes, window):
        observed = [value for value in slots if not isnan(value)]
        count = len(observed)
        divisor = count if agg == "mean" else 1
        values.append(_sum_window(observed, divisor) if count >= minimum else float("nan"))
        complete.append(count == window)
    return pd.DataFrame({
        "value": _aligned(pd.Series(values, dtype="float64"), raw.index, df.index),
        "complete": _aligned(pd.Series(complete, dtype=bool), raw.index, df.index),
    })


def _ewma_absolute(series: pd.Series, half: float, alpha: float) -> pd.Series:
    # Preserve the documented absolute-position weights across pandas versions.
    result = []
    previous = float("nan")
    last = -1
    for position, value in enumerate(series):
        if pd.isna(value):
            result.append(value)
            continue
        if last < 0:
            previous = value
        else:
            old_weight = exp2(-(position - last) / half)
            total_weight = old_weight + alpha
            previous = old_weight / total_weight * previous + alpha / total_weight * value
        last = position
        result.append(previous)
    return pd.Series(result, index=series.index, dtype="float64")


def monthly_ewma(
    df: pd.DataFrame, *, month: Hashable, value: Hashable, halflife: float,
    groups: Columns | None = None,
) -> pd.Series:
    """Smooth each series with a monthly half-life and mask missing inputs."""
    half = _number(halflife, "halflife")
    if pd.isna(half) or half <= 0:
        raise ValueError("halflife must be positive and finite")
    raw, codes = _grid_values(df, month, groups, value)
    series = _numbers(raw)
    alpha = -expm1(-log(2) / half)
    data = series if codes is None else series.groupby(codes, sort=False)
    if not series.hasnans and alpha >= float_info.min:
        smoothed = data.ewm(alpha=alpha, adjust=False, ignore_na=False).mean()
    elif codes is None:
        smoothed = _ewma_absolute(series, half, alpha)
    else:
        smoothed = data.transform(_ewma_absolute, half, alpha)
    return _aligned(smoothed, raw.index, df.index)


def _slope_terms(offsets):
    count = len(offsets)
    total = int(offsets.sum())
    return count * offsets - total, count * int(offsets.dot(offsets)) - total**2


@lru_cache(maxsize=128)
def _slope_offsets(size: int):
    return pd.RangeIndex(size).to_numpy(dtype="int64")


@lru_cache(maxsize=128)
def _dense_slope_terms(size: int):
    return _slope_terms(_slope_offsets(size))


def _slope_window(values) -> float:
    low = values.min()
    if isnan(low):
        present = values == values  # Only NaN compares unequal to itself in this float64 array.
        weights, denominator = _slope_terms(_slope_offsets(len(values))[present])
        values = values[present]
        low = values.min()
    else:
        weights, denominator = _dense_slope_terms(len(values))
    high = values.max()
    if low == high:
        return 0.0

    # At most 1,200 products each have weights smaller than 1,200 squared.
    # Power-of-two scaling leaves room for their sum without rounding the weights.
    if max(abs(low), abs(high)) > _SLOPE_OVERFLOW_LIMIT:
        return (fsum(memoryview(weights * (values * _SLOPE_SCALE_DOWN))) / denominator) * _SLOPE_SCALE
    return fsum(memoryview(weights * values)) / denominator


def _slope_sums(products):
    # Fold pairs into their rounded sum and rounding residual. Both are passed
    # to fsum, with zeros removed to reduce the work of boxing long rows.
    head = products
    for _ in range(4):
        pairs = head.shape[1] // 2
        left, right = head[:, :pairs], head[:, pairs:2 * pairs]
        high = left + right
        moved = high - left
        right[:] = (left - (high - moved)) + (right - moved)
        left[:] = high
        head = left
    nonzero = products != 0
    terms = memoryview(products[nonzero])
    first = 0
    for last in nonzero.sum(axis=1).cumsum():
        yield fsum(terms[first:last])
        first = last


def _window_moments(data, start, end):
    # Measure each batch's prefix sums in local integers, then shift them to
    # each window's start. The coordinates never extend over the whole series.
    origin = int(start[0])
    segment = data[origin:int(end[-1]) + 1]
    offsets = _slope_offsets(len(segment))
    observed = segment == segment
    start, end = start - origin, end - origin
    before = (start - 1).clip(0, None)

    def sum_between(terms):
        accumulated = terms.cumsum()
        return accumulated[end] - accumulated[before] * (start > 0)

    count = sum_between(observed)
    total = sum_between(observed * offsets)
    squares = sum_between(observed * offsets**2)
    return count, total - count * start, squares - 2 * start * total + count * start**2


def _long_slopes(series: pd.Series, codes: pd.Series | None, window: int, minimum: int) -> pd.Series:
    data = series.to_numpy()
    positions = pd.RangeIndex(len(data)).to_numpy(dtype="int64")
    group_start = None
    if codes is not None:
        by_group = pd.Series(positions, index=series.index).groupby(codes, sort=False)
        group_start = by_group.transform("first").to_numpy()
    offsets = _slope_offsets(window)
    slopes = []
    for end in (positions[first:first + 128] for first in range(0, len(data), 128)):
        first_in_group = 0 if group_start is None else group_start[end]
        start = (end - window + 1).clip(first_in_group, None)
        count, total, squares = _window_moments(data, start, end)
        result = [float("nan")] * len(end)
        ready = count >= minimum
        if ready.any():
            rows = start[ready, None] + offsets
            values = data[rows.clip(None, len(data) - 1)]
            present = (rows <= end[ready, None]) & (values == values)
            low = values.min(axis=1, where=present, initial=float("inf"))
            high = values.max(axis=1, where=present, initial=-float("inf"))
            large = (abs(low) > _SLOPE_OVERFLOW_LIMIT) | (abs(high) > _SLOPE_OVERFLOW_LIMIT)
            values[large] *= _SLOPE_SCALE_DOWN
            values[~present | (low == high)[:, None]] = 0.0
            if present.all():
                weights, denominator = _dense_slope_terms(window)
                products = values * weights
                denominators = (denominator for _ in values)
            else:
                count, total, squares = count[ready], total[ready], squares[ready]
                products = (count[:, None] * offsets - total[:, None]) * values
                denominators = count * squares - total**2
            for row, numerator, denominator, scaled in zip(
                ready.nonzero()[0], _slope_sums(products), denominators, large
            ):
                result[row] = (numerator / int(denominator)) * (_SLOPE_SCALE if scaled else 1.0)
        slopes.extend(result)
    return pd.Series(slopes, dtype="float64")


def monthly_slope(
    df: pd.DataFrame, *, month: Hashable, value: Hashable, window: int,
    groups: Columns | None = None, min_periods: int | None = None,
) -> pd.Series:
    """Fit a trailing least-squares slope using original calendar offsets."""
    window, minimum = _window_limits(window, min_periods, 2)
    raw, codes = _grid_values(df, month, groups, value)
    series = _numbers(raw)
    if window >= 256 and len(series) >= window:
        slope = _long_slopes(series, codes, window, minimum)
    else:
        slope = _rolling(series, codes, window, minimum).apply(_slope_window, raw=True)
    return _aligned(slope, raw.index, df.index)


def consecutive_months(
    df: pd.DataFrame, *, month: Hashable, condition: Hashable, periods: int,
    groups: Columns | None = None,
) -> pd.Series:
    """Mark months ending a run of at least periods true observations."""
    periods = _integer(periods, "periods")
    raw, codes = _grid_values(df, month, groups, condition)
    if not ptypes.is_bool_dtype(raw.dtype) and not raw.dropna().map(ptypes.is_bool).all():
        raise TypeError("condition must contain Boolean values or missing values")
    flags = raw.astype("boolean").fillna(False)
    counts = _rolling(flags, codes, periods, periods).sum()
    return _aligned(counts.eq(periods), raw.index, df.index)
