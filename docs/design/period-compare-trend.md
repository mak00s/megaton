# Monthly period comparisons and trends

Design note for the monthly transforms in `megaton.transform`.

## Scope

The monthly transforms calculate changes, trailing twelve-month totals (TTM),
three-month year-over-year changes (YoY3M), and trends from plain DataFrames or
scalars. The implementation lives in `megaton/transform/monthly.py`, following
the existing table and text transforms. Import the public names from
`megaton.transform`. Use a Result's existing `.df` to pass its DataFrame.

## Public API

| Function and arguments | Return | Operation |
| --- | --- | --- |
| `prepare_monthly(df, *, month, values, groups=None, bounds=None, gaps="keep", closed_through=None, incomplete="drop")` | DataFrame | Normalize month keys, apply a reporting cutoff, and validate or complete each monthly grid. |
| `safe_divide(numerator, denominator, *, df=None, denominator_policy="nonzero")` | float or Series | Divide scalars or two named columns of `df` with an explicit denominator rule. |
| `relative_change(current, previous, *, denominator_policy="nonzero")` | float | Return the fractional change between two scalars. |
| `monthly_change(df, *, month, value, groups=None, lag=1, denominator_policy="nonzero")` | Series | Compare a value with its value exactly `lag` calendar months earlier. |
| `monthly_lag(df, *, month, value, groups=None, lag=1)` | float64 Series | Look up the same group's value exactly `lag` calendar months earlier, allowing gaps in the monthly grid. |
| `rolling_monthly(df, *, month, value, window, groups=None, agg="sum", min_periods=None)` | DataFrame with `value` and `complete` | Return a trailing sum or mean and indicate full window coverage. |
| `monthly_ewma(df, *, month, value, halflife, groups=None)` | Series | Calculate an exponentially weighted moving average in monthly steps. |
| `monthly_slope(df, *, month, value, window, groups=None, min_periods=None)` | Series | Fit a trailing least-squares line and return its slope in units per month. |
| `consecutive_months(df, *, month, condition, periods, groups=None)` | Boolean Series | Detect runs of at least `periods` months satisfying a caller-supplied condition. |

`month`, `value`, and `condition` name columns. `values` accepts one column
name or a sequence. `groups` accepts `None`, one name, or an ordered sequence.
`None` and an empty sequence mean one series. With `df` supplied to
`safe_divide`, both operands are column names. Without it, both operands are
numeric or missing scalars. Changes use `current / previous - 1` with the same
denominator rules as division. A 10% increase is returned as `0.10`.
Flatten MultiIndex columns to unique labels before passing a DataFrame.

`prepare_monthly` returns the group keys, monthly Period column, selected
value columns, and Boolean `month_observed`. Flag mode adds `month_closed`.
The analytical functions require unique monthly Period keys and a continuous
grid. `monthly_lag` also accepts grids with gaps. Results align to the supplied
row positions and index, including repeated index labels. Preparation is where
new rows are added. Input frames are unchanged.

Windows include their ending month. `window`, `lag`, and `periods` are positive
integers up to 1,200 months, inclusive. This catches accidental requests beyond
the intended scope of monthly reporting. A larger value raises `ValueError`
with or without grouping. `min_periods=None` requires `window` valid values.
Explicit minima range from 1 to `window` for sums and means and from 2 to
`window` for slope. NumPy and pandas integer scalars are converted to Python
integers. Boolean and non-integer counts are rejected.
Slope needs at least two calendar slots and uses original month offsets of
valid points. Sums and means use `math.fsum` within each window. Slope centers
on the means of the valid points in the current window.
`complete` means every slot has a value after any caller
imputation. A missing or false condition resets a run. The signal stays true
through subsequent satisfying months.

## Numeric precision

Calculations use float64. Cancellation involving values that differ by 15 or
more orders of magnitude can lose a small residual. Subnormal numbers can
round to zero. For example, the last half-life-1 EWMA of `[1e16, 1, -5e15]`
rounds to `0.0` even though the exact recurrence gives `0.25`.

For `monthly_slope`, regression tests compare results with exact least squares
on at least 300 synthetic windows with nonzero input magnitudes from 1 to
1e9, including missing values and decimals. The tests require relative error
of at most `1e-12` for nonzero reference slopes. The bound covers those test
cases and excludes cancellation between values 15 or more orders of magnitude
apart. Rounding in the individual products can also magnify relative error
when the slope is very close to zero. Extreme slopes can produce infinity or NaN.

A rolling total can overflow to `inf`. Choose how to handle it before
passing that column to `monthly_change`, which rejects infinite inputs.

## Defaults and options

| Case | Default | Options and contract | Reason |
| --- | --- | --- | --- |
| Missing month | Calendar steps, `gaps="keep"` | Insert NaN slots and set `month_observed=False`. `gaps="raise"` reports missing keys within the requested grid. Callers may explicitly fill selected slots after validation. | A missing February still occupies one month. |
| Zero or missing value | Keep them distinct | Zero is a valid observation. An observed row with NaN has `month_observed=True`. Inserted rows have the flag set to false. Callers may fill either case explicitly. | Zero contributes to a complete window. An unknown value reduces coverage. |
| Zero, negative, or missing denominator | `"nonzero"` allows negative denominators | `"positive"` allows strictly positive denominators. Both return NaN for zero, missing denominator, or missing numerator. | Signed quantities and positive-base displays need different rules. |
| In-progress months | With `closed_through`, drop months whose end falls after that date | Supply the inclusive extract cutoff as a local `datetime.date`. A cutoff on month-end closes that month. `incomplete="flag"` requires the cutoff and keeps rows with a Boolean `month_closed`. Filter on it before calculating closed-only metrics. Without a cutoff, no closure status is assumed. | Extracts may lag behind the wall clock. |
| Month labels and boundaries | Normalize to Gregorian `Period[M]` | Accept `"YYYYMM"`, `"YYYY-MM"`, dates, naive datetimes or timestamps, and monthly Periods. Treat naive timestamps as local labels. For aware timestamps, convert to the desired calendar timezone and remove timezone information before preparation. Preparation rejects aware timestamps, invalid or missing labels, and nonmonthly Periods. Callers convert other strings, numeric month codes, and fiscal periods first. | Month boundaries depend on the calendar zone. |
| Short or incomplete windows | Require full rolling and slope windows | Lower `min_periods` for partial values and retain the rolling `complete` flag. The first 11 months of a TTM are incomplete. A 12-month change starts no earlier than month 13 and a full YoY3M at month 15. | Early and partial totals need visible coverage. |
| Unequal group spans | First through last retained month per group | `bounds=(first, last)` sets an inclusive common grid. Apply the gap rule to leading or trailing holes. By default there is no extrapolation before a group appears or after its last row. | Per-group latest months may differ from the common reporting month. |
| EWMA initialization and gaps | Fixed `adjust=False` and `ignore_na=False`, with a positive finite `halflife` in months | Seed at the first valid value. Missing slots consume calendar steps, retain the weighting state, and produce missing output. Use pandas `ewm` directly for other weighting choices. | Monthly decay and the visibility of carried values are separate choices. |
| Duplicate keys and sort order | Raise on duplicate normalized `(groups, month)` keys | Aggregate explicitly before preparation. Preparation sorts by group keys then month and returns a fresh RangeIndex. Calculations return in the supplied grid's row order. | Counts, snapshots, and rates need different duplicate aggregation rules. |
| Numeric types | Accept integer and floating values, including nullable pandas numeric types | Computed values are float64. Recognize `None`, `pd.NA`, and NaN as missing. Reject infinities, Boolean measures, complex values, Decimal, Fraction, and numeric strings. Infinity validation is independent of pandas' missing-value settings. Callers can convert with `pd.to_numeric` and select an error policy. `condition` accepts Boolean values and missing. | Type conversion and precision loss should be explicit. |

Reject missing or ambiguous columns, invalid options or bounds, null group
keys, and collisions with reserved metadata names in preparation. Validate input
keys before clipping the grid. Group keys must support sorting within each key
column. Use observed group tuples only, identified after cutoff filtering and
before trimming to the requested bounds. Drop mode caps the grid at the last
closed month. An empty grouped frame has no tuples to expand. An empty
ungrouped frame with explicit eligible bounds still has a grid, so strict
mode reports missing rows. With no eligible months in the requested range,
return an empty frame with the documented schema.

`drop_current_month_rows` uses the wall-clock current month and retains
unparseable month labels. `select_recent_months` filters from the maximum
observed month. Both remain available for those tasks. Monthly preparation
uses stricter parsing and an extract cutoff. Callers can use
`parse_year_month_series` for legacy label conversion and validate its output.

## Typical caller patterns

The examples use imports from `megaton.transform`, plus
`import pandas as pd`. Counts exclude imports, blank lines, and fences.

| Pattern | Before | After | Composition |
| --- | ---: | ---: | --- |
| P1. Positive-base display | 2 | 2 | Scalar change with a positive base, then caller formatting. |
| P2. Missing-safe arithmetic | 2 | 2 | Scalar division and change with a nonzero base. |
| P3. Three comparisons on a 24-month grid | 14 | 8 | Strict grid, monthly changes, and change of trailing totals. |
| P4. Last two closed months | 4 | 3 | Cutoff, explicit two-month bounds, and monthly change. |
| P5. Grouped trends and signals | 16 | 13 | Rolling statistics, change, EWMA, slope, and run lengths. |

### P1. Positive-base display

Before

```python
rate = (current - previous) / previous if previous > 0 else float("nan")
label = "—" if pd.isna(rate) else f"{rate:.1%}"
```

After

```python
rate = relative_change(current, previous, denominator_policy="positive")
label = "—" if pd.isna(rate) else f"{rate:.1%}"
```

### P2. Missing-safe arithmetic

Before

```python
ratio = n / d if pd.notna(d) and d != 0 else float("nan")
rate = current / previous - 1 if pd.notna(previous) and previous != 0 else float("nan")
```

After

```python
ratio = safe_divide(n, d, denominator_policy="nonzero")
rate = relative_change(current, previous, denominator_policy="nonzero")
```

The reference uses numeric or NaN numerators. The public functions also accept
`None` and `pd.NA` numerators as missing.

### P3. Three comparisons on a 24-month grid

`wide` has a monthly Period index and a column per segment. `end` is the
requested reporting month. The completeness check concerns month rows.

Before

```python
months = pd.period_range(end=end, periods=24, freq="M")
if not months.isin(wide.index).all():
    raise ValueError("Expected all 24 months")
window = wide.reindex(months, fill_value=0)
def change(num, den):
    return num.div(den.where(den.ne(0))).sub(1)
current = window.iloc[-1]
recent = window.iloc[-12:].sum(min_count=12)
prior = window.iloc[:12].sum(min_count=12)
latest = pd.DataFrame({
    "yoy": change(current, window.iloc[-13]),
    "year_total_change": change(recent, prior),
    "mom": change(current, window.iloc[-2]),
})
```

After

```python
grid = prepare_monthly(wide.rename_axis("month").reset_index(), month="month", values=list(wide.columns), bounds=(end - 23, end), gaps="raise")
out = grid.melt("month", value_vars=list(wide.columns), var_name="segment", value_name="amount")
keys = dict(month="month", groups="segment")
out["yoy"] = monthly_change(out, value="amount", lag=12, **keys)
out["ttm"] = rolling_monthly(out, value="amount", window=12, **keys)["value"]
out["mom"] = monthly_change(out, value="amount", **keys)
out["year_total_change"] = monthly_change(out, value="ttm", lag=12, **keys)
latest = out.loc[out["month"].eq(end)].set_index("segment")[["yoy", "year_total_change", "mom"]]
```

After successful validation, the original missing-row fill has no effect.
The example requires 12 valid cells in each total. Use `min_periods=1` to
match a legacy skip-missing total with at least one value. An all-missing
legacy sum of zero can be reproduced by explicitly filling missing cells
after row validation. Validate the shared month index before melting so an
empty source fails the month-presence check too. For long data, decide when
pivoting whether absent segment cells mean zero or unknown.

### P4. Last two closed months

`raw` has unique monthly Period keys. `end` is the last completed month
according to the inclusive `closed_through` date. Take the cutoff's monthly
Period and subtract one month if its end date comes after the cutoff.
A cutoff of March 15 yields February and March 31 yields March.

Before

```python
closed = raw.loc[raw["month"].le(end)].set_index("month")
two = closed.reindex(pd.period_range(end=end, periods=2, freq="M"))["amount"]
base, current = two
rate = current / base - 1 if pd.notna(base) and base != 0 else float("nan")
```

After

```python
two = prepare_monthly(raw, month="month", values="amount", bounds=(end - 1, end),
                      closed_through=closed_through)
rate = monthly_change(two, month="month", value="amount").iloc[-1]
```

If either closed month is absent, the rate is NaN. Taking the last two
available rows agrees when both calendar months are present. Use
`gaps="raise"` to require both month rows.

### P5. Grouped trends and signals

`raw` has `group`, monthly Period `month`, and `amount` columns. The caller
supplies illustrative values `yoy_weight=0.6`, `slope_weight=0.4`, and `yoy_threshold=-0.10` to
reproduce this example. The reference also uses `import numpy as np`.

Before

```python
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
```

After

```python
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
```

These arguments reproduce the reference on contiguous groups after the
caller's numeric conversion, subject to floating-point rounding. When the
true slope is zero, `polyfit` can return a small negative value and trigger
`alert` in the reference. The monthly slope of zero is the mathematically
correct result for that case. The TTM flag measures coverage after imputation.
For new calculations on sparse data, keep the missing slots and values and
use full rolling windows. A gap can change rolling, lag, smoothing, slope,
and run-length outputs. This is an intentional difference from sparse
row-position behavior. For exact legacy replay, use the pandas reference above.

## Additive measures and rates

TTM uses `rolling_monthly(..., window=12, agg="sum")` on additive quantities.
TTM change compares trailing totals 12 months apart and needs 24 complete
months for the first full comparison. YoY3M compares trailing three-month
totals ending 12 months apart.

For CTR or CVR, sum the numerator and denominator separately over the same
window and divide their total columns using `safe_divide`. For partial windows,
mask both component values in any month where either is missing, so their
totals cover the same months. Rates of `1 / 2` and `3 / 10` give an aggregate
rate of `(1 + 3) / (2 + 10) = 1/3`. The simple mean is `0.4`. To compare two
period rates, use `monthly_change` for relative change or subtraction for a
percentage-point difference.

## pandas and dependency choices

| pandas operation | Use and boundary |
| --- | --- |
| `pct_change` | Grouped `pct_change(periods=lag, fill_method=None)` works on a dense grid with invalid comparison bases masked separately. The wrapper adds calendar validation and the shared denominator rule. |
| `rolling` and `ewm` | Use pandas for Boolean rolling counts and dense EWMA. Calculate sums, means, and slopes independently within each window to keep earlier rounding or overflow from affecting later windows. For missing EWMA inputs, evaluate the documented absolute-position weights directly for consistent behavior across pandas versions. |
| `shift(freq=...)` | Shifting a monthly PeriodIndex moves labels for a calendar join. Within a validated dense grid, a grouped positional shift retrieves the same calendar lag. |
| `Grouper`, `asfreq`, `reindex` | `Grouper` bins event rows for caller-defined aggregation. DatetimeIndex `asfreq` can expose gaps. PeriodIndex `asfreq` converts frequency without completing a same-frequency grid. `period_range` and `reindex` build that grid, with preparation handling cutoff and validation per group. |
| Boolean runs and slope | Grouped Boolean rolling sums can detect runs. The helper defines missing-condition semantics. A centered least-squares calculation provides slope with actual calendar offsets and a minimum count. |

Omit public wrappers that only rename pandas calls. Use pandas directly for
aggregation, arbitrary-frequency work, and legacy row-position calculations.

Runtime code uses the declared pandas dependency and Python for the centered
least-squares slope. The compatibility test and the benchmark use the NumPy
that pandas installs to run the `polyfit` reference. A future direct runtime
NumPy import would require a direct declaration in `pyproject.toml`.

Statsmodels offers fitted models, forecasts, and diagnostics. A future
optional model layer could consume the validated monthly grid and own its
own fitting and missing-data contracts. EWMA and local slope require no such
dependency.

## Verification plan

Use synthetic data only. Compare missing masks explicitly and use tolerances
for floating-point results. Run against the oldest declared pandas version
(`pandas>=1.3`) where the supported Python combination permits it.

### Hand-calculated fixtures

| Fixture | Operation | Expected |
| --- | --- | --- |
| Scalars `current=4`, `previous=-2` | Division and change | `-2` and `-3` with nonzero policy. Both NaN with positive policy. |
| Scalars `current=0`, `previous=2` | Division and change | `0` and `-1`. A zero or missing base gives NaN for both. |
| Jan–Apr values `2, 0, absent, 8` | Grid and one-month change | Observed flags `True, True, False, True`. Changes `NaN, -1, NaN, NaN`. |
| Same four months | Two-month sum, full window | Values `NaN, 2, NaN, NaN`. Complete flags `False, True, False, False`. |
| Same four months | Two-month sum, `min_periods=1` | Values `2, 2, 0, 8`, same complete flags. |
| Same four months, Jan–Apr bounds, closed through Apr 20 | Drop and flag | Drop returns Jan–Mar. Flag marks Jan–Mar closed and Apr open. |
| Same four months | Half-life 1 EWMA, two-month slope, and two-month run of values at most 2 | EWMA `2, 1, NaN, 17/3`. The last value is `(0.25 × 1 + 0.5 × 8) / 0.75`. Slope `NaN, -2, NaN, NaN`. Run `False, True, False, False`. |
| Monthly values 1 through 24 | Month 24 | MoM `1/23`, YoY `1`, TTM `222`, prior TTM `78`, TTM change `24/13`, YoY3M `12/11`. |
| Same 24 months | First full values | TTM `78` at month 12. YoY `12` at month 13. YoY3M `6` at month 15. Each is NaN in earlier months. |
| Values `2, 4, 8, 10` | Half-life 1 EWMA with default weights, then three-month slope | EWMA `2, 3, 5.5, 7.75`. Slope `NaN, NaN, 1.75, 2.375`. |
| Values `2, NaN, 8` | Half-life 1 EWMA | `2, NaN, 6`. At the third point, the prior weight is `0.5²` and the new weight is `0.5`. |
| Values `2, NaN, 8` | Three-month slope, `min_periods=2` | `NaN, NaN, 3`, from six units over two calendar steps. |
| Condition `True, True, NA, True, True, True` | Two consecutive months | `False, True, False, False, True, True`. |
| Numerators `1, 3`, denominators `2, 10` | Two-month rate | `1/3`. If the first denominator is missing, a paired partial window gives `3/10`. |
| Values `1e16, 2, 3` | Two-month slope | The last window has slope `1` per month. |
| Values `1e16, 1, -1e16` | Three-month sum and mean | The last window has sum `1` and mean `1/3`. |
| Values `1e308, 1e308, 1` | Two-month sum and mean | The last window has sum `1e308` and mean `5e307` at float64 precision. |

### Reference compatibility

Put the five Before calculations directly into the tests as independent
references. Exercise the documented compatibility settings, including fixed
EWMA weights and calendar lags.

| Pattern | Options and assertions |
| --- | --- |
| P1 | `denominator_policy="positive"`. Compare the rate and display for positive, zero, and negative bases. |
| P2 | `denominator_policy="nonzero"`. Compare division and change for positive, negative, zero, None, and NaN bases. |
| P3 | `bounds=(end - 23, end)`, `gaps="raise"`, `window=12`, `min_periods=12`, lags 1 and 12, nonzero denominator rule. Compare all three segment outputs and verify the missing-row failure. Check zero totals and missing cells under the selected cell policy. |
| P4 | `bounds=(end - 1, end)`, inclusive cutoff, `incomplete="drop"`, `lag=1`, and nonzero denominator rule. Test mid-month and month-end cutoffs, including an open value that would change the answer if included. |
| P5 | Caller coercion and zero fill, `gaps="raise"` on dense groups, rolling minima of 1, lag 12 with a positive base, `halflife=3` with fixed weighting, slope window 6 with minimum 3, and runs of 2 and 3. Compare all trend columns, the score, and the signal for multiple groups. Check the TTM flag independently. For a sparse case, verify strict mode raises and keep mode gives a specified calendar-aligned result that differs from the row-position reference. |

### Edge cases and properties

- Exercise leading, internal, and trailing gaps under shared bounds with both
  gap policies. Include staggered groups, multiple key columns, unobserved
  categorical tuples, empty inputs, and groups entirely outside the bounds.
- Test cutoff and flag modes for historical dates, leap February, month-end,
  rows after the cutoff, and filtering flags before calculation. Confirm drop
  mode cannot synthesize open months under explicit bounds.
- Check every accepted month representation, rejected aware timestamps,
  a caller-side conversion across a month boundary, invalid labels,
  duplicate keys after normalization, missing group keys, and name collisions.
- Check zero versus missing values and both denominator policies for scalars
  and columns. Test nullable numeric input, caller conversion, and rejection
  of Decimal, strings, Boolean measures, and infinities.
- Test full and partial windows, all-missing windows, EWMA initialization and
  absolute missing-position weights, slope at its minimum count,
  and runs broken by false, missing, or a group boundary.
- Shuffle rows and compare keyed outputs, including input-order alignment and
  repeated index labels. Split by group and compare the recombined calculations
  using the same options and bounds. Check input frames remain unchanged.
- Multiply values by a positive constant and verify MoM, YoY, TTM change, and
  YoY3M are invariant within floating tolerance. Scale both rate components
  to check period-rate invariance. Raw totals and slopes scale with the input.
  Caller-defined clipping, scoring, and signals are outside the invariant.

## Documentation

The API reference documents the package exports, signatures, alignment, and
errors. The cookbook shows plain-table calculations and a period rate using
two summed components.
[API reference](../api-reference.md) · [Cookbook](../cookbook.md)

```python
import pandas as pd
from megaton.transform import monthly_change, prepare_monthly, rolling_monthly

raw = pd.DataFrame({"month": pd.period_range("2023-01", periods=24, freq="M"), "amount": range(1, 25)})
grid = prepare_monthly(raw, month="month", values="amount")
grid["mom"] = monthly_change(grid, month="month", value="amount")
grid["yoy"] = monthly_change(grid, month="month", value="amount", lag=12)
grid["ttm"] = rolling_monthly(grid, month="month", value="amount", window=12)["value"]
grid["sum3"] = rolling_monthly(grid, month="month", value="amount", window=3)["value"]
grid["yoy_3m"] = monthly_change(grid, month="month", value="sum3", lag=12)
```

For grouped tables, pass the same `groups` to preparation and calculation.
Show the rolling `complete` flag when displaying partial windows. For CTR,
form `clicks_total` and `impressions_total` over the same window and call
`safe_divide("clicks_total", "impressions_total", df=totals)`.

## Behavior summary

1. The denominator defaults to `"nonzero"`. Choose `"positive"` explicitly.
2. Comparisons, rolling windows, slopes, and runs count calendar months.
3. Rolling calculations return `value` and `complete` together.
4. EWMA masks missing months and retains the weighting state.
5. The public entry points are the plain functions exported by
   `megaton.transform`. The internal module layout follows the existing
   compatibility policy. [Design Notes](../design.md)
