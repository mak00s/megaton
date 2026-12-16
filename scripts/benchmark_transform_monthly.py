"""Measure the P5 reference and monthly transforms on synthetic data."""

import argparse
import gc
import json
from pathlib import Path
import resource
from statistics import median
import subprocess
import sys
from time import perf_counter

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from megaton.transform import (  # noqa: E402
    consecutive_months,
    monthly_change,
    monthly_ewma,
    monthly_slope,
    prepare_monthly,
    rolling_monthly,
)


def synthetic_input(groups):
    months = pd.period_range("2020-01", periods=60, freq="M")
    rng = np.random.default_rng(42)
    return pd.DataFrame({
        "group": np.repeat(np.arange(groups), len(months)),
        "month": pd.PeriodIndex(np.tile(months, groups), freq="M"),
        "amount": rng.integers(0, 100, size=groups * len(months)).astype(float),
    }).sample(frac=1, random_state=13, ignore_index=True)


def before(raw):
    out = raw.sort_values(["group", "month"]).copy()
    out["amount"] = pd.to_numeric(out["amount"], errors="coerce").fillna(0)
    series = out.groupby("group")["amount"]
    out["ttm"] = series.transform(lambda s: s.rolling(12, min_periods=1).sum())
    out["sum3"] = series.transform(lambda s: s.rolling(3, min_periods=1).sum())
    prior = out.groupby("group")["sum3"].shift(12)
    out["yoy_3m"] = out["sum3"].div(prior.where(prior.gt(0))).sub(1)
    out["ewma"] = series.transform(lambda s: s.ewm(halflife=3, adjust=False).mean())
    out["slope"] = out.groupby("group")["ewma"].transform(
        lambda s: s.rolling(6, min_periods=3).apply(
            lambda y: np.polyfit(range(len(y)), y, 1)[0], raw=True
        )
    )
    mean12 = series.transform(lambda s: s.rolling(12, min_periods=1).mean())
    out["slope_norm"] = out["slope"].div(mean12.clip(lower=1))
    out["trend_score"] = 0.6 * out["yoy_3m"].fillna(0) + 0.4 * out["slope_norm"].fillna(0)
    low = out["yoy_3m"].lt(-0.10).groupby(out["group"]).transform(lambda s: s.rolling(2).sum().eq(2))
    falling = out["slope"].lt(0).groupby(out["group"]).transform(lambda s: s.rolling(3).sum().eq(3))
    out["alert"] = low | falling
    return out


def after(raw):
    keys = dict(month="month", groups="group")
    clean = raw.assign(amount=pd.to_numeric(raw["amount"], errors="coerce").fillna(0))
    out = prepare_monthly(clean, values="amount", gaps="raise", **keys)
    ttm = rolling_monthly(out, value="amount", window=12, min_periods=1, **keys)
    out = out.assign(
        ttm=ttm["value"],
        ttm_complete=ttm["complete"],
        sum3=rolling_monthly(out, value="amount", window=3, min_periods=1, **keys)["value"],
    )
    out["yoy_3m"] = monthly_change(out, value="sum3", lag=12, denominator_policy="positive", **keys)
    out["ewma"] = monthly_ewma(out, value="amount", halflife=3, **keys)
    out["slope"] = monthly_slope(out, value="ewma", window=6, min_periods=3, **keys)
    mean12 = rolling_monthly(out, value="amount", window=12, agg="mean", min_periods=1, **keys)["value"]
    out["slope_norm"] = out["slope"].div(mean12.clip(lower=1))
    out["trend_score"] = 0.6 * out["yoy_3m"].fillna(0) + 0.4 * out["slope_norm"].fillna(0)
    out = out.assign(low=out["yoy_3m"].lt(-0.10), falling=out["slope"].lt(0))
    out["alert"] = consecutive_months(out, condition="low", periods=2, **keys) | consecutive_months(
        out, condition="falling", periods=3, **keys
    )
    return out


def measure_one(method, groups):
    raw = synthetic_input(groups)
    gc.collect()
    work = before if method == "before" else after
    started = perf_counter()
    result = work(raw)
    elapsed = perf_counter() - started
    # macOS reports bytes; Linux reports KiB.
    unit = 1 if sys.platform == "darwin" else 1024
    peak_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * unit / 1024**2
    return {"seconds": elapsed, "peak_mib": peak_mib, "rows": len(result)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=3, help="fresh processes per method and size")
    parser.add_argument("--groups", type=int, nargs="+", default=[50, 500, 5000])
    parser.add_argument("--case", choices=("before", "after"), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.repeat < 1 or any(groups < 1 for groups in args.groups):
        parser.error("repeat and group counts must be positive")
    if args.case is not None:
        if len(args.groups) != 1:
            parser.error("a single case needs one group count")
        print(json.dumps(measure_one(args.case, args.groups[0])))
        return

    print(f"pandas {pd.__version__}, NumPy {np.__version__}, {args.repeat} repeats per case", flush=True)
    print("| Groups | Rows | Before (s) | After (s) | After / Before | Before peak MiB | After peak MiB |", flush=True)
    print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: |", flush=True)
    for groups in args.groups:
        results = {"before": [], "after": []}
        for _ in range(args.repeat):
            for method, samples in results.items():
                output = subprocess.check_output(
                    [sys.executable, "-B", __file__, "--case", method, "--groups", str(groups)],
                    text=True,
                )
                samples.append(json.loads(output))
        before_time = median(item["seconds"] for item in results["before"])
        after_time = median(item["seconds"] for item in results["after"])
        before_peak = max(item["peak_mib"] for item in results["before"])
        after_peak = max(item["peak_mib"] for item in results["after"])
        assert all(item["rows"] == groups * 60 for samples in results.values() for item in samples)
        print(
            f"| {groups:,} | {groups * 60:,} | {before_time:.3f} | {after_time:.3f} | "
            f"{after_time / before_time:.2f} | {before_peak:.1f} | {after_peak:.1f} |",
            flush=True,
        )


if __name__ == "__main__":
    main()
