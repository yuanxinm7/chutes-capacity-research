"""Consolidated empirical synthesis (B3d + Gate D): pure statistical and reporting calculations.

Everything here is descriptive and operates on already-completed draws or on
existing account-minute derivatives.  No randomization, filtering or source read
happens in this module.

Conventions (unchanged from rounds 1-4; see ``src/rotation_analysis.py``):

* p99 of a minute series is the ascending order statistic x_(ceil(0.99 n)) over
  every minute **including zero-demand minutes** (x_(19959) of 20,160 for 14 days).
  The busiest-1 % minute set is a separate ranking (ceil(n/100) minutes, larger
  first, ties by earlier minute) and is never used as a capacity statistic.
* Empirical draw quantiles use the same inverse-CDF order statistic x_(ceil(q n)).
* MCSE of a mean is sd(ddof=1)/sqrt(n).
* Two percentage conventions, always labelled:
  - ``reduction_pct_of_real``      = 100 (real - mean_randomized) / real   (primary presentation)
  - ``excess_pct_over_randomized`` = 100 (real - mean_randomized) / mean_randomized   (round-1 continuity)
  Differences between two such percentages are **percentage points** (pp);
  ratios of them are **relative changes**.  Neither is a GPU-capacity saving.
* Paired contrasts are per-draw differences A_i - B_i on identical draw indices;
  the scale for "% of real" is the real (unrandomized) primary value of the
  same metric.
"""

from __future__ import annotations

import math
from typing import Any, Iterable, Mapping, Sequence

from src import b3_convergence as conv
from src.rotation_analysis import order_statistic_quantile

FOURTEEN_DAY_MINUTES = 20_160
P99_INDEX_14D = 19_959


# ---------------------------------------------------------------------------
# Minute-series statistics
# ---------------------------------------------------------------------------


def p99_index(minutes: int) -> int:
    """One-based ascending order-statistic index ceil(0.99 n) (exact integer arithmetic)."""
    if minutes <= 0:
        raise ValueError("minutes must be positive")
    return -(-99 * minutes // 100)


def series_p99(values: Sequence[float]) -> float:
    """x_(ceil(0.99 n)) of the full series, zeros included."""
    ordered = sorted(float(v) for v in values)
    return ordered[p99_index(len(ordered)) - 1]


def series_max(values: Sequence[float]) -> float:
    if not values:
        raise ValueError("empty series")
    return float(max(values))


def busiest_minutes(values: Sequence[float], share: float = 0.01) -> list[int]:
    """Indices of the busiest ceil(n * share) minutes; larger value first, ties by earlier index."""
    n = len(values)
    k = -(-round(share * 10_000) * n // 10_000)
    return sorted(range(n), key=lambda i: (-values[i], i))[:k]


# ---------------------------------------------------------------------------
# Real versus randomized
# ---------------------------------------------------------------------------


def _sd(values: Sequence[float]) -> float:
    n = len(values)
    centre = math.fsum(values) / n
    return math.sqrt(math.fsum((v - centre) ** 2 for v in values) / (n - 1))


def reduction_pct_of_real(real: float, mean_randomized: float) -> float | None:
    return None if real == 0 else 100.0 * (real - mean_randomized) / real


def excess_pct_over_randomized(real: float, mean_randomized: float) -> float | None:
    return None if mean_randomized == 0 else 100.0 * (real - mean_randomized) / mean_randomized


def outcome_summary(real: float, draws: Sequence[float]) -> dict[str, Any]:
    """Real-versus-randomized summary for one outcome (both percentage conventions, labelled)."""
    values = [float(v) for v in draws]
    n = len(values)
    if n < 2:
        raise ValueError("at least two draws are required")
    mean = math.fsum(values) / n
    sd = _sd(values)
    ordered = sorted(values)
    median = ordered[n // 2] if n % 2 else (ordered[n // 2 - 1] + ordered[n // 2]) / 2
    real = float(real)
    return {
        "n_draws": n,
        "real": real,
        "mean_randomized": mean,
        "median_randomized": median,
        "sd_randomized": sd,
        "mcse_mean": sd / math.sqrt(n),
        "mcse_pct_of_real": None if real == 0 else 100.0 * (sd / math.sqrt(n)) / abs(real),
        "p5_randomized": order_statistic_quantile(values, 0.05),
        "p95_randomized": order_statistic_quantile(values, 0.95),
        "real_minus_mean_randomized": real - mean,
        "reduction_pct_of_real": reduction_pct_of_real(real, mean),
        "excess_pct_over_randomized": excess_pct_over_randomized(real, mean),
        "draws_at_or_above_real": sum(v >= real for v in values),
        "fraction_draws_at_or_above_real": sum(v >= real for v in values) / n,
    }


# ---------------------------------------------------------------------------
# Matched paired contrasts
# ---------------------------------------------------------------------------


def aligned(first_ids: Sequence[int], second_ids: Sequence[int]) -> None:
    """Raise unless both experiments carry the same, unique draw identities in the same order."""
    if list(first_ids) != list(second_ids):
        raise ValueError("draw identities are not aligned between the paired experiments")
    if len(set(first_ids)) != len(first_ids):
        raise ValueError("duplicate draw identities")


def paired_contrast(first_ids: Sequence[int], first: Sequence[float], second_ids: Sequence[int], second: Sequence[float],
                    real_scale: float) -> dict[str, Any]:
    """Per-draw A_i - B_i on identical draw identities.

    ``mean_difference_pct_of_real`` = 100 mean(A - B) / real.  Because both
    experiments share the real value, the difference of their reductions is
    ``reduction_A - reduction_B = -mean_difference_pct_of_real`` percentage points.
    """
    aligned(first_ids, second_ids)
    if len(first) != len(first_ids) or len(second) != len(second_ids):
        raise ValueError("values and identities differ in length")
    diffs = [float(a) - float(b) for a, b in zip(first, second)]
    n = len(diffs)
    mean = math.fsum(diffs) / n
    sd = _sd(diffs)
    mcse = sd / math.sqrt(n)
    scale = float(real_scale)
    out = {
        "n_draws": n,
        "mean_difference": mean,
        "sd_difference": sd,
        "mcse_difference": mcse,
        "p5_difference": order_statistic_quantile(diffs, 0.05),
        "p95_difference": order_statistic_quantile(diffs, 0.95),
        "draws_positive": sum(d > 0 for d in diffs),
        "draws_zero": sum(d == 0 for d in diffs),
        "draws_negative": sum(d < 0 for d in diffs),
        "real_scale": scale,
        "mean_difference_pct_of_real": None if scale == 0 else 100.0 * mean / scale,
        "mcse_difference_pct_of_real": None if scale == 0 else 100.0 * mcse / abs(scale),
        "reduction_difference_pp": None if scale == 0 else -100.0 * mean / scale,
    }
    mean_a = math.fsum(float(a) for a in first) / n
    mean_b = math.fsum(float(b) for b in second) / n
    ea, eb = excess_pct_over_randomized(scale, mean_a), excess_pct_over_randomized(scale, mean_b)
    out["excess_difference_pp"] = None if ea is None or eb is None else ea - eb
    return out


# ---------------------------------------------------------------------------
# Percentage points versus relative changes; attenuation
# ---------------------------------------------------------------------------


def percentage_point_difference(first_pct: float, second_pct: float) -> float:
    """first - second, in percentage points."""
    return float(first_pct) - float(second_pct)


def relative_change_pct(new: float, reference: float) -> float | None:
    """100 (new - reference) / |reference|: a relative change, not percentage points."""
    return None if reference == 0 else 100.0 * (float(new) - float(reference)) / abs(float(reference))


def attenuation(real: float, mean_unrestricted: float, mean_constrained: float) -> dict[str, Any]:
    """How much a constrained counterfactual changes the real-versus-randomized contrast.

    * absolute: mean_constrained - mean_unrestricted (demand units);
    * percentage-point: excess_unrestricted - excess_constrained, and the same for reduction;
    * relative: share of the unrestricted excess (or reduction) not retained by the constrained one.
    Positive attenuation means the constrained contrast is smaller.  This is descriptive and
    is not a causal decomposition.
    """
    eu, ec = excess_pct_over_randomized(real, mean_unrestricted), excess_pct_over_randomized(real, mean_constrained)
    ru, rc = reduction_pct_of_real(real, mean_unrestricted), reduction_pct_of_real(real, mean_constrained)
    return {
        "absolute_mean_randomized_difference": float(mean_constrained) - float(mean_unrestricted),
        "excess_unrestricted_pct": eu,
        "excess_constrained_pct": ec,
        "excess_attenuation_pp": None if eu is None or ec is None else eu - ec,
        "excess_relative_attenuation_pct": None if not eu or ec is None else 100.0 * (eu - ec) / eu,
        "reduction_unrestricted_pct": ru,
        "reduction_constrained_pct": rc,
        "reduction_attenuation_pp": None if ru is None or rc is None else ru - rc,
        "reduction_relative_attenuation_pct": None if not ru or rc is None else 100.0 * (ru - rc) / ru,
    }


# ---------------------------------------------------------------------------
# Convergence (unchanged prospective criterion) and labelling
# ---------------------------------------------------------------------------


def convergence_row(values: Sequence[float], scale: float) -> dict[str, Any]:
    """Apply the unchanged B3 criterion (75 -> 100 stability, MCSE_100 <= 0.2 % of |scale|)."""
    evaluation = conv.evaluate(values, scale)
    return {
        "draws": evaluation.draws,
        "mcse": evaluation.precision_mcse,
        "mcse_pct_of_scale": None if evaluation.scale == 0 else 100.0 * evaluation.precision_mcse / evaluation.scale,
        "stability_change": evaluation.stability_change,
        "stability_met": evaluation.stability_met,
        "precision_met": evaluation.precision_met,
        "status": evaluation.status,
        "recommended_total_draws": None if evaluation.met else conv.required_draws(evaluation),
    }


def outcome_class(metric: str, contrast: bool) -> str:
    """Convergence-table class of a monitored metric (e.g. 'input_tokens_p99')."""
    statistic = "max" if metric.endswith("_max") else "p99"
    if contrast:
        return f"paired_{statistic}_contrast"
    return {"input_tokens": "input_p99", "output_tokens": "output_p99", "request_count": "included_request_p99",
            "offered_request_count": "offered_request_p99", "missing_token_request_count": "missing_token_p99"}[
        metric.rsplit("_", 1)[0]] if statistic == "p99" else "max_outcome"


def label(window: str, scenario: str, measure: str, statistic: str) -> tuple[str, str, str, str]:
    return (window, scenario, measure, statistic)


def check_unique_labels(rows: Iterable[Mapping[str, Any]], keys: Sequence[str] = ("window", "scenario", "measure", "statistic")) -> None:
    seen = set()
    for row in rows:
        key = tuple(row[k] for k in keys)
        if key in seen:
            raise ValueError(f"duplicate row label {key}")
        seen.add(key)


# ---------------------------------------------------------------------------
# Rule-margin review (Gate D predeclared rule; thresholds are read, never changed)
# ---------------------------------------------------------------------------


def rule_margins(daily: Sequence[Mapping[str, Any]], half_ratio: float, hourly_range: Sequence[float], longest_zero_run: int,
                 rule: Mapping[str, Any]) -> dict[str, Any]:
    """Observed extreme of every rule statistic next to its threshold (descriptive review only)."""
    def ratios(key):
        return [(daily[i]["day"], daily[i][key] / daily[i - 1][key]) for i in range(1, len(daily)) if daily[i - 1][key]]

    def abs_changes(key):
        return [(daily[i]["day"], daily[i][key] - daily[i - 1][key]) for i in range(1, len(daily))]

    lo, hi = rule["daily_ratio_bounds"]
    out = {}
    for name, key in (("daily_distinct_offered_accounts", "offered_accounts"), ("daily_primary_included_it", "c131_it_tokens")):
        r = ratios(key)
        mn, mx = min(r, key=lambda x: x[1]), max(r, key=lambda x: x[1])
        out[name] = {"bounds": [lo, hi], "min_ratio": mn[1], "min_day": mn[0], "max_ratio": mx[1], "max_day": mx[0],
                     "triggered": mn[1] < lo or mx[1] > hi}
    for name, key, limit in (("daily_top1_primary_it_share", "top1_share_c131_it", rule["daily_top1_share_change"]),
                             ("daily_jointly_missing_rate", "jointly_missing_rate", rule["daily_missing_rate_change"])):
        c = abs_changes(key)
        big = max(c, key=lambda x: abs(x[1]))
        out[name] = {"limit_abs_change": limit, "largest_abs_change": abs(big[1]), "signed_change": big[1], "day": big[0],
                     "fraction_of_limit": abs(big[1]) / limit, "triggered": abs(big[1]) > limit}
    hl, hh = rule["half_account_ratio_bounds"]
    out["half_distinct_account_ratio"] = {"bounds": [hl, hh], "value": half_ratio, "triggered": not hl <= half_ratio <= hh}
    sl, sh = rule["hourly_step_ratio_bounds"]
    out["hourly_account_step"] = {"bounds": [sl, sh], "observed_range": list(hourly_range),
                                  "triggered": hourly_range[0] < sl or hourly_range[1] > sh}
    out["zero_offered_run"] = {"limit_minutes": rule["max_zero_offered_run_minutes"], "longest_minutes": longest_zero_run,
                               "triggered": longest_zero_run > rule["max_zero_offered_run_minutes"]}
    return out


def drift_summary(daily: Sequence[Mapping[str, Any]], split_day_index: int) -> dict[str, Any]:
    """Mean of selected daily statistics before / after a split day (descriptive, not a rule)."""
    keys = ("top1_share_c131_it", "effective_accounts_c131_it", "effective_accounts_offered", "offered_accounts", "c131_it_tokens",
            "offered_requests", "jointly_missing_rate")
    before, after = daily[:split_day_index], daily[split_day_index:]
    out = {"split_day": daily[split_day_index]["day"], "days_before": len(before), "days_after": len(after)}
    for k in keys:
        b = math.fsum(d[k] for d in before) / len(before)
        a = math.fsum(d[k] for d in after) / len(after)
        out[k] = {"mean_before": b, "mean_after": a, "after_over_before": a / b if b else None}
    return out


def hhi_floor_from_top1(top1_share: float) -> float:
    """Upper bound on effective accounts implied by the largest share alone: 1 / top1^2."""
    return 1.0 / (top1_share * top1_share)


# ---------------------------------------------------------------------------
# Missingness from minute series
# ---------------------------------------------------------------------------


def busiest_missing(offered: Sequence[float], missing: Sequence[float], ranking: Sequence[float]) -> dict[str, Any]:
    """Jointly-missing rate inside / outside the busiest-1 % minutes of ``ranking``."""
    if not (len(offered) == len(missing) == len(ranking)):
        raise ValueError("series lengths differ")
    inside = set(busiest_minutes(ranking))
    o_in = math.fsum(offered[i] for i in inside)
    m_in = math.fsum(missing[i] for i in inside)
    o_out = math.fsum(offered) - o_in
    m_out = math.fsum(missing) - m_in
    return {"busiest_minutes": len(inside), "inside_rate": m_in / o_in if o_in else None,
            "outside_rate": m_out / o_out if o_out else None, "inside_offered": o_in, "inside_missing": m_in}


def busiest_overlap(first: Sequence[float], second: Sequence[float]) -> int:
    return len(set(busiest_minutes(first)) & set(busiest_minutes(second)))
