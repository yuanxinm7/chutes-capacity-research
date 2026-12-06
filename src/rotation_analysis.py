"""Descriptive summaries and convergence checks for completed rotation draws.

All functions are pure and operate on per-draw outcome lists.  They implement
only the previously documented reporting rules:

* Empirical percentiles use the same inverse-CDF order statistic as p99:
  ``x_(ceil(q * n))`` on ascending values (1-indexed).  The median is reported
  both as that order statistic (q = 0.5) and as the conventional midpoint
  average; for n = 100 they are the 50th value and the mean of the 50th/51st.
* Monte Carlo standard error is ``s / sqrt(n)`` with the sample (n - 1)
  standard deviation.
* Real-versus-shifted contrasts use two explicitly different denominators:
  ``reduction_pct_of_real = 100 * (real - mean_shifted) / real`` and
  ``excess_pct_over_shifted = 100 * (real - mean_shifted) / mean_shifted``
  (undefined, returned as None, when the denominator is zero).
* Convergence (documented December 5, 2026): from 75 to 100 draws, the absolute
  change in the Monte Carlo mean is at most 1% of the 100-draw mean **and**
  the standard error changes by at most 10% (relative to the 100-draw value).
"""

from __future__ import annotations

import math
import statistics
from typing import Sequence


def order_statistic_quantile(values: Sequence[float], q: float) -> float:
    """Return ``x_(ceil(q * n))`` from ascending values (1-indexed)."""
    if not values:
        raise ValueError("values must not be empty")
    if not 0 < q <= 1:
        raise ValueError("q must be in (0, 1]")
    n = len(values)
    # Integer arithmetic for exactness when q is a percent with up to one decimal.
    numerator = round(q * 1000)
    position = max(1, -(-numerator * n // 1000))
    return float(sorted(values)[position - 1])


def summarize_draws(values: Sequence[float]) -> dict[str, float | int]:
    n = len(values)
    if n < 2:
        raise ValueError("at least two draws are required")
    standard_deviation = statistics.stdev(values)
    return {
        "n": n,
        "mean": statistics.fmean(values),
        "median_midpoint": statistics.median(values),
        "median_order_statistic": order_statistic_quantile(values, 0.5),
        "sd": standard_deviation,
        "mcse_mean": standard_deviation / math.sqrt(n),
        "p2_5": order_statistic_quantile(values, 0.025),
        "p5": order_statistic_quantile(values, 0.05),
        "p95": order_statistic_quantile(values, 0.95),
        "p97_5": order_statistic_quantile(values, 0.975),
        "min": float(min(values)),
        "max": float(max(values)),
    }


def real_versus_shifted(real: float, shifted: Sequence[float]) -> dict[str, float | None]:
    mean_shifted = statistics.fmean(shifted)
    difference = real - mean_shifted
    return {
        "real": float(real),
        "mean_shifted": mean_shifted,
        "real_minus_mean_shifted": difference,
        "reduction_pct_of_real": None if real == 0 else 100.0 * difference / real,
        "excess_pct_over_shifted": None if mean_shifted == 0 else 100.0 * difference / mean_shifted,
    }


def paired_differences(first: Sequence[float], second: Sequence[float]) -> dict[str, float | int]:
    """Summarize per-draw ``first[i] - second[i]`` for matched draws."""
    if len(first) != len(second):
        raise ValueError("paired sequences must have equal length")
    differences = [a - b for a, b in zip(first, second)]
    summary = summarize_draws(differences)
    summary["draws_positive"] = sum(value > 0 for value in differences)
    summary["draws_zero"] = sum(value == 0 for value in differences)
    summary["draws_negative"] = sum(value < 0 for value in differences)
    return summary


def convergence_path(values: Sequence[float], checkpoints: Sequence[int] = (25, 50, 75, 100)) -> list[dict[str, float | int]]:
    path = []
    for n in checkpoints:
        if n > len(values):
            raise ValueError("checkpoint exceeds available draws")
        prefix = values[:n]
        sd = statistics.stdev(prefix)
        path.append({"n": n, "mean": statistics.fmean(prefix), "sd": sd, "mcse_mean": sd / math.sqrt(n)})
    return path


def documented_convergence(values: Sequence[float], n_before: int = 75, n_after: int = 100) -> dict[str, float | bool]:
    """Apply the predeclared rule (default 75 -> 100 draws) exactly as documented.

    The mean change is a percentage of the later (``n_after``) mean; the SE
    change is ``|SE_after - SE_before| / SE_after``, i.e. relative to the later
    standard error.  Output key names keep the historical ``100_draw`` label for
    the later sample, whatever ``n_after`` is.
    """
    if len(values) < n_after or not 2 <= n_before < n_after:
        raise ValueError("invalid convergence window for the available draws")
    at_75, at_100 = convergence_path(values, (n_before, n_after))
    mean_change_pct = 100.0 * abs(at_100["mean"] - at_75["mean"]) / abs(at_100["mean"])
    se_change_pct = 100.0 * abs(at_100["mcse_mean"] - at_75["mcse_mean"]) / at_100["mcse_mean"]
    sd_change_pct = 100.0 * abs(at_100["sd"] - at_75["sd"]) / at_100["sd"]
    return {
        "mean_change_pct_of_100_draw_mean": mean_change_pct,
        "mean_criterion_met": mean_change_pct <= 1.0,
        "se_change_pct": se_change_pct,
        "se_criterion_met": se_change_pct <= 10.0,
        "sd_change_pct_diagnostic_only": sd_change_pct,
        "documented_rule_met": mean_change_pct <= 1.0 and se_change_pct <= 10.0,
    }


def expected_se_change_pct_for_stable_sd(n_before: int = 75, n_after: int = 100) -> float:
    """SE change implied purely by sample size if the SD were exactly unchanged."""
    return 100.0 * (math.sqrt(n_after / n_before) - 1.0)
