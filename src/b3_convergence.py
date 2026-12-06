"""Prospective Monte Carlo precision-and-stability criterion for the Step 5 B3 experiments.

Fixed before any B3 outcome is observed; it replaces the earlier
standard-error-change rule.  For each monitored outcome with real
(unshifted) value R and draws x_1..x_n in draw-index order:

* stability: |mean(x_1..x_100) - mean(x_1..x_75)| <= 0.01 * |R|
* precision: MCSE(x_1..x_100) = sd(x, ddof=1) / sqrt(100) <= 0.002 * |R|

For a paired contrast d_i = a_i - b_i between two matched experiments, the
same two rules apply to the d_i with a fixed scale: the real value of the
same metric for the reference workload (never the contrast itself, which can
be near zero).

Zero scale: if R == 0 the relative rule is undefined.  The outcome then
passes only if every draw equals zero (a degenerate but exact result);
otherwise it is reported as ``undefined_scale`` and counted as not met.

Monte Carlo precision describes only the randomization of this trace.  It
does not capture uncertainty across historical periods, workload regimes,
token treatment, trace measurement or future traffic.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Iterable, Mapping, Sequence

STABILITY_TOLERANCE = 0.01
PRECISION_TOLERANCE = 0.002
REPORT_CHECKPOINTS = (25, 50, 75, 100)
STABILITY_FROM, STABILITY_TO = 75, 100
DRAW_INCREMENT = 25

# Gating outcomes: full-period p99 and maximum of each workload measure.
MONITORED_TOKEN_METRICS = (
    "input_tokens_p99",
    "input_tokens_max",
    "output_tokens_p99",
    "output_tokens_max",
    "request_count_p99",
    "request_count_max",
)
MONITORED_OFFERED_METRICS = ("offered_request_count_p99", "offered_request_count_max")
MONITORED_PERIOD = "full"
# Weekly/half-period outcomes are reported at the same checkpoints but do not gate.
REPORTED_NON_GATING_PERIODS = "every within-week block period ('first_half', 'second_half', 'week_k')"

# Paired contrasts that gate (A minus B on the same draw index), when both exist in a window.
GATING_CONTRASTS = (
    ("top10_fixed", "whole_day"),
    ("random_minute", "whole_day"),
    ("within_week", "whole_day"),
    ("regime_whole_day", "whole_day"),
    ("dominant_fixed_whole_day", "whole_day"),
    ("dominant_fixed_regime_whole_day", "regime_whole_day"),
    ("whole_day_cap163840", "whole_day"),
    ("regime_whole_day_cap163840", "regime_whole_day"),
)


def mean(values: Sequence[float]) -> float:
    return math.fsum(values) / len(values)


def mcse(values: Sequence[float]) -> float:
    """Monte Carlo standard error of the mean, sd(ddof=1)/sqrt(n)."""
    n = len(values)
    if n < 2:
        return math.inf
    centre = mean(values)
    variance = math.fsum((value - centre) ** 2 for value in values) / (n - 1)
    return math.sqrt(variance) / math.sqrt(n)


@dataclass(frozen=True)
class Evaluation:
    scale: float
    draws: int
    checkpoints: dict[int, dict[str, float]]
    stability_change: float | None
    stability_limit: float
    precision_mcse: float
    precision_limit: float
    stability_met: bool
    precision_met: bool
    status: str  # "met", "not_met", "degenerate_zero" or "undefined_scale"

    @property
    def met(self) -> bool:
        return self.status in {"met", "degenerate_zero"}

    def as_dict(self) -> dict[str, Any]:
        return {
            "scale": self.scale,
            "draws": self.draws,
            "checkpoints": {str(k): v for k, v in self.checkpoints.items()},
            "stability_change_75_to_100": self.stability_change,
            "stability_limit": self.stability_limit,
            "mcse": self.precision_mcse,
            "mcse_limit": self.precision_limit,
            "stability_met": self.stability_met,
            "precision_met": self.precision_met,
            "status": self.status,
            "met": self.met,
        }


def evaluate(values: Sequence[float], scale: float, *, final: int = STABILITY_TO, prior: int = STABILITY_FROM) -> Evaluation:
    """Apply the criterion to draws in draw-index order using a fixed real-outcome scale."""
    if len(values) < final:
        raise ValueError(f"need at least {final} draws, have {len(values)}")
    values = [float(value) for value in values[:final]]
    checkpoints = {
        n: {"mean": mean(values[:n]), "mcse": mcse(values[:n])} for n in REPORT_CHECKPOINTS if n <= final
    }
    change = abs(mean(values[:final]) - mean(values[:prior]))
    error = mcse(values)
    magnitude = abs(float(scale))
    stability_limit = STABILITY_TOLERANCE * magnitude
    precision_limit = PRECISION_TOLERANCE * magnitude
    if magnitude == 0.0:
        degenerate = all(value == 0.0 for value in values)
        status = "degenerate_zero" if degenerate else "undefined_scale"
        return Evaluation(0.0, final, checkpoints, change, 0.0, error, 0.0, degenerate, degenerate, status)
    stability_met = change <= stability_limit
    precision_met = error <= precision_limit
    status = "met" if stability_met and precision_met else "not_met"
    return Evaluation(magnitude, final, checkpoints, change, stability_limit, error, precision_limit, stability_met, precision_met, status)


def required_draws(evaluation: Evaluation, *, current: int = STABILITY_TO) -> int:
    """Draw count recommended for an outcome that did not meet the criterion (multiple of 25).

    Precision: n * (MCSE / limit)^2, the usual 1/sqrt(n) scaling.  Stability
    cannot be extrapolated, so a stability-only failure recommends doubling.
    An undefined scale cannot be fixed by more draws and returns ``current``.
    """
    if evaluation.met or evaluation.status == "undefined_scale":
        return current
    target = current
    if not evaluation.precision_met:
        target = max(target, math.ceil(current * (evaluation.precision_mcse / evaluation.precision_limit) ** 2))
    if not evaluation.stability_met:
        target = max(target, 2 * current)
    return int(math.ceil(target / DRAW_INCREMENT) * DRAW_INCREMENT)


def monitored_metrics(has_offered: bool) -> tuple[str, ...]:
    return MONITORED_TOKEN_METRICS + (MONITORED_OFFERED_METRICS if has_offered else ())


def evaluate_window(
    draws: Mapping[str, Sequence[Mapping[str, Any]]],
    real: Mapping[str, Mapping[str, Any]],
    offered_experiments: Iterable[str],
    *,
    sensitivity_real: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate all gating outcomes and contrasts for one window.

    ``draws[experiment]`` is the list of full-period statistic rows ordered by
    draw index; ``real["full"]`` is the primary real row; ``sensitivity_real``
    is the real 163840-cap row used as the scale for cap-sensitivity outcomes.
    Contrast scales use the primary real value of the reference experiment's
    metric (the real workload is the same for every primary experiment).
    """
    offered = set(offered_experiments)
    outcomes: dict[str, dict[str, Any]] = {}
    contrasts: dict[str, dict[str, Any]] = {}
    recommendations = []
    for experiment, rows in draws.items():
        scale_row = sensitivity_real if experiment.endswith("_cap163840") else real["full"]
        if scale_row is None:
            raise ValueError(f"{experiment} needs a sensitivity real row")
        for metric in monitored_metrics(experiment in offered):
            result = evaluate([row[metric] for row in rows], scale_row[metric])
            outcomes[f"{experiment}:{metric}"] = result.as_dict()
            recommendations.append(required_draws(result))
    for first, second in GATING_CONTRASTS:
        if first not in draws or second not in draws:
            continue
        shared = monitored_metrics(first in offered and second in offered)
        for metric in shared:
            differences = [a[metric] - b[metric] for a, b in zip(draws[first], draws[second])]
            result = evaluate(differences, real["full"][metric])
            contrasts[f"{first}-{second}:{metric}"] = result.as_dict()
            recommendations.append(required_draws(result))
    all_met = all(item["met"] for item in outcomes.values()) and all(item["met"] for item in contrasts.values())
    return {
        "criterion": {
            "stability": f"|mean_{STABILITY_TO} - mean_{STABILITY_FROM}| <= {STABILITY_TOLERANCE} * |real|",
            "precision": f"MCSE_{STABILITY_TO} <= {PRECISION_TOLERANCE} * |real|",
            "contrast_scale": "real value of the same metric for the primary (or reference) workload",
            "zero_scale": "met only if every draw is exactly zero; otherwise undefined_scale (not met)",
        },
        "outcomes": outcomes,
        "contrasts": contrasts,
        "all_met": all_met,
        "recommended_total_draws": max(recommendations) if recommendations else STABILITY_TO,
        "action_if_not_met": "stop and request approval for the recommended draw count; never extend automatically",
    }
