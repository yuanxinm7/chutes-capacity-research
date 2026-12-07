"""Step 10B: relative joint-workload capacity order statistics (pure functions; no data access).

Approved order of operations (Step 9B resolution), applied in index units without the
integer step (Decision C: no calibrated replica service rate exists):

1. joint workload for every minute, W_t = (1 - c) I_t + r O_t, from one joint (I_t, O_t) vector;
2. the exact capacity order statistic of that minute series under the strict exceedance criterion;
3. (no integer replica rounding);
4. steps 1-2 independently for the real workload and for every randomized draw;
5. mean and distribution over draws of the per-draw capacities;
6. real minus mean randomized capacity.

Strict exceedance criterion.  Capacity C satisfies a target share alpha if
#{t : W_t > C} < alpha * n (equality W_t = C is not an exceedance).  The smallest such C over
the n observed minutes (zeros included) is the ascending order statistic x_(k) with

    k = n - ceil(alpha * n) + 1.

For n = 20,160: alpha = 0.1 % -> x_(20140); 1 % -> x_(19959); 5 % -> x_(19153).
For n = 60,480: 0.1 % -> x_(60420); 1 % -> x_(59876); 5 % -> x_(57457).
When alpha * n is not an integer this equals x_(ceil((1 - alpha) n)) (so the 1 % statistic is the
existing p99); when it is an integer (5 % of 20,160 = 1,008) it is one rank above it.

The capacities are **continuous modeled workload requirements in index tokens per minute**.  They are not
GPU fleets, replica counts, costs or request-level latency guarantees.
"""

from __future__ import annotations

import math
from typing import Mapping, Sequence

import numpy as np

# Illustrative grid (approved for Step 10B; not measured cache fractions or calibrated weights).
CACHED_FRACTIONS = (0.0, 0.5)
OUTPUT_WEIGHTS = (3.0, 10.0, 30.0)
GRID = tuple((c, r) for c in CACHED_FRACTIONS for r in OUTPUT_WEIGHTS)

# Exceedance targets in parts per thousand (exact integer arithmetic).
EXCEEDANCE_PERMILLE = {"0.1%": 1, "1%": 10, "5%": 50}
PRIMARY = "1%"


def combo_label(c: float, r: float) -> str:
    return f"c{c:g}_r{r:g}"


def effective_weight(c: float, r: float) -> float:
    """Output weight after factoring out the common input multiplier (1 - c): W = (1 - c)(I + r/(1 - c) O)."""
    if not 0 <= c < 1:
        raise ValueError("cached fraction must lie in [0, 1)")
    return r / (1.0 - c)


def exceedance_rank(n: int, permille: int) -> int:
    """One-based ascending rank k of the smallest capacity with #{W_t > C} < (permille / 1000) n."""
    if n <= 0:
        raise ValueError("n must be positive")
    if not 0 < permille < 1000:
        raise ValueError("permille must lie in (0, 1000)")
    allowed_plus_one = -(-permille * n // 1000)  # ceil(alpha n)
    return n - allowed_plus_one + 1


def joint_index(input_tokens: np.ndarray, output_tokens: np.ndarray, c: float, r: float) -> np.ndarray:
    """W_t = (1 - c) I_t + r O_t, minute by minute, from one joint vector."""
    i = np.asarray(input_tokens, dtype=np.float64)
    o = np.asarray(output_tokens, dtype=np.float64)
    if i.shape != o.shape or i.ndim != 1:
        raise ValueError("input and output must be aligned one-dimensional minute vectors")
    if not 0 <= c < 1 or r < 0:
        raise ValueError("invalid workload parameters")
    return (1.0 - c) * i + r * o


def capacity(values: np.ndarray, permille: int) -> float:
    """Exact order statistic x_(k), k = exceedance_rank(n, permille), over every minute (zeros included)."""
    v = np.asarray(values, dtype=np.float64)
    if v.ndim != 1 or v.size == 0 or not np.all(np.isfinite(v)):
        raise ValueError("values must be a finite, non-empty minute series")
    k = exceedance_rank(v.size, permille)
    return float(np.partition(v, k - 1)[k - 1])


def exceedances(values: np.ndarray, level: float) -> int:
    """Number of minutes strictly above ``level`` (equality is not an exceedance)."""
    return int(np.count_nonzero(np.asarray(values, dtype=np.float64) > level))


def capacities(input_tokens: np.ndarray, output_tokens: np.ndarray,
               grid: Sequence[tuple[float, float]] = GRID,
               targets: Mapping[str, int] = EXCEEDANCE_PERMILLE) -> dict[tuple[str, str], float]:
    """All joint capacities for one workload vector, keyed by (combo label, exceedance label).

    Also returns the marginal input-only and output-only capacities under keys ('input_only', t) and
    ('output_only', t) for the comparison with the earlier marginal p99 results; these are never combined.
    """
    out: dict[tuple[str, str], float] = {}
    for c, r in grid:
        w = joint_index(input_tokens, output_tokens, c, r)
        for t, pm in targets.items():
            out[(combo_label(c, r), t)] = capacity(w, pm)
    for name, series in (("input_only", input_tokens), ("output_only", output_tokens)):
        for t, pm in targets.items():
            out[(name, t)] = capacity(np.asarray(series, dtype=np.float64), pm)
    return out


# ----------------------------------------------------------------------------- relative contrasts


def reduction_pct_of_real(real: float, mean_randomized: float) -> float | None:
    """100 (real - mean randomized) / real: the reduction relative to real capacity."""
    return None if real == 0 else 100.0 * (real - mean_randomized) / real


def excess_pct_over_randomized(real: float, mean_randomized: float) -> float | None:
    """100 (real - mean randomized) / mean randomized: the real excess over randomized capacity."""
    return None if mean_randomized == 0 else 100.0 * (real - mean_randomized) / mean_randomized


def mcse(values: Sequence[float]) -> float:
    v = np.asarray(values, dtype=np.float64)
    if v.size < 2:
        return math.inf
    return float(np.std(v, ddof=1) / math.sqrt(v.size))


# ----------------------------------------------------------------------------- conditional economics (algebra only)


def replica_equivalents(q_per_minute: float, service_rate_per_second: float) -> float:
    """Continuous replica-equivalent capacity Q / (60 S).

    Q: workload units per minute; S: a *hypothetical* sustainable index throughput per replica in workload
    units per second at the service objective.  No numerical S is supplied anywhere in this project.
    """
    if service_rate_per_second <= 0:
        raise ValueError("service rate must be positive")
    return q_per_minute / (60.0 * service_rate_per_second)


def integer_replicas(q_per_minute: float, service_rate_per_second: float) -> int:
    """Smallest integer replica count N with N * 60 S >= Q, i.e. ceil(Q / (60 S)).

    Uses exact integer arithmetic when Q and S are integral (the case for every W = I + 10 O capacity and the
    illustrative rates), so a capacity that is an exact multiple of 60 S is not rounded up by floating error.
    """
    if service_rate_per_second <= 0:
        raise ValueError("service rate must be positive")
    if q_per_minute < 0:
        raise ValueError("capacity must be non-negative")
    if float(q_per_minute).is_integer() and float(service_rate_per_second).is_integer():
        per_replica = 60 * int(service_rate_per_second)
        return -(-int(q_per_minute) // per_replica)
    return int(math.ceil(q_per_minute / (60.0 * service_rate_per_second)))


def replica_contrast(real_q: float, draw_q: Sequence[float], service_rate_per_second: float,
                     annual_price_per_replica: float, gpus_per_replica: int = 8) -> dict[str, float]:
    """Continuous and integer replica requirements for one real workload and its per-draw randomized workloads.

    Each workload is converted independently; the randomized mean of integers may be fractional.  The continuous
    difference is never rounded.  Dollars use the integer difference (primary) and the continuous one (comparison).
    """
    s, k = float(service_rate_per_second), float(annual_price_per_replica)
    r_real = replica_equivalents(real_q, s)
    r_draws = np.array([replica_equivalents(q, s) for q in draw_q], dtype=np.float64)
    n_real = integer_replicas(real_q, s)
    n_draws = np.array([integer_replicas(q, s) for q in draw_q], dtype=np.float64)
    d_cont = r_real - float(r_draws.mean())
    d_int = n_real - float(n_draws.mean())
    return {
        "service_rate": s, "annual_price_per_replica": k,
        "real_continuous": r_real, "mean_randomized_continuous": float(r_draws.mean()),
        "mcse_randomized_continuous": mcse(r_draws), "incremental_continuous": d_cont,
        "real_integer": n_real, "mean_randomized_integer": float(n_draws.mean()),
        "mcse_randomized_integer": mcse(n_draws), "incremental_integer": d_int,
        "randomized_integer_min": float(n_draws.min()), "randomized_integer_max": float(n_draws.max()),
        "share_draws_at_modal_integer": float(np.mean(n_draws == np.bincount(n_draws.astype(int)).argmax())),
        "incremental_gpus_integer": gpus_per_replica * d_int, "incremental_gpus_continuous": gpus_per_replica * d_cont,
        "incremental_annual_dollars_integer": d_int * k, "incremental_annual_dollars_continuous": d_cont * k,
        "mcse_annual_dollars_integer": mcse(n_draws) * k,
    }


def modeled_utilization(values: np.ndarray, q: float) -> dict[str, float]:
    """Modeled demand-side capacity utilization against capacity Q (all minutes, zeros included).

    offered = mean(W_t) / Q; capped = mean(min(W_t, Q)) / Q (no carryover; no queueing or failures simulated).
    Not measured GPU utilization or billable utilization.  Scale-free: identical for any common rescaling of W and Q.
    """
    v = np.asarray(values, dtype=np.float64)
    if v.ndim != 1 or v.size == 0 or not np.all(np.isfinite(v)):
        raise ValueError("values must be a finite, non-empty minute series")
    if q <= 0:
        raise ValueError("capacity must be positive")
    return {"offered": float(v.mean() / q), "capped": float(np.minimum(v, q).mean() / q)}
