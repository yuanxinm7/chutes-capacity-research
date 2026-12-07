"""Step 10C account-size representativeness: pure helpers (definitions locked in research_notes.md, commit 89018b7).

* size split: rank eligible accounts by primary input-token total (descending; ties by ascending user_id); the
  first ceil(0.01 n) are "large", the rest "smaller";
* deterministic replay of the existing whole-day offsets: account a's offset in draw d is the a-th draw of
  ``random.Random(_derived_seed(seed, d, "whole_day")).randrange(14) * 1440`` over the run's account order
  (identical to ``dataset_catalog.make_account_rotation_offsets`` / ``expanded_rotation.make_offsets``);
* sparse aggregation: a row at minute m maps to (m + offset) mod n (the validated DuckDB rotation arithmetic);
* descriptive diagnostics from sparse per-account sums (population moments, zeros implicit).
"""

from __future__ import annotations

import math
import random
from typing import Sequence

import numpy as np

from src import dataset_catalog as catalog

DAYS, DAY_MINUTES = 14, 1440
MINUTES = DAYS * DAY_MINUTES
LARGE_SHARE_PERMILLE = 10  # top 1 % of eligible accounts by count


def large_count(eligible: int) -> int:
    if eligible <= 0:
        raise ValueError("eligible must be positive")
    return -(-LARGE_SHARE_PERMILLE * eligible // 1000)


def size_split(user_ids: Sequence[str], input_totals: Sequence[float]) -> list[str]:
    """Return the large-account ids: input total descending, ties by ascending user_id, first ceil(1 %)."""
    if len(user_ids) != len(input_totals) or len(set(user_ids)) != len(user_ids):
        raise ValueError("user_ids must be unique and aligned with totals")
    ranked = sorted(zip(user_ids, input_totals), key=lambda t: (-float(t[1]), t[0]))
    return [u for u, _ in ranked[: large_count(len(user_ids))]]


def whole_day_offsets(account_order: Sequence[str], master_seed: int, draw_index: int,
                      days: int = DAYS, day_minutes: int = DAY_MINUTES) -> np.ndarray:
    """Existing whole-day stream, one offset (minutes) per account in ``account_order``."""
    rng = random.Random(catalog._derived_seed(master_seed, draw_index, "whole_day"))
    return np.fromiter((rng.randrange(days) * day_minutes for _ in account_order), dtype=np.int64, count=len(account_order))


def rotate_sum(minute: np.ndarray, account: np.ndarray, weights: np.ndarray, offsets: np.ndarray | None,
               n: int = MINUTES) -> np.ndarray:
    """Dense aggregate minute vector of a sparse account-minute table under per-account offsets (None = real)."""
    idx = minute.astype(np.int64) if offsets is None else (minute.astype(np.int64) + offsets[account]) % n
    return np.bincount(idx, weights=weights, minlength=n)


def account_statistics(sum_w: np.ndarray, sum_w2: np.ndarray, active: np.ndarray, daily: np.ndarray,
                       n: int = MINUTES) -> dict[str, np.ndarray]:
    """Per-account population variance over n minutes, daily-demand CV and active-minute fraction."""
    mean = sum_w / n
    var = np.maximum(sum_w2 / n - mean ** 2, 0.0)
    dmean = daily.mean(axis=1)
    dsd = daily.std(axis=1)  # population sd over the 14 days, zero days included
    with np.errstate(invalid="ignore", divide="ignore"):
        cv = np.where(dmean > 0, dsd / dmean, np.nan)
    return {"var": var, "sd": np.sqrt(var), "daily_cv": cv, "active_fraction": active / n}


def synchrony(aggregate: np.ndarray, account_var: np.ndarray, account_sd: np.ndarray) -> dict[str, float | None]:
    """Step 8 identity: net covariance = Var(S) - sum Var(X_a); share = net / Var(S); rho_bar = net / ((sum sd)^2 - sum var)."""
    total = float(np.var(np.asarray(aggregate, dtype=np.float64)))
    net = total - float(account_var.sum())
    denom = float(account_sd.sum()) ** 2 - float(account_var.sum())
    return {"aggregate_variance": total, "net_covariance": net, "net_covariance_share": net / total if total else None,
            "synchrony_index": net / denom if denom > 0 else None}


def weighted_mean(values: np.ndarray, weights: np.ndarray) -> float | None:
    ok = np.isfinite(values) & (weights > 0)
    return float(np.sum(values[ok] * weights[ok]) / np.sum(weights[ok])) if ok.any() else None


def concentration(totals: np.ndarray) -> dict[str, float]:
    t = np.asarray(totals, dtype=np.float64)
    s = t / t.sum()
    return {"largest_share": float(s.max()), "effective_accounts": float(1.0 / np.sum(s ** 2))}


def reduction_differences(real_a: float, draws_a: np.ndarray, real_b: float, draws_b: np.ndarray) -> np.ndarray:
    """Per-draw reduction_A - reduction_B in percentage points (each relative to its own real capacity)."""
    return 100.0 * (real_a - draws_a) / real_a - 100.0 * (real_b - draws_b) / real_b


def points_convergence(diffs: Sequence[float]) -> dict[str, float | bool]:
    """Equivalent B3 criterion for a contrast already in percentage points: stability <= 1 pp, MCSE <= 0.2 pp."""
    d = np.asarray(diffs, dtype=np.float64)
    if d.size < 100:
        raise ValueError("need 100 draws")
    change = abs(float(d[:100].mean()) - float(d[:75].mean()))
    se = float(np.std(d[:100], ddof=1) / math.sqrt(100))
    return {"stability_change_pp": change, "mcse_pp": se, "stability_met": change <= 1.0, "precision_met": se <= 0.2,
            "met": change <= 1.0 and se <= 0.2}
