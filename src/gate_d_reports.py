"""Step 6 Gate D: pure concentration / reporting calculations and exact conservation reports.

Conventions (identical to B2/B3):

* p99 of a minute series is the ascending order statistic x_(ceil(0.99 n)) over every
  minute including zeros (x_(9980) for 7 days, x_(19959) for 14 days);
* the busiest 1 % is a separate ranking: ceil(n/100) minutes, larger value first, ties
  broken by earlier minute;
* concentration uses complete per-account totals over the stated interval; the
  denominator is the interval total of the same measure; accounts whose total is zero
  are counted separately and never enter shares or HHI; distinct counts are never
  summed across blocks.
"""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Any, Mapping, Sequence

from src.round2_filtering import B2Config, busiest_count, order_statistic, window_summary

TOP_K = (1, 5, 10, 100)
DISTRIBUTION_QS = (0.5, 0.9, 0.99)


def ranked(totals: Mapping[str, int]) -> list[tuple[str, int]]:
    """Accounts with a positive total, largest first; ties by account identifier (deterministic)."""
    return sorted(((a, int(v)) for a, v in totals.items() if v and v > 0), key=lambda x: (-x[1], x[0]))


def concentration(totals: Mapping[str, int], *, identities: int = 10) -> dict[str, Any]:
    """Exact concentration of non-negative integer account totals.

    ``totals`` maps every account that was offered in the interval to its total of one
    measure (zeros allowed and reported).  HHI is computed exactly as a Fraction.
    """
    if any(v is not None and v < 0 for v in totals.values()):
        raise ValueError("account totals must be non-negative")
    order = ranked(totals)
    total = sum(v for _, v in order)
    out: dict[str, Any] = {
        "accounts_in_population": len(totals),
        "accounts_with_positive_total": len(order),
        "accounts_with_zero_total": len(totals) - len(order),
        "denominator_total": total,
    }
    if total == 0:
        out.update({f"top{k}_share": None for k in TOP_K})
        out.update(hhi=None, effective_accounts=None, top_identities=[], positive_total_distribution=None)
        return out
    cumulative = 0
    prefix = []
    for _, v in order:
        cumulative += v
        prefix.append(cumulative)
    for k in TOP_K:
        out[f"top{k}_share"] = prefix[min(k, len(order)) - 1] / total
        out[f"top{k}_total"] = prefix[min(k, len(order)) - 1]
    hhi = sum(Fraction(v * v) for _, v in order) / Fraction(total * total)
    out["hhi"] = float(hhi)
    out["hhi_exact"] = f"{hhi.numerator}/{hhi.denominator}" if hhi.denominator < 10**60 else None
    out["effective_accounts"] = float(1 / hhi)
    out["accounts_for_50pct"] = next(i + 1 for i, c in enumerate(prefix) if 2 * c >= total)
    out["accounts_for_90pct"] = next(i + 1 for i, c in enumerate(prefix) if 10 * c >= 9 * total)
    values = sorted(v for _, v in order)
    out["positive_total_distribution"] = {**{f"p{int(q * 100)}": order_statistic(values, q) for q in DISTRIBUTION_QS},
                                          "min": values[0], "max": values[-1], "n": len(values)}
    out["top_identities"] = [{"user_id": a, "total": v, "share": v / total} for a, v in order[:identities]]
    return out


def identity_overlap(a: Sequence[str], b: Sequence[str]) -> dict[str, Any]:
    """Overlap of two top-k identity lists within one candidate (never across rounds)."""
    return {"size_a": len(a), "size_b": len(b), "common": len(set(a) & set(b)), "same_first": bool(a and b and a[0] == b[0])}


def median_int(values: Sequence[int]) -> float | None:
    if not values:
        return None
    s = sorted(values)
    n = len(s)
    return float(s[n // 2]) if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def p99_index(minutes: int) -> int:
    return math.ceil(0.99 * minutes)


# ---------------------------------------------------------------------------
# Conservation
# ---------------------------------------------------------------------------


def conservation_checks(blocks: Sequence[Mapping[str, Any]], full: Mapping[str, Any], daily: Sequence[Mapping[str, Any]],
                        expected_requests: int) -> dict[str, bool]:
    """Exact equalities between per-block, per-day and full-window accounting (pure)."""
    keys = set(full["totals"])
    checks = {
        "blocks_sum_to_full_totals": all(sum(b["totals"].get(k, 0) or 0 for b in blocks) == full["totals"][k] for k in keys),
        "days_sum_to_full_totals": all(sum(d.get(k, 0) or 0 for d in daily) == full["totals"][k] for k in keys),
        "offered_equals_expected": full["totals"]["offered_requests"] == expected_requests,
        "minutes_sum": sum(b["minutes"] for b in blocks) == full["minutes"],
        "sparse_rows_sum": sum(b["combined_account_minute_rows"] for b in blocks) == full["combined_account_minute_rows"],
        "zero_offered_minutes_sum": sum(b["zero_offered_minutes"] for b in blocks) == full["zero_offered_minutes"],
        "p99_indices": all(b["p99_order_statistic_index_one_based"] == p99_index(b["minutes"]) for b in [*blocks, full]),
        "distinct_full_not_greater_than_sum": full["distinct_offered_valid_accounts"] <= sum(b["distinct_offered_valid_accounts"] for b in blocks),
        "distinct_full_not_less_than_max_block": full["distinct_offered_valid_accounts"] >= max(b["distinct_offered_valid_accounts"] for b in blocks),
    }
    for scenario, s in full["scenarios"].items():
        checks[f"{scenario}_included_plus_excluded"] = s["included_requests"] + sum(s["exclusion_reasons"].values()) == full["totals"]["offered_requests"]
        for metric in ("included_requests", "included_it_tokens", "included_ot_tokens", "sparse_account_minute_rows", "zero_workload_minutes"):
            checks[f"{scenario}_{metric}_blocks_sum"] = sum(b["scenarios"][scenario][metric] for b in blocks) == s[metric]
    return checks


def conservation_report(config: B2Config, run_dir, candidates=None) -> dict[str, Any]:
    import json
    from pathlib import Path

    import duckdb

    run_dir = Path(run_dir)
    if not (run_dir / "B2_COMPLETE.json").exists():
        raise SystemExit("B2 run is not complete")
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    per_block = {b.block_id: window_summary(con, run_dir, [b]) for b in config.blocks}
    full = window_summary(con, run_dir, config.blocks)
    daily = []
    for b in config.blocks:
        daily += json.loads((run_dir / "blocks" / b.block_id / "accounting.json").read_text())["days"]
    if candidates is None:
        from src.gate_d import CANDIDATES as candidates
    cand = candidates[config.rehash_round]
    checks = conservation_checks(list(per_block.values()), full, daily, cand.expected_requests)
    checks["full_distinct_accounts_equals_gate_c"] = full["distinct_offered_valid_accounts"] == cand.expected_accounts
    return {"round": config.rehash_round, "chute_id": config.chute_id, "blocks": per_block, "full_14d": full, "daily": daily,
            "checks": checks, "all_conserved": all(checks.values()),
            "conventions": "p99 = x_(ceil(0.99 n)) including zero minutes; busiest 1% = ceil(n/100) minutes ranked separately; distinct counts never summed"}


# ---------------------------------------------------------------------------
# Predeclared discontinuity / anomaly rule (fixed before any Gate D diagnostic was viewed)
# ---------------------------------------------------------------------------

RULE = {
    "daily_ratio_bounds": (0.5, 2.0),              # consecutive-day ratio of distinct offered accounts or primary included it
    "half_account_ratio_bounds": (0.67, 1.5),      # distinct offered accounts, second 7 days / first 7 days
    "daily_top1_share_change": 0.25,               # absolute change of the largest account's daily primary-it share
    "hourly_step_ratio_bounds": (0.5, 2.0),        # mean hourly distinct accounts, 24 h after / 24 h before each hour boundary
    "daily_missing_rate_change": 0.10,             # absolute change of the daily jointly-missing rate
    "max_zero_offered_run_minutes": 60,            # a longer run of zero-offered minutes is a gap anomaly
}


def _outside(value: float | None, bounds: tuple[float, float]) -> bool:
    return value is None or value < bounds[0] or value > bounds[1]


def longest_zero_run(values: Sequence[float]) -> tuple[int, int | None]:
    """Length and start index of the longest run of zeros (first such run on ties)."""
    best, best_start, run, start = 0, None, 0, None
    for i, v in enumerate(values):
        if v == 0:
            if run == 0:
                start = i
            run += 1
            if run > best:
                best, best_start = run, start
        else:
            run = 0
    return best, best_start


def hourly_steps(hourly: Sequence[float], width: int = 24) -> list[dict[str, Any]]:
    out = []
    for h in range(width, len(hourly) - width + 1):
        before = sum(hourly[h - width:h]) / width
        after = sum(hourly[h:h + width]) / width
        out.append({"boundary_hour_index": h, "before_mean": before, "after_mean": after, "ratio": after / before if before else None})
    return out


def evaluate_rule(*, days: Sequence[str], daily_accounts: Sequence[int], daily_primary_it: Sequence[int], daily_top1_share: Sequence[float | None],
                  daily_missing_rate: Sequence[float | None], half_accounts: tuple[int, int], hourly_accounts: Sequence[int],
                  offered_minutes: Sequence[int], conservation_ok: bool, rule: Mapping[str, Any] = RULE) -> dict[str, Any]:
    flags: list[dict[str, Any]] = []
    for i in range(1, len(days)):
        for name, series in (("daily_distinct_offered_accounts", daily_accounts), ("daily_primary_included_it", daily_primary_it)):
            r = series[i] / series[i - 1] if series[i - 1] else None
            if _outside(r, rule["daily_ratio_bounds"]):
                flags.append({"kind": "discontinuity", "test": name, "day": days[i], "previous": series[i - 1], "value": series[i], "ratio": r})
        a, b = daily_top1_share[i - 1], daily_top1_share[i]
        if a is not None and b is not None and abs(b - a) > rule["daily_top1_share_change"]:
            flags.append({"kind": "discontinuity", "test": "daily_top1_primary_it_share", "day": days[i], "previous": a, "value": b})
        a, b = daily_missing_rate[i - 1], daily_missing_rate[i]
        if a is not None and b is not None and abs(b - a) > rule["daily_missing_rate_change"]:
            flags.append({"kind": "anomaly", "test": "daily_jointly_missing_rate", "day": days[i], "previous": a, "value": b})
    half_ratio = half_accounts[1] / half_accounts[0] if half_accounts[0] else None
    if _outside(half_ratio, rule["half_account_ratio_bounds"]):
        flags.append({"kind": "discontinuity", "test": "half_distinct_account_ratio", "value": half_ratio})
    steps = hourly_steps(hourly_accounts)
    for s in steps:
        if _outside(s["ratio"], rule["hourly_step_ratio_bounds"]):
            flags.append({"kind": "discontinuity", "test": "hourly_account_step", **s})
    run, start = longest_zero_run(offered_minutes)
    if run > rule["max_zero_offered_run_minutes"]:
        flags.append({"kind": "anomaly", "test": "zero_offered_run", "minutes": run, "start_index": start})
    if not conservation_ok:
        flags.append({"kind": "anomaly", "test": "conservation"})
    finite_steps = [s["ratio"] for s in steps if s["ratio"] is not None]
    return {"rule": {k: list(v) if isinstance(v, tuple) else v for k, v in rule.items()}, "flags": flags, "material": bool(flags),
            "half_account_ratio": half_ratio, "longest_zero_offered_run": {"minutes": run, "start_index": start},
            "hourly_step_ratio_range": [min(finite_steps), max(finite_steps)] if finite_steps else None}
