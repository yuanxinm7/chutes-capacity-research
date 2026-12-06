"""Read-only calibration of the fixed Step 6 screening criteria on round 1.

Applies the approved (prospective, unchanged) diversified-population criteria
to both predefined seven-day halves of the original round-1 DeepSeek-V3-0324
window, using only the existing local offered-demand account-minute derivative
(no source reread, no regenerated derivative, no remote access).  Offered
counts include missing-token invocations; they are invocation-row counts, not
deduplicated invocations.  Output: a Git-excluded JSON report.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

DERIVATIVE = WORKSPACE / "outputs" / "step_2_deepseek_v3_0324_offered_account_minute_demand.parquet"
DERIVATIVE_SHA256 = "ab2661e78dfd4538d118a80e116cb91cc95cd4534bdf8bf5c8b779e279e2c817"
HALVES = (("first_half", datetime(1970, 1, 29), datetime(1970, 2, 5)),
          ("second_half", datetime(1970, 2, 5), datetime(1970, 2, 12)))

CRITERIA = {
    "primary": {"min_accounts": 10_000, "max_largest_share": 0.20, "max_top10_share": 0.50, "min_median_daily_accounts": 2_000},
    "secondary": {"min_accounts": 5_000, "max_largest_share": 0.20, "max_top10_share": 0.50, "min_median_daily_accounts": 1_000},
}
NEAR_RELATIVE = 0.10
INVALID_SHARE_FLAG = 0.01


def concentration(counts: Sequence[int]) -> dict[str, Any]:
    """Exact concentration from complete window-level per-account counts."""
    total = sum(counts)
    ordered = sorted(counts, reverse=True)
    top10 = sum(ordered[:10])
    hhi = sum((c / total) ** 2 for c in counts) if total else None
    return {
        "valid_account_requests": total,
        "distinct_valid_accounts": sum(1 for c in counts if c > 0),
        "largest_account_requests": ordered[0] if ordered else 0,
        "largest_account_share": ordered[0] / total if total else None,
        "top10_requests": top10,
        "top10_share": top10 / total if total else None,
        "hhi": hhi,
        "effective_accounts": 1 / hhi if hhi else None,
    }


def classify(metrics: Mapping[str, Any]) -> dict[str, Any]:
    """Primary / secondary / near-threshold status under the locked criteria."""
    def checks(c):
        return {
            "accounts": (metrics["distinct_valid_accounts"], c["min_accounts"], "min"),
            "largest_share": (metrics["largest_account_share"], c["max_largest_share"], "max"),
            "top10_share": (metrics["top10_share"], c["max_top10_share"], "max"),
            "median_daily_accounts": (metrics["median_daily_active_accounts"], c["min_median_daily_accounts"], "min"),
        }

    def passes(value, threshold, kind):
        return value is not None and (value >= threshold if kind == "min" else value <= threshold)

    def near(value, threshold, kind):
        if value is None:
            return False
        return value >= threshold * (1 - NEAR_RELATIVE) if kind == "min" else value <= threshold * (1 + NEAR_RELATIVE)

    out: dict[str, Any] = {"coverage_all_seven_days": metrics["all_seven_days_have_valid_rows"]}
    for name, c in CRITERIA.items():
        results = {k: passes(*v) for k, v in checks(c).items()}
        failing = [k for k, ok in results.items() if not ok]
        out[name] = {
            "criteria_results": results,
            "qualified": not failing and metrics["all_seven_days_have_valid_rows"],
            "near_threshold": (len(failing) == 1 and metrics["all_seven_days_have_valid_rows"]
                               and near(*checks(c)[failing[0]])),
            "failing": failing,
        }
    out["status"] = ("primary" if out["primary"]["qualified"] else "secondary" if out["secondary"]["qualified"] else "not_qualified")
    out["account_validity_uncertain"] = metrics["invalid_account_share"] is not None and metrics["invalid_account_share"] > INVALID_SHARE_FLAG
    return out


def hourly_diagnostics(hourly_requests: Sequence[int], hourly_accounts: Sequence[int], hour_starts: Sequence[datetime]) -> dict[str, Any]:
    assert len(hourly_requests) == len(hourly_accounts) == len(hour_starts) == 168
    median = statistics.median(hourly_accounts)  # midpoint median of 168 values
    lower = sorted(hourly_accounts)[(168 + 1) // 2 - 1]  # discrete order statistic x_(ceil(n/2))
    busiest = sorted(range(168), key=lambda i: (-hourly_requests[i], hour_starts[i]))[:24]
    total = sum(hourly_requests)
    return {
        "median_hourly_active_accounts_midpoint": median,
        "median_hourly_active_accounts_order_statistic": lower,
        "max_hourly_active_accounts": max(hourly_accounts),
        "zero_activity_hours": sum(1 for a in hourly_accounts if a == 0),
        "zero_activity_hour_share": sum(1 for a in hourly_accounts if a == 0) / 168,
        "share_of_requests_in_busiest_24_individual_hours": sum(hourly_requests[i] for i in busiest) / total if total else None,
        "max_to_median_hourly_active_accounts": (max(hourly_accounts) / median) if median > 0 else "undefined (median zero)",
        "hourly_active_accounts": list(hourly_accounts),
    }


def calibrate(connection, path: Path) -> dict[str, Any]:
    source = f"read_parquet('{path}')"
    valid = "user_id IS NOT NULL AND length(trim(user_id)) > 0"
    halves = {}
    for name, start, end in HALVES:
        params = [start, end]
        scope = f"FROM {source} WHERE minute_start >= ? AND minute_start < ?"
        total, invalid = connection.execute(
            f"SELECT coalesce(sum(offered_request_count), 0), coalesce(sum(offered_request_count) FILTER (WHERE NOT ({valid})), 0) {scope}", params).fetchone()
        counts = [r[0] for r in connection.execute(
            f"SELECT sum(offered_request_count) {scope} AND {valid} GROUP BY user_id", params).fetchall()]
        days = connection.execute(
            f"SELECT date_trunc('day', minute_start) AS d, count(DISTINCT user_id), sum(offered_request_count) {scope} AND {valid} AND offered_request_count > 0 GROUP BY d ORDER BY d", params).fetchall()
        by_day = {d: (a, r) for d, a, r in days}
        day_list = [start + timedelta(days=i) for i in range(7)]
        daily_accounts = [int(by_day.get(d, (0, 0))[0]) for d in day_list]
        daily_requests = [int(by_day.get(d, (0, 0))[1]) for d in day_list]
        hours = connection.execute(
            f"SELECT date_trunc('hour', minute_start) AS h, count(DISTINCT user_id), sum(offered_request_count) {scope} AND {valid} AND offered_request_count > 0 GROUP BY h", params).fetchall()
        by_hour = {h: (a, r) for h, a, r in hours}
        hour_list = [start + timedelta(hours=i) for i in range(168)]
        metrics = concentration([int(c) for c in counts])
        metrics.update(
            window_start_inclusive=start.isoformat(sep=" "), window_end_exclusive=end.isoformat(sep=" "),
            total_offered_invocation_rows=int(total), invalid_account_rows=int(invalid),
            invalid_account_share=(int(invalid) / int(total)) if total else None,
            daily_days=[d.isoformat(sep=" ") for d in day_list], daily_distinct_active_accounts=daily_accounts,
            daily_valid_account_requests=daily_requests,
            median_daily_active_accounts=statistics.median(daily_accounts),
            min_daily_active_accounts=min(daily_accounts), max_daily_active_accounts=max(daily_accounts),
            all_seven_days_have_valid_rows=all(r > 0 for r in daily_requests),
        )
        if sum(daily_requests) != metrics["valid_account_requests"]:
            raise AssertionError("daily totals do not conserve valid-account requests")
        hourly_requests = [int(by_hour.get(h, (0, 0))[1]) for h in hour_list]
        if sum(hourly_requests) != metrics["valid_account_requests"]:
            raise AssertionError("hourly totals do not conserve valid-account requests")
        metrics["hourly"] = hourly_diagnostics(hourly_requests, [int(by_hour.get(h, (0, 0))[0]) for h in hour_list], hour_list)
        metrics["classification"] = classify(metrics)
        halves[name] = metrics
    return halves


def main(argv: list[str] | None = None) -> int:
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    out = args.output.resolve()
    if not str(out).startswith(str((WORKSPACE / "outputs").resolve())):
        parser.error("output must be under the Git-excluded outputs/ directory")
    if out.exists():
        raise SystemExit(f"refusing to overwrite {out}")
    actual = hashlib.sha256(DERIVATIVE.read_bytes()).hexdigest()
    if actual != DERIVATIVE_SHA256:
        raise SystemExit(f"derivative checksum {actual} differs from the recorded {DERIVATIVE_SHA256}")
    connection = duckdb.connect()
    connection.execute("SET memory_limit='2GB'; SET threads=1")
    report = {
        "purpose": "calibration of fixed screening criteria on the original round-1 workload; thresholds not modified",
        "source": {"path": str(DERIVATIVE.relative_to(WORKSPACE)), "sha256": actual,
                   "kind": "offered-demand account-minute derivative (includes missing-token invocations)"},
        "criteria": CRITERIA, "near_threshold_relative": NEAR_RELATIVE, "invalid_share_flag": INVALID_SHARE_FLAG,
        "halves": calibrate(connection, DERIVATIVE),
        "limitations": [
            "invalid-account rows are not representable in the account-minute derivative; the round-1 source validation found zero",
            "only one chute (DeepSeek-V3-0324) is present, so this is a single-workload calibration, not a ranking",
        ],
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, sort_keys=True, default=str))
    print(json.dumps({"output": str(out), "sha256": hashlib.sha256(out.read_bytes()).hexdigest()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
