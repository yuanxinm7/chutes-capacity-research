"""Step 6 Gate B: exact chute-account-hour screening metrics (local computation only).

Input: three Git-excluded aggregate artifacts produced by one four-field remote
scan of an approved ranking window (``src/gate_b_execution.py``):

``account_hour``          ``chute_id, user_id, hour_start, invocation_rows`` for rows
                          whose chute and account identifiers are both valid.
``invalid_account_hour``  ``chute_id, account_status ('null'|'blank'), hour_start,
                          invocation_rows`` (valid chute, invalid account; raw
                          invalid identifiers are never retained).
``invalid_chute_hour``    ``chute_status, account_status, hour_start,
                          invocation_rows`` (null or blank chute identifier; no
                          account identifier retained).

Validity convention (Step 1.4, unchanged): an identifier is valid when it is
non-null and ``length(trim(x)) > 0``; valid identifiers are otherwise kept
exactly.  Counts are invocation *rows*; they are not deduplicated by
``invocation_id`` (which is not read).

Two independent implementations are provided: :func:`compute_metrics_duckdb`
(SQL, the primary path) and :func:`compute_metrics_arrow` (PyArrow group-bys and
Python; used for validation).  Both return the same plain-dict structure, which
:func:`screen` turns into the ranking, classification and shortlist.  Thresholds
are evaluated with exact integer arithmetic.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta
from fractions import Fraction
import statistics
from typing import Any, Iterable, Mapping, Sequence

HOURS = 168
DAYS = 7

CRITERIA: dict[str, dict[str, int]] = {
    "primary": {"min_accounts": 10_000, "min_median_daily_accounts": 2_000},
    "secondary": {"min_accounts": 5_000, "min_median_daily_accounts": 1_000},
}
# Shared by both categories: largest-account share <= 1/5, top-10 share <= 1/2.
MAX_LARGEST_SHARE = Fraction(1, 5)
MAX_TOP10_SHARE = Fraction(1, 2)
NEAR_RELATIVE = Fraction(1, 10)
INVALID_SHARE_FLAG = Fraction(1, 100)
TOP_K = 10
BUSIEST_HOURS = 24
SHORTLIST_TOP = 10

NUMERICAL_CRITERIA = ("accounts", "largest_share", "top10_share", "median_daily_accounts")


# ---------------------------------------------------------------------------
# Grids
# ---------------------------------------------------------------------------


def hour_grid(window_start: datetime) -> list[datetime]:
    return [window_start + timedelta(hours=i) for i in range(HOURS)]


def day_grid(window_start: datetime) -> list[datetime]:
    return [window_start + timedelta(days=i) for i in range(DAYS)]


def _index(value: datetime, start: datetime, step: timedelta, size: int) -> int:
    offset = value - start
    index = offset // step
    if offset % step or not 0 <= index < size:
        raise ValueError(f"{value} is not aligned to the {size}-slot grid starting {start}")
    return int(index)


# ---------------------------------------------------------------------------
# Per-chute assembly shared by both implementations
# ---------------------------------------------------------------------------


EMPTY_STATS = {"accounts": 0, "valid": 0, "largest": 0, "top10": 0, "sum_squares": 0}


def account_stats(counts: Sequence[int]) -> dict[str, int]:
    """Exact full-window statistics from complete per-account invocation-row counts."""
    ordered = sorted((int(c) for c in counts), reverse=True)
    return {"accounts": len(ordered), "valid": sum(ordered), "largest": ordered[0] if ordered else 0,
            "top10": sum(ordered[:TOP_K]), "sum_squares": sum(c * c for c in ordered)}


def _assemble(chute_id: str, stats: Mapping[str, int], invalid: Mapping[str, int],
              daily_accounts: Sequence[int], daily_valid_rows: Sequence[int], daily_total_rows: Sequence[int],
              hourly_accounts: Sequence[int], hourly_valid_rows: Sequence[int], hourly_total_rows: Sequence[int]) -> dict[str, Any]:
    valid_rows = int(stats["valid"])
    null_rows, blank_rows = int(invalid.get("null", 0)), int(invalid.get("blank", 0))
    return {
        "chute_id": chute_id,
        "observed_invocation_rows": valid_rows + null_rows + blank_rows,
        "valid_account_invocation_rows": valid_rows,
        "null_account_invocation_rows": null_rows,
        "blank_account_invocation_rows": blank_rows,
        "invalid_account_invocation_rows": null_rows + blank_rows,
        "distinct_valid_accounts": int(stats["accounts"]),
        "largest_account_invocation_rows": int(stats["largest"]),
        "top10_account_invocation_rows": int(stats["top10"]),
        "top10_accounts_used": min(TOP_K, int(stats["accounts"])),
        "sum_squared_account_invocation_rows": int(stats["sum_squares"]),
        "daily_distinct_valid_accounts": list(map(int, daily_accounts)),
        "daily_valid_account_invocation_rows": list(map(int, daily_valid_rows)),
        "daily_observed_invocation_rows": list(map(int, daily_total_rows)),
        "hourly_distinct_valid_accounts": list(map(int, hourly_accounts)),
        "hourly_valid_account_invocation_rows": list(map(int, hourly_valid_rows)),
        "hourly_observed_invocation_rows": list(map(int, hourly_total_rows)),
    }


def _check_conservation(rows: Mapping[str, dict[str, Any]]) -> None:
    for chute_id, row in rows.items():
        if sum(row["daily_observed_invocation_rows"]) != row["observed_invocation_rows"]:
            raise AssertionError(f"{chute_id}: daily observed rows do not conserve the total")
        if sum(row["hourly_observed_invocation_rows"]) != row["observed_invocation_rows"]:
            raise AssertionError(f"{chute_id}: hourly observed rows do not conserve the total")
        if sum(row["daily_valid_account_invocation_rows"]) != row["valid_account_invocation_rows"]:
            raise AssertionError(f"{chute_id}: daily valid rows do not conserve the total")
        if sum(row["hourly_valid_account_invocation_rows"]) != row["valid_account_invocation_rows"]:
            raise AssertionError(f"{chute_id}: hourly valid rows do not conserve the total")


# ---------------------------------------------------------------------------
# Implementation 1: DuckDB SQL
# ---------------------------------------------------------------------------


def _lit(path: str) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def compute_metrics_duckdb(connection: Any, paths: Mapping[str, str], window_start: datetime) -> dict[str, Any]:
    """Exact per-chute metrics from the aggregate artifacts using DuckDB."""
    va, ia, ic = (f"read_parquet({_lit(paths[k])})" for k in ("account_hour", "invalid_account_hour", "invalid_chute_hour"))
    accounts: dict[str, dict[str, int]] = {}
    for chute_id, n, valid, largest, top10, squares in connection.execute(f"""
            WITH per_account AS (SELECT chute_id, user_id, sum(invocation_rows)::BIGINT AS c FROM {va} GROUP BY chute_id, user_id),
            ranked AS (SELECT chute_id, c, row_number() OVER (PARTITION BY chute_id ORDER BY c DESC) AS rn FROM per_account)
            SELECT chute_id, count(*), sum(c)::BIGINT, max(c), sum(c) FILTER (WHERE rn <= {TOP_K})::BIGINT, sum(c::HUGEINT * c)
            FROM ranked GROUP BY chute_id""").fetchall():
        accounts[chute_id] = {"accounts": int(n), "valid": int(valid), "largest": int(largest), "top10": int(top10),
                              "sum_squares": int(squares)}
    invalid: dict[str, dict[str, int]] = defaultdict(dict)
    for chute_id, status, count in connection.execute(
            f"SELECT chute_id, account_status, sum(invocation_rows)::BIGINT FROM {ia} GROUP BY ALL").fetchall():
        invalid[chute_id][status] = int(count)
    chutes = sorted(set(accounts) | set(invalid))
    days, hours = day_grid(window_start), hour_grid(window_start)
    day_step, hour_step = timedelta(days=1), timedelta(hours=1)
    zeros = lambda n: {c: [0] * n for c in chutes}  # noqa: E731
    d_acc, d_valid, d_total = zeros(DAYS), zeros(DAYS), zeros(DAYS)
    h_acc, h_valid, h_total = zeros(HOURS), zeros(HOURS), zeros(HOURS)
    for chute_id, day, n_accounts, rows in connection.execute(
            f"SELECT chute_id, date_trunc('day', hour_start), count(DISTINCT user_id), sum(invocation_rows)::BIGINT FROM {va} GROUP BY ALL").fetchall():
        i = _index(day, window_start, day_step, DAYS)
        d_acc[chute_id][i], d_valid[chute_id][i] = int(n_accounts), int(rows)
    for chute_id, hour, n_accounts, rows in connection.execute(
            f"SELECT chute_id, hour_start, count(DISTINCT user_id), sum(invocation_rows)::BIGINT FROM {va} GROUP BY ALL").fetchall():
        i = _index(hour, window_start, hour_step, HOURS)
        h_acc[chute_id][i], h_valid[chute_id][i] = int(n_accounts), int(rows)
    union = f"(SELECT chute_id, hour_start, invocation_rows FROM {va} UNION ALL SELECT chute_id, hour_start, invocation_rows FROM {ia})"
    for chute_id, hour, rows in connection.execute(
            f"SELECT chute_id, hour_start, sum(invocation_rows)::BIGINT FROM {union} GROUP BY ALL").fetchall():
        h_total[chute_id][_index(hour, window_start, hour_step, HOURS)] = int(rows)
    for chute_id in chutes:
        for i in range(HOURS):
            d_total[chute_id][i // 24] += h_total[chute_id][i]
    rows = {c: _assemble(c, accounts.get(c, EMPTY_STATS), invalid.get(c, {}), d_acc[c], d_valid[c], d_total[c],
                         h_acc[c], h_valid[c], h_total[c]) for c in chutes}
    _check_conservation(rows)
    invalid_chute = {f"{cs}/{as_}": int(n) for cs, as_, n in connection.execute(
        f"SELECT chute_status, account_status, sum(invocation_rows)::BIGINT FROM {ic} GROUP BY ALL ORDER BY ALL").fetchall()}
    key_dupes = connection.execute(
        f"SELECT count(*) FROM (SELECT chute_id, user_id, hour_start FROM {va} GROUP BY ALL HAVING count(*) > 1)").fetchone()[0]
    return {"chutes": rows, "invalid_chute_rows": invalid_chute, "duplicate_account_hour_keys": int(key_dupes),
            "implementation": "duckdb"}


# ---------------------------------------------------------------------------
# Implementation 2: PyArrow + Python (independent of DuckDB)
# ---------------------------------------------------------------------------


def compute_metrics_arrow(paths: Mapping[str, str], window_start: datetime) -> dict[str, Any]:
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    va = pq.read_table(paths["account_hour"], columns=["chute_id", "user_id", "hour_start", "invocation_rows"])
    ia = pq.read_table(paths["invalid_account_hour"], columns=["chute_id", "account_status", "hour_start", "invocation_rows"])
    ic = pq.read_table(paths["invalid_chute_hour"], columns=["chute_status", "account_status", "hour_start", "invocation_rows"])
    start_us = int((window_start - datetime(1970, 1, 1)) / timedelta(microseconds=1))

    def hour_index(table):
        us = pc.cast(table["hour_start"], "int64")
        return pc.divide(pc.subtract(us, start_us), 3_600_000_000)

    va = va.append_column("h", hour_index(va))
    ia = ia.append_column("h", hour_index(ia))
    for table in (va, ia):
        if len(table) and (pc.min(table["h"]).as_py() < 0 or pc.max(table["h"]).as_py() >= HOURS):
            raise ValueError("hour outside the 168-hour grid")
    va = va.append_column("d", pc.divide(va["h"], 24))

    per_account = va.group_by(["chute_id", "user_id"]).aggregate([("invocation_rows", "sum")])
    encoded = pc.dictionary_encode(per_account["chute_id"].combine_chunks())
    names = encoded.dictionary.to_pylist()
    index = encoded.indices.to_numpy(zero_copy_only=False).astype(np.int64)
    counts = per_account["invocation_rows_sum"].to_numpy().astype(np.int64)
    if counts.size and int(counts.sum()) >= 3_000_000_000:
        raise ValueError("int64 sum-of-squares bound exceeded")
    order = np.lexsort((-counts, index))  # by chute, then count descending
    index, counts = index[order], counts[order]
    bounds = np.flatnonzero(np.diff(index)) + 1
    accounts: dict[str, dict[str, int]] = {}
    for part_index, part in zip(np.split(index, bounds), np.split(counts, bounds)):
        if part.size:
            accounts[names[int(part_index[0])]] = {"accounts": int(part.size), "valid": int(part.sum()), "largest": int(part[0]),
                                                   "top10": int(part[:TOP_K].sum()), "sum_squares": int((part * part).sum())}
    invalid: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for chute_id, status, count in zip(ia["chute_id"].to_pylist(), ia["account_status"].to_pylist(), ia["invocation_rows"].to_pylist()):
        invalid[chute_id][status] += int(count)
    chutes = sorted(set(accounts) | set(invalid))
    d_acc = {c: [0] * DAYS for c in chutes}
    d_valid = {c: [0] * DAYS for c in chutes}
    d_total = {c: [0] * DAYS for c in chutes}
    h_acc = {c: [0] * HOURS for c in chutes}
    h_valid = {c: [0] * HOURS for c in chutes}
    h_total = {c: [0] * HOURS for c in chutes}
    daily = va.group_by(["chute_id", "d"]).aggregate([("user_id", "count_distinct"), ("invocation_rows", "sum")])
    for c, d, n, r in zip(*(daily[k].to_pylist() for k in ("chute_id", "d", "user_id_count_distinct", "invocation_rows_sum"))):
        d_acc[c][d], d_valid[c][d] = int(n), int(r)
    hourly = va.group_by(["chute_id", "h"]).aggregate([("user_id", "count_distinct"), ("invocation_rows", "sum")])
    for c, h, n, r in zip(*(hourly[k].to_pylist() for k in ("chute_id", "h", "user_id_count_distinct", "invocation_rows_sum"))):
        h_acc[c][h], h_valid[c][h] = int(n), int(r)
    combined = pa.concat_tables([va.select(["chute_id", "h", "invocation_rows"]), ia.select(["chute_id", "h", "invocation_rows"])], promote_options="default")
    totals = combined.group_by(["chute_id", "h"]).aggregate([("invocation_rows", "sum")])
    for c, h, r in zip(*(totals[k].to_pylist() for k in ("chute_id", "h", "invocation_rows_sum"))):
        h_total[c][h] += int(r)
        d_total[c][h // 24] += int(r)
    rows = {c: _assemble(c, accounts.get(c, EMPTY_STATS), invalid.get(c, {}), d_acc[c], d_valid[c], d_total[c],
                         h_acc[c], h_valid[c], h_total[c]) for c in chutes}
    _check_conservation(rows)
    invalid_chute: dict[str, int] = defaultdict(int)
    for cs, as_, n in zip(ic["chute_status"].to_pylist(), ic["account_status"].to_pylist(), ic["invocation_rows"].to_pylist()):
        invalid_chute[f"{cs}/{as_}"] += int(n)
    keys = va.group_by(["chute_id", "user_id", "hour_start"]).aggregate([("invocation_rows", "count")])
    dupes = int(pc.sum(pc.greater(keys["invocation_rows_count"], 1)).as_py() or 0)
    return {"chutes": rows, "invalid_chute_rows": dict(sorted(invalid_chute.items())), "duplicate_account_hour_keys": dupes,
            "implementation": "pyarrow"}


# ---------------------------------------------------------------------------
# Derived metrics, classification, ranking, shortlist
# ---------------------------------------------------------------------------


def concentration(row: Mapping[str, Any]) -> dict[str, Any]:
    v = row["valid_account_invocation_rows"]
    if v == 0:
        undefined = "undefined (no valid-account invocation rows)"
        return {"concentration_denominator": "valid_account_invocation_rows", "concentration_denominator_rows": 0,
                "largest_account_share": undefined, "top10_account_share": undefined, "hhi": undefined,
                "effective_accounts": undefined, "concentration_defined": False}
    hhi = Fraction(row["sum_squared_account_invocation_rows"], v * v)
    return {
        "concentration_denominator": "valid_account_invocation_rows",
        "concentration_denominator_rows": v,
        "largest_account_share": float(Fraction(row["largest_account_invocation_rows"], v)),
        "top10_account_share": float(Fraction(row["top10_account_invocation_rows"], v)),
        "hhi": float(hhi),
        "effective_accounts": float(1 / hhi),
        "concentration_defined": True,
    }


def daily_summary(row: Mapping[str, Any]) -> dict[str, Any]:
    daily = row["daily_distinct_valid_accounts"]
    return {
        "median_daily_distinct_valid_accounts": statistics.median(daily),  # ordinary median of all 7 days (zeros included)
        "min_daily_distinct_valid_accounts": min(daily),
        "max_daily_distinct_valid_accounts": max(daily),
        "all_seven_days_observed_rows": all(r > 0 for r in row["daily_observed_invocation_rows"]),
        "all_seven_days_valid_account_rows": all(r > 0 for r in row["daily_valid_account_invocation_rows"]),
    }


def hourly_diagnostics(row: Mapping[str, Any], window_start: datetime) -> dict[str, Any]:
    accounts = row["hourly_distinct_valid_accounts"]
    observed = row["hourly_observed_invocation_rows"]
    assert len(accounts) == len(observed) == HOURS
    hours = hour_grid(window_start)
    median = statistics.median(accounts)  # conventional midpoint median of 168 values
    order_statistic = sorted(accounts)[(HOURS + 1) // 2 - 1]  # x_(ceil(n/2))
    busiest = sorted(range(HOURS), key=lambda i: (-observed[i], hours[i]))[:BUSIEST_HOURS]
    total = sum(observed)
    zero = sum(1 for a in accounts if a == 0)
    return {
        "median_hourly_distinct_valid_accounts_midpoint": median,
        "median_hourly_distinct_valid_accounts_order_statistic": order_statistic,
        "max_hourly_distinct_valid_accounts": max(accounts),
        "zero_activity_hours": zero,
        "zero_activity_hour_share": zero / HOURS,
        "busiest_24_individual_hours_by_observed_rows": [hours[i].isoformat(sep=" ") for i in sorted(busiest)],
        "share_of_observed_rows_in_busiest_24_individual_hours": (sum(observed[i] for i in busiest) / total) if total else "undefined (no rows)",
        "max_to_median_hourly_distinct_valid_accounts": (max(accounts) / median) if median > 0 else "undefined (median zero)",
        "hourly_distinct_valid_accounts": list(accounts),
        "zero_activity_definition": "an hour with no valid-account invocation rows (zero distinct valid accounts)",
    }


def _checks(row: Mapping[str, Any], median_daily: Fraction | int) -> dict[str, Any]:
    v = row["valid_account_invocation_rows"]
    return {"v": v, "accounts": row["distinct_valid_accounts"], "largest": row["largest_account_invocation_rows"],
            "top10": row["top10_account_invocation_rows"], "median_daily": Fraction(median_daily)}


def classify(row: Mapping[str, Any]) -> dict[str, Any]:
    """Primary / secondary / near-threshold status with exact integer comparisons."""
    summary = daily_summary(row)
    x = _checks(row, Fraction(summary["median_daily_distinct_valid_accounts"]))
    coverage = summary["all_seven_days_valid_account_rows"]
    defined = x["v"] > 0
    out: dict[str, Any] = {"coverage_all_seven_days_valid_account_rows": coverage, "concentration_defined": defined}
    for name, c in CRITERIA.items():
        passes = {
            "accounts": x["accounts"] >= c["min_accounts"],
            "largest_share": defined and x["largest"] * MAX_LARGEST_SHARE.denominator <= x["v"] * MAX_LARGEST_SHARE.numerator,
            "top10_share": defined and x["top10"] * MAX_TOP10_SHARE.denominator <= x["v"] * MAX_TOP10_SHARE.numerator,
            "median_daily_accounts": x["median_daily"] >= c["min_median_daily_accounts"],
        }
        near_limit = 1 - NEAR_RELATIVE, 1 + NEAR_RELATIVE
        within = {
            "accounts": x["accounts"] >= near_limit[0] * c["min_accounts"],
            "largest_share": defined and Fraction(x["largest"], x["v"]) <= near_limit[1] * MAX_LARGEST_SHARE,
            "top10_share": defined and Fraction(x["top10"], x["v"]) <= near_limit[1] * MAX_TOP10_SHARE,
            "median_daily_accounts": x["median_daily"] >= near_limit[0] * c["min_median_daily_accounts"],
        }
        failing = [k for k in NUMERICAL_CRITERIA if not passes[k]]
        qualified = defined and not failing and coverage
        near = defined and coverage and len(failing) == 1 and within[failing[0]]
        out[name] = {"criteria_results": passes, "failing_numerical_criteria": failing, "qualified": qualified,
                     "near_threshold": near, "near_threshold_criterion": failing[0] if near else None}
    if out["primary"]["qualified"]:
        out["status"] = "primary"
    elif out["secondary"]["qualified"]:
        out["status"] = "secondary"
    else:
        out["status"] = "not_qualified"
    # A near-threshold flag is reported only for categories the chute does not already satisfy.
    out["near_threshold_categories"] = [
        name for name in ("primary", "secondary")
        if out[name]["near_threshold"] and not out["primary"]["qualified"] and not (name == "secondary" and out["secondary"]["qualified"])
    ]
    invalid, observed = row["invalid_account_invocation_rows"], row["observed_invocation_rows"]
    out["invalid_account_share"] = (invalid / observed) if observed else "undefined (no rows)"
    out["account_validity_uncertain"] = bool(observed) and Fraction(invalid, observed) > INVALID_SHARE_FLAG
    return out


def ranking_key(row: Mapping[str, Any]) -> tuple:
    return (-row["distinct_valid_accounts"], -row["observed_invocation_rows"], row["chute_id"])


def screen(metrics: Mapping[str, Any], window_start: datetime) -> dict[str, Any]:
    """Ranking of every observed chute plus classification and the shortlist."""
    rows = sorted(metrics["chutes"].values(), key=ranking_key)
    ranked = []
    for rank, row in enumerate(rows, start=1):
        entry = {"rank": rank, **{k: v for k, v in row.items() if not k.startswith("hourly_")},
                 **concentration(row), **daily_summary(row), "classification": classify(row)}
        ranked.append(entry)
    by_id = {r["chute_id"]: r for r in ranked}
    shortlist = sorted(
        {r["chute_id"] for r in ranked[:SHORTLIST_TOP]}
        | {r["chute_id"] for r in ranked if r["classification"]["status"] != "not_qualified" or r["classification"]["near_threshold_categories"]},
        key=lambda c: by_id[c]["rank"],
    )
    diagnostics = {c: hourly_diagnostics(metrics["chutes"][c], window_start) for c in shortlist}
    counts = {
        "observed_chute_ids": len(ranked),
        "primary": sum(r["classification"]["status"] == "primary" for r in ranked),
        "secondary": sum(r["classification"]["status"] == "secondary" for r in ranked),
        "near_threshold": sum(bool(r["classification"]["near_threshold_categories"]) for r in ranked),
        "account_validity_uncertain": sum(r["classification"]["account_validity_uncertain"] for r in ranked),
        "concentration_undefined": sum(not r["concentration_defined"] for r in ranked),
    }
    totals = {
        "observed_invocation_rows_valid_chutes": sum(r["observed_invocation_rows"] for r in ranked),
        "valid_account_invocation_rows": sum(r["valid_account_invocation_rows"] for r in ranked),
        "invalid_account_invocation_rows": sum(r["invalid_account_invocation_rows"] for r in ranked),
        "invalid_chute_invocation_rows": sum(metrics["invalid_chute_rows"].values()),
    }
    totals["in_window_invocation_rows"] = totals["observed_invocation_rows_valid_chutes"] + totals["invalid_chute_invocation_rows"]
    return {"ranking": ranked, "shortlist": shortlist, "shortlist_hourly_diagnostics": diagnostics,
            "counts": counts, "totals": totals, "invalid_chute_rows": metrics["invalid_chute_rows"],
            "duplicate_account_hour_keys": metrics["duplicate_account_hour_keys"]}


def compare_metrics(a: Mapping[str, Any], b: Mapping[str, Any]) -> list[str]:
    """Exact differences between two metric results (empty list means identical)."""
    diffs = []
    if set(a["chutes"]) != set(b["chutes"]):
        diffs.append("chute sets differ")
    for chute_id in sorted(set(a["chutes"]) & set(b["chutes"])):
        for key, value in a["chutes"][chute_id].items():
            if b["chutes"][chute_id].get(key) != value:
                diffs.append(f"{chute_id}.{key}")
    if a["invalid_chute_rows"] != b["invalid_chute_rows"]:
        diffs.append("invalid_chute_rows")
    if a["duplicate_account_hour_keys"] != b["duplicate_account_hour_keys"]:
        diffs.append("duplicate_account_hour_keys")
    return diffs


# ---------------------------------------------------------------------------
# Metadata matching
# ---------------------------------------------------------------------------

# Existing evidence (Step 1.4d, primary model documentation for these exact
# chute_id + metadata-name pairs in round 1).  A later-round chute is labelled
# from this evidence only when both its chute_id and its pinned metadata name
# match; otherwise its service type is unverified.  No name-based inference.
PRIOR_SERVICE_EVIDENCE: dict[str, tuple[str, str]] = {
    "154ad01c-a431-5744-83c8-651215124360": ("deepseek-ai/DeepSeek-V3-0324", "text_generation_verified_step_1_4d"),
    "de510462-c319-543b-9c67-00bcf807d2a7": ("deepseek-ai/DeepSeek-R1", "text_generation_verified_step_1_4d"),
    "aef797d4-f375-5beb-9986-3ad245947469": ("tngtech/DeepSeek-R1T-Chimera", "text_generation_verified_step_1_4d"),
    "46533f4b-b572-52e6-8a84-1615fcdcd12c": ("Qwen/Qwen3-235B-A22B", "text_generation_verified_step_1_4d"),
    "fa4181ad-0cf1-5531-afdb-bbffbf2ff945": ("deepseek-ai/DeepSeek-V3", "text_generation_verified_step_1_4d"),
    "44e8f7a0-67f3-51a2-bd4a-5f75b88a9132": ("microsoft/MAI-DS-R1-FP8", "text_generation_verified_step_1_4d"),
    "41d0bdad-9127-5d30-8d9f-e743577f4293": ("Qwen/Qwen2.5-VL-32B-Instruct", "multimodal_vision_language_step_1_4d"),
}
MOTIVATING_CHUTE_ID = "154ad01c-a431-5744-83c8-651215124360"


def metadata_index(records: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    by_key: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    null_keys = 0
    for record in records:
        if record.get("chute_id") is None:
            null_keys += 1
        else:
            by_key[record["chute_id"]].append(record)
    return {"by_key": by_key, "null_key_rows": null_keys,
            "duplicate_keys": sorted(k for k, v in by_key.items() if len(v) > 1)}


def match_metadata(chute_ids: Sequence[str], index: Mapping[str, Any], provenance: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    names: dict[str, list[str]] = defaultdict(list)
    for chute_id in chute_ids:
        records = index["by_key"].get(chute_id, [])
        if len(records) == 1:
            record = records[0]
            entry = {"metadata_status": "matched", "model_name": record.get("name"),
                     "supported_gpus": record.get("supported_gpus"), "metadata_provenance": provenance}
            if record.get("name") is not None:
                names[record["name"]].append(chute_id)
        elif len(records) > 1:
            entry = {"metadata_status": "ambiguous_duplicate_key", "model_name": None, "supported_gpus": None,
                     "candidate_names": sorted({str(r.get("name")) for r in records}), "metadata_provenance": provenance}
        else:
            entry = {"metadata_status": "unmatched", "model_name": None, "supported_gpus": None, "metadata_provenance": provenance}
        prior = PRIOR_SERVICE_EVIDENCE.get(chute_id)
        if prior and entry["metadata_status"] == "matched" and entry["model_name"] == prior[0]:
            entry["service_type_status"] = prior[1]
        else:
            entry["service_type_status"] = "unverified"
        out[chute_id] = entry
    for name, ids in names.items():
        for chute_id in ids:
            out[chute_id]["other_observed_chute_ids_with_same_name"] = sorted(set(ids) - {chute_id})
    return out
