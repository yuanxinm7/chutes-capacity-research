"""Step 5 B2 focused descriptive diagnostics (local, read-only; no randomization).

Inputs: the completed, verified B2 run directory (block derivatives, minute grids,
accounting) and the six immutable round-2 block sources (read-only, for
request-level fields such as function name, TTFT, completion time and extreme
records).  Output: one JSON written once (refuses to overwrite) under the
Git-excluded ``outputs/step_5_round2_b2/``, embedding this script's SHA-256.

Conventions:
* Order statistics: ascending x_(ceil(q n)), one-based, over *all* observation
  minutes including zero-demand minutes (p99 index 9980 / 19959 / 59876 for
  7 / 14 / 42 days).
* Busiest 1%: ceil(n/100) minutes ranked by value descending, ties broken by the
  earlier minute (round-1 convention): 101 / 202 / 605 minutes.
* "Recorded" token demand = all eligible-value requests without any input cap;
  "primary" = it <= 131072; "sensitivity" = it <= 163840.  Missing = it and ot
  both null (no other invalid category occurs in round 2).
* Diagnostic boundary B = 1970-03-31 12:00:00 (hour-aligned; from the observed
  hourly offered-account series).  Descriptive only: not a regime boundary, not
  used for windows, filters or randomization.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import sys
import time
from typing import Any, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402

from src.round2_filtering import busiest_count, busiest_minutes, order_statistic, window_summary  # noqa: E402
from scripts.run_step_5_b2_filtering import build_config  # noqa: E402

WORKSPACE = Path(__file__).resolve().parents[1]
RUNS_ROOT = WORKSPACE / "outputs" / "step_5_round2_b2"
BOUNDARY = datetime(1970, 3, 31, 12)
WINDOWS = {"b1": ["b1"], "b2": ["b2"], "b3": ["b3"], "b4": ["b4"], "b5": ["b5"], "b6": ["b6"],
           "w1_03-21_04-04": ["b1", "b2"], "w2_04-04_04-18": ["b3", "b4"], "w3_04-18_05-02": ["b5", "b6"],
           "full_42d": ["b1", "b2", "b3", "b4", "b5", "b6"]}
QS = (0.5, 0.9, 0.99)


def lit(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def ts(value: datetime) -> str:
    return f"TIMESTAMP {lit(value.isoformat(sep=' '))}"


def rows(connection: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    result = connection.execute(sql)
    names = [d[0] for d in result.description]
    def norm(v: Any) -> Any:
        if isinstance(v, datetime):
            return v.isoformat(sep=" ")
        if isinstance(v, Decimal):
            return int(v) if v == v.to_integral_value() else float(v)
        return v
    return [{n: norm(v) for n, v in zip(names, r)} for r in result.fetchall()]


def ratio(numerator: float, denominator: float) -> float | None:
    return None if not denominator else numerator / denominator


def concentration(values: Sequence[float]) -> dict[str, Any]:
    ordered = sorted((v for v in values if v > 0), reverse=True)
    total = sum(ordered)
    n = len(ordered)
    if not total:
        return {"accounts_with_positive_value": 0, "total": 0}
    cumulative, reach50, reach90 = 0.0, None, None
    for index, value in enumerate(ordered, 1):
        cumulative += value
        if reach50 is None and cumulative >= 0.5 * total:
            reach50 = index
        if reach90 is None and cumulative >= 0.9 * total:
            reach90 = index
    top1pct = max(1, math.ceil(n / 100))
    return {
        "accounts_with_positive_value": n, "total": total,
        "top1_share": ordered[0] / total, "top10_share": sum(ordered[:10]) / total, "top100_share": sum(ordered[:100]) / total,
        "top_1pct_accounts": top1pct, "top_1pct_share": sum(ordered[:top1pct]) / total,
        "accounts_for_50pct": reach50, "accounts_for_90pct": reach90, "hhi": sum((v / total) ** 2 for v in ordered),
    }


def quantiles(values: Sequence[float]) -> dict[str, Any]:
    return {**{f"p{int(q * 100)}": order_statistic(values, q) for q in QS}, "max": max(values), "n": len(values)}


def main(argv: list[str] | None = None) -> int:
    global BOUNDARY
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--boundary", default="1970-03-31 12:00:00", help="diagnostic boundary (default hour-aligned 1970-03-31 12:00:00)")
    arguments = parser.parse_args(argv)
    BOUNDARY = datetime.fromisoformat(arguments.boundary)
    run_dir, output = arguments.run_dir.resolve(), arguments.output.resolve()
    if RUNS_ROOT.resolve() not in output.parents:
        raise SystemExit(f"output must be inside {RUNS_ROOT}")
    if output.exists():
        raise SystemExit(f"refusing to overwrite {output}")
    if not (run_dir / "B2_COMPLETE.json").exists():
        raise SystemExit("B2 run is not complete")
    started = time.time()
    config = build_config(False)
    blocks = {b.block_id: b for b in config.blocks}
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET temp_directory = ?", [str(RUNS_ROOT / "diagnostics_tmp")])
    con.execute("SET max_temp_directory_size = '30GB'")
    comb = "read_parquet([" + ", ".join(lit(run_dir / "blocks" / b / "combined_account_minute.parquet") for b in blocks) + "])"
    grid_src = "read_parquet([" + ", ".join(lit(run_dir / "blocks" / b / "minute_grid.parquet") for b in blocks) + "])"
    src = "read_parquet([" + ", ".join(lit(blocks[b].source_path) for b in blocks) + "])"
    out: dict[str, Any] = {"boundary": BOUNDARY.isoformat(sep=" "), "conventions": __doc__}

    # ---------------------------------------------------------------- windows and per-day accounting
    out["windows"] = {name: window_summary(con, run_dir, [blocks[b] for b in members]) for name, members in WINDOWS.items()}
    full = out["windows"]["full_42d"]
    combined_totals = con.execute(f"SELECT sum(offered_request_count), sum(c131_request_count), sum(c131_it_tokens), sum(c131_ot_tokens), sum(c163_request_count) FROM {comb}").fetchone()
    out["combined_equals_full_window_accounting"] = (
        [int(v) for v in combined_totals] == [full["totals"]["valid_account_requests"], full["totals"]["c131_included_requests"], full["totals"]["c131_included_it_tokens"],
                                             full["totals"]["c131_included_ot_tokens"], full["totals"]["c163_included_requests"]])
    days = []
    for b in blocks:
        days += json.loads((run_dir / "blocks" / b / "accounting.json").read_text())["days"]
    daily_accounts = {r["day"]: r for r in rows(con, f"""
        SELECT date_trunc('day', minute_start) AS day, count(DISTINCT user_id) AS offered_accounts,
               count(DISTINCT user_id) FILTER (WHERE jointly_valid_token_requests > 0) AS recorded_accounts,
               count(DISTINCT user_id) FILTER (WHERE c131_request_count > 0) AS c131_accounts,
               count(DISTINCT user_id) FILTER (WHERE jointly_missing_it_ot_requests > 0) AS accounts_with_missing
        FROM {comb} GROUP BY 1 ORDER BY 1""")}
    for d in days:
        d.update({k: v for k, v in daily_accounts[d["day"]].items() if k != "day"})
    out["daily"] = days

    # ---------------------------------------------------------------- minute grid (full window) in memory
    grid = rows(con, f"SELECT * FROM {grid_src} ORDER BY minute_start")
    minutes = [datetime.fromisoformat(r["minute_start"]) for r in grid]
    if len(grid) != 60480:
        raise SystemExit("full grid incomplete")
    col = {k: [r[k] for r in grid] for k in grid[0]}

    # ---------------------------------------------------------------- 1. March 31 population change
    hourly = rows(con, f"""
        WITH h AS (SELECT date_trunc('hour', minute_start) AS hour, count(DISTINCT user_id) AS offered_accounts,
                          count(DISTINCT user_id) FILTER (WHERE c131_request_count > 0) AS c131_accounts
                   FROM {comb} GROUP BY 1),
             g AS (SELECT date_trunc('hour', minute_start) AS hour, sum(offered_requests) AS offered_requests,
                          sum(jointly_missing_it_ot_requests) AS missing_requests, sum(recorded_requests) AS recorded_requests,
                          sum(recorded_it_tokens) AS recorded_it_tokens, sum(recorded_ot_tokens) AS recorded_ot_tokens,
                          sum(c131_requests) AS c131_requests, sum(c131_it_tokens) AS c131_it_tokens, sum(c131_ot_tokens) AS c131_ot_tokens,
                          sum(ttft_missing_requests) AS ttft_missing, sum(completed_at_missing_requests) AS completed_missing
                   FROM {grid_src} GROUP BY 1)
        SELECT g.*, coalesce(h.offered_accounts, 0) AS offered_accounts, coalesce(h.c131_accounts, 0) AS c131_accounts
        FROM g LEFT JOIN h USING (hour) ORDER BY hour""")
    out["hourly_full_window"] = hourly
    out["minute_level_03_31_10_to_14"] = [r for r in grid if datetime(1970, 3, 31, 10) <= datetime.fromisoformat(r["minute_start"]) < datetime(1970, 3, 31, 14)]
    accounts = rows(con, f"""
        SELECT user_id,
               sum(offered_request_count) FILTER (WHERE minute_start < {ts(BOUNDARY)}) AS pre_offered,
               sum(offered_request_count) FILTER (WHERE minute_start >= {ts(BOUNDARY)}) AS post_offered,
               sum(jointly_missing_it_ot_requests) FILTER (WHERE minute_start < {ts(BOUNDARY)}) AS pre_missing,
               sum(jointly_missing_it_ot_requests) FILTER (WHERE minute_start >= {ts(BOUNDARY)}) AS post_missing,
               sum(recorded_it_tokens) FILTER (WHERE minute_start < {ts(BOUNDARY)}) AS pre_recorded_it,
               sum(recorded_it_tokens) FILTER (WHERE minute_start >= {ts(BOUNDARY)}) AS post_recorded_it,
               sum(c131_it_tokens) FILTER (WHERE minute_start < {ts(BOUNDARY)}) AS pre_c131_it,
               sum(c131_it_tokens) FILTER (WHERE minute_start >= {ts(BOUNDARY)}) AS post_c131_it,
               sum(c131_ot_tokens) FILTER (WHERE minute_start < {ts(BOUNDARY)}) AS pre_c131_ot,
               sum(c131_ot_tokens) FILTER (WHERE minute_start >= {ts(BOUNDARY)}) AS post_c131_ot,
               sum(ttft_missing_requests) AS ttft_missing, sum(completed_at_missing_requests) AS completed_missing,
               sum(offered_request_count) AS offered, sum(jointly_missing_it_ot_requests) AS missing,
               sum(c131_it_tokens) AS c131_it, sum(c131_ot_tokens) AS c131_ot, sum(recorded_ot_tokens) AS recorded_ot,
               sum(c163_request_count - c131_request_count) AS band_131_163_requests,
               sum(coalesce(c163_it_tokens, 0) - coalesce(c131_it_tokens, 0)) AS band_131_163_it,
               sum(jointly_valid_token_requests - c163_request_count) AS above_163840_requests,
               sum(coalesce(recorded_it_tokens, 0) - coalesce(c163_it_tokens, 0)) AS above_163840_it,
               {", ".join(f"sum(offered_request_count) FILTER (WHERE minute_start >= {ts(blocks[b].start)} AND minute_start < {ts(blocks[b].end)}) AS {b}_offered" for b in blocks)},
               sum(offered_request_count) FILTER (WHERE minute_start >= {ts(BOUNDARY - timedelta(days=1))} AND minute_start < {ts(BOUNDARY)}) AS last24_pre_offered,
               sum(offered_request_count) FILTER (WHERE minute_start >= {ts(BOUNDARY)} AND minute_start < {ts(BOUNDARY + timedelta(days=1))}) AS first24_post_offered,
               sum(offered_request_count) FILTER (WHERE minute_start >= {ts(BOUNDARY - timedelta(days=7))} AND minute_start < {ts(BOUNDARY)}) AS pre7_offered,
               sum(offered_request_count) FILTER (WHERE minute_start >= {ts(BOUNDARY)} AND minute_start < {ts(BOUNDARY + timedelta(days=7))}) AS post7_offered,
               sum(jointly_missing_it_ot_requests) FILTER (WHERE minute_start >= {ts(BOUNDARY - timedelta(days=7))} AND minute_start < {ts(BOUNDARY)}) AS pre7_missing,
               sum(jointly_missing_it_ot_requests) FILTER (WHERE minute_start >= {ts(BOUNDARY)} AND minute_start < {ts(BOUNDARY + timedelta(days=7))}) AS post7_missing,
               sum(c131_it_tokens) FILTER (WHERE minute_start >= {ts(BOUNDARY - timedelta(days=7))} AND minute_start < {ts(BOUNDARY)}) AS pre7_c131_it,
               sum(c131_it_tokens) FILTER (WHERE minute_start >= {ts(BOUNDARY)} AND minute_start < {ts(BOUNDARY + timedelta(days=7))}) AS post7_c131_it
        FROM {comb} GROUP BY user_id""")
    z = lambda v: v or 0  # noqa: E731

    def group_stats(members: list[dict[str, Any]], pre_key: str, post_key: str, miss_pre: str, miss_post: str, it_pre: str, it_post: str) -> dict[str, Any]:
        stats: dict[str, Any] = {"accounts": len(members)}
        for side, okey, mkey, ikey in (("pre", pre_key, miss_pre, it_pre), ("post", post_key, miss_post, it_post)):
            offered = sum(z(a[okey]) for a in members)
            missing = sum(z(a[mkey]) for a in members)
            stats[f"{side}_offered_requests"] = offered
            stats[f"{side}_missing_requests"] = missing
            stats[f"{side}_missing_rate"] = ratio(missing, offered)
            stats[f"{side}_c131_it_tokens"] = sum(z(a[ikey]) for a in members)
        return stats

    groups_full = {"pre_only": [], "post_only": [], "both": []}
    groups_7 = {"pre_only": [], "post_only": [], "both": []}
    for a in accounts:
        for target, pre, post in ((groups_full, z(a["pre_offered"]), z(a["post_offered"])), (groups_7, z(a["pre7_offered"]), z(a["post7_offered"]))):
            if pre and post:
                target["both"].append(a)
            elif pre:
                target["pre_only"].append(a)
            elif post:
                target["post_only"].append(a)
    population: dict[str, Any] = {
        "definition": "pre = [1970-03-21 00:00, B); post = [B, 1970-05-02 00:00); balanced = 7 days each side of B",
        "full_sides": {g: {**group_stats(m, "pre_offered", "post_offered", "pre_missing", "post_missing", "pre_c131_it", "post_c131_it"),
                           "pre_c131_ot_tokens": sum(z(a["pre_c131_ot"]) for a in m), "post_c131_ot_tokens": sum(z(a["post_c131_ot"]) for a in m)} for g, m in groups_full.items()},
        "balanced_7_days": {g: group_stats(m, "pre7_offered", "post7_offered", "pre7_missing", "post7_missing", "pre7_c131_it", "post7_c131_it") for g, m in groups_7.items()},
    }
    pre_accounts = [a for a in accounts if z(a["pre_offered"])]
    last24 = [a for a in accounts if z(a["last24_pre_offered"])]
    population["continuation"] = {
        "accounts_active_pre": len(pre_accounts),
        "pre_accounts_active_any_time_post": sum(1 for a in pre_accounts if z(a["post_offered"])),
        "pre_accounts_active_in_week": {b: sum(1 for a in pre_accounts if z(a[f"{b}_offered"])) for b in ("b3", "b4", "b5", "b6")},
        "accounts_active_last24h_pre": len(last24),
        "last24h_pre_accounts_active_first24h_post": sum(1 for a in last24 if z(a["first24_post_offered"])),
        "last24h_pre_accounts_active_in_week": {b: sum(1 for a in last24 if z(a[f"{b}_offered"])) for b in ("b3", "b4", "b5", "b6")},
        "post_offered_requests_from_accounts_also_active_pre": sum(z(a["post_offered"]) for a in groups_full["both"]),
        "post_offered_requests_total": sum(z(a["post_offered"]) for a in accounts),
        "note": "Absence after B means only 'not subsequently observed in this dataset'.",
    }
    population["concentration"] = {
        side: {metric: concentration([z(a[f"{side}_{metric}"]) for a in accounts]) for metric in ("offered", "missing", "c131_it", "c131_ot")}
        for side in ("pre", "post")
    }
    population["concentration_balanced_7_days"] = {
        side: {metric: concentration([z(a[f"{side}7_{metric}"]) for a in accounts]) for metric in ("offered", "missing", "c131_it")} for side in ("pre", "post")
    }
    side = f"CASE WHEN started_at < {ts(BOUNDARY)} THEN 'pre' ELSE 'post' END"
    population["request_level_by_side"] = rows(con, f"""
        SELECT {side} AS side, function_name, (it IS NULL AND ot IS NULL) AS tokens_missing, ttft IS NULL AS ttft_missing,
               completed_at IS NULL AS completed_missing, count(*) AS requests
        FROM {src} GROUP BY ALL ORDER BY ALL""")
    out["population_change"] = population
    dominant: dict[str, Any] = {}
    spans = {**{b: (blocks[b].start, blocks[b].end) for b in blocks}, "pre": (blocks["b1"].start, BOUNDARY), "post": (BOUNDARY, blocks["b6"].end),
             "full_42d": (blocks["b1"].start, blocks["b6"].end)}
    for label, (lo, hi) in spans.items():
        totals = con.execute(f"SELECT sum(offered_request_count), sum(c131_it_tokens), sum(c131_ot_tokens), sum(jointly_missing_it_ot_requests) FROM {comb} WHERE minute_start >= {ts(lo)} AND minute_start < {ts(hi)}").fetchone()
        span_minutes = int((hi - lo).total_seconds() // 60)
        top = rows(con, f"""SELECT user_id, sum(offered_request_count) AS offered, sum(c131_it_tokens) AS c131_it, sum(c131_ot_tokens) AS c131_ot,
                                   sum(jointly_missing_it_ot_requests) AS missing, count(*) AS active_minutes
                            FROM {comb} WHERE minute_start >= {ts(lo)} AND minute_start < {ts(hi)} GROUP BY user_id ORDER BY offered DESC, user_id LIMIT 5""")
        for r in top:
            r.update(offered_share=ratio(r["offered"], totals[0]), c131_it_share=ratio(r["c131_it"], totals[1]), c131_ot_share=ratio(r["c131_ot"], totals[2]),
                     missing_share=ratio(r["missing"], totals[3]), missing_rate=ratio(r["missing"], r["offered"]), active_minute_share=r["active_minutes"] / span_minutes)
        dominant[label] = {"minutes": span_minutes, "top_offered_accounts": top}
    out["dominant_accounts"] = dominant

    # ---------------------------------------------------------------- 2. missingness
    missing = {"overall_rate": ratio(full["totals"]["jointly_missing_it_ot_requests"], full["totals"]["offered_requests"])}
    missing["by_window"] = {name: {"offered": w["totals"]["offered_requests"], "missing": w["totals"]["jointly_missing_it_ot_requests"],
                                   "rate": ratio(w["totals"]["jointly_missing_it_ot_requests"], w["totals"]["offered_requests"]),
                                   "ttft_missing_rate": ratio(w["totals"]["ttft_missing_requests"], w["totals"]["offered_requests"]),
                                   "completed_at_missing_rate": ratio(w["totals"]["completed_at_missing_requests"], w["totals"]["offered_requests"])}
                            for name, w in out["windows"].items()}
    missing["accounts"] = {"full": concentration([z(a["missing"]) for a in accounts]),
                           "accounts_with_any_missing": sum(1 for a in accounts if z(a["missing"])),
                           "accounts_total": len(accounts),
                           "offered_share_of_top10_missing_accounts": None}
    top10 = sorted(accounts, key=lambda a: (-z(a["missing"]), a["user_id"]))[:10]
    missing["accounts"]["offered_share_of_top10_missing_accounts"] = ratio(sum(z(a["offered"]) for a in top10), full["totals"]["valid_account_requests"])
    missing["accounts"]["top10_missing_accounts"] = [{"user_id": a["user_id"], "missing": z(a["missing"]), "offered": z(a["offered"]),
                                                      "missing_rate": ratio(z(a["missing"]), z(a["offered"])), "pre_offered": z(a["pre_offered"]), "post_offered": z(a["post_offered"])} for a in top10]
    rates_by_account = [ratio(z(a["missing"]), z(a["offered"])) for a in accounts if z(a["offered"]) >= 100]
    missing["accounts"]["per_account_missing_rate_accounts_with_100plus_requests"] = quantiles(rates_by_account)
    minute_rates = [r["jointly_missing_it_ot_requests"] / r["offered_requests"] for r in grid if r["offered_requests"]]
    missing["minute_rate_distribution_nonempty_minutes"] = quantiles(minute_rates)
    missing["hour_of_day"] = rows(con, f"""SELECT hour(minute_start) AS hour_of_day, sum(offered_requests) AS offered, sum(jointly_missing_it_ot_requests) AS missing,
                                                  sum(jointly_missing_it_ot_requests) / sum(offered_requests) AS rate FROM {grid_src} GROUP BY 1 ORDER BY 1""")
    missing["pre_post"] = {s: {"offered": sum(z(a[f"{s}_offered"]) for a in accounts), "missing": sum(z(a[f"{s}_missing"]) for a in accounts)} for s in ("pre", "post")}
    for s in missing["pre_post"].values():
        s["rate"] = ratio(s["missing"], s["offered"])

    def busiest_analysis(member_minutes: list[datetime], label: str) -> dict[str, Any]:
        index = {m: i for i, m in enumerate(minutes)}
        result = {}
        for metric in ("offered_requests", "recorded_it_tokens", "recorded_ot_tokens", "c131_it_tokens"):
            values = [col[metric][index[m]] for m in member_minutes]
            top = set(busiest_minutes(member_minutes, values))
            inside = [index[m] for m in member_minutes if m in top]
            outside = [index[m] for m in member_minutes if m not in top]
            def pooled(ix: list[int]) -> dict[str, Any]:
                offered = sum(col["offered_requests"][i] for i in ix)
                return {"minutes": len(ix), "offered": offered,
                        "missing_rate": ratio(sum(col["jointly_missing_it_ot_requests"][i] for i in ix), offered),
                        "ttft_missing_rate": ratio(sum(col["ttft_missing_requests"][i] for i in ix), offered),
                        "completed_at_missing_rate": ratio(sum(col["completed_at_missing_requests"][i] for i in ix), offered),
                        "minutes_pre_boundary": sum(1 for i in ix if minutes[i] < BOUNDARY)}
            result[metric] = {"inside_busiest": pooled(inside), "outside_busiest": pooled(outside)}
            result[metric]["busiest_set"] = sorted(m.isoformat(sep=" ") for m in top)
        sets = {k: set(v["busiest_set"]) for k, v in result.items()}
        result["overlaps"] = {f"{a}__{b}": len(sets[a] & sets[b]) for i, a in enumerate(sets) for b in list(sets)[i + 1:]}
        for v in result.values():
            if isinstance(v, dict) and "busiest_set" in v:
                v["busiest_set_size"] = len(v.pop("busiest_set"))
        result["label"] = label
        return result

    missing["busiest"] = {}
    for name, members in WINDOWS.items():
        if name.startswith("w") or name == "full_42d":
            start, end = blocks[members[0]].start, blocks[members[-1]].end
            missing["busiest"][name] = busiest_analysis([m for m in minutes if start <= m < end], name)
    out["missingness"] = missing

    def pearson(x: Sequence[float], y: Sequence[float]) -> float:
        n = len(x)
        mx, my = sum(x) / n, sum(y) / n
        sxy = sum((a - mx) * (b - my) for a, b in zip(x, y))
        sxx = sum((a - mx) ** 2 for a in x)
        syy = sum((b - my) ** 2 for b in y)
        return sxy / math.sqrt(sxx * syy)

    out["offered_vs_recorded"] = {name: {
        "pearson_offered_vs_recorded_requests": pearson(*[[col[k][i] for i, m in enumerate(minutes) if blocks[mem[0]].start <= m < blocks[mem[-1]].end] for k in ("offered_requests", "recorded_requests")]),
        "pearson_offered_requests_vs_recorded_it": pearson(*[[col[k][i] for i, m in enumerate(minutes) if blocks[mem[0]].start <= m < blocks[mem[-1]].end] for k in ("offered_requests", "recorded_it_tokens")]),
        "pearson_offered_requests_vs_missing": pearson(*[[col[k][i] for i, m in enumerate(minutes) if blocks[mem[0]].start <= m < blocks[mem[-1]].end] for k in ("offered_requests", "jointly_missing_it_ot_requests")]),
    } for name, mem in WINDOWS.items() if name.startswith("w") or name == "full_42d"}

    # ---------------------------------------------------------------- 3. extreme outputs
    extreme = rows(con, f"""
        SELECT user_id, invocation_id, started_at, completed_at, date_trunc('minute', started_at) AS minute_start, function_name, instance_id,
               CAST(it AS BIGINT) AS it, CAST(ot AS BIGINT) AS ot, ttft,
               CASE WHEN completed_at IS NOT NULL THEN epoch(completed_at) - epoch(started_at) END AS duration_seconds,
               (it <= 131072) AS survives_primary, (it <= 163840) AS survives_sensitivity
        FROM {src}
        WHERE ot IS NOT NULL AND isfinite(ot) AND ot >= 0 AND ot = floor(ot) AND it IS NOT NULL AND isfinite(it) AND it >= 0 AND it = floor(it) AND ot > 16384
        ORDER BY ot DESC, started_at""")
    index = {m: i for i, m in enumerate(minutes)}
    for r in extreme:
        i = index[datetime.fromisoformat(r["minute_start"])]
        r["minute_c131_ot_tokens"] = col["c131_ot_tokens"][i]
        r["minute_recorded_ot_tokens"] = col["recorded_ot_tokens"][i]
        r["share_of_minute_c131_ot"] = ratio(r["ot"], col["c131_ot_tokens"][i]) if r["survives_primary"] else None
    bands = {">16384": 16384, ">32768": 32768, ">131072": 131072, ">1000000": 1_000_000}
    out["extreme_outputs"] = {"records_above_32768": [r for r in extreme if r["ot"] > 32768],
                              "band_counts": {k: sum(1 for r in extreme if r["ot"] > v) for k, v in bands.items()},
                              "band_accounts": {k: len({r["user_id"] for r in extreme if r["ot"] > v}) for k, v in bands.items()},
                              "band_by_day": {k: sorted({r["minute_start"][:10] for r in extreme if r["ot"] > v}) for k, v in bands.items()},
                              "band_top_accounts": {k: sorted(((u, sum(1 for r in extreme if r["ot"] > v and r["user_id"] == u)) for u in {r["user_id"] for r in extreme if r["ot"] > v}), key=lambda x: (-x[1], x[0]))[:5] for k, v in bands.items()}}
    provisional = {}
    for label, threshold in (("excluding_ot_above_131072", 131072), ("excluding_ot_above_1000000", 1_000_000)):
        adjust = [0] * len(minutes)
        for r in extreme:
            if r["survives_primary"] and r["ot"] > threshold:
                adjust[index[datetime.fromisoformat(r["minute_start"])]] += r["ot"]
        per_window = {}
        for name, mem in WINDOWS.items():
            ix = [i for i, m in enumerate(minutes) if blocks[mem[0]].start <= m < blocks[mem[-1]].end]
            base = [col["c131_ot_tokens"][i] for i in ix]
            adj = [col["c131_ot_tokens"][i] - adjust[i] for i in ix]
            per_window[name] = {"approved_primary_ot_p99": order_statistic(base, 0.99), "approved_primary_ot_max": max(base),
                                "provisional_ot_p99": order_statistic(adj, 0.99), "provisional_ot_max": max(adj),
                                "affected_minutes": sum(1 for i in ix if adjust[i]),
                                "busiest_overlap": len(set(busiest_minutes([minutes[i] for i in ix], base)) & set(busiest_minutes([minutes[i] for i in ix], adj)))}
        provisional[label] = per_window
    out["extreme_outputs"]["provisional_descriptive_diagnostic_not_a_workload_definition"] = provisional

    # ---------------------------------------------------------------- 4. threshold comparison
    threshold: dict[str, Any] = {}
    for name, w in out["windows"].items():
        p, s = w["scenarios"]["primary_cap_131072"], w["scenarios"]["sensitivity_cap_163840"]
        t = w["totals"]
        threshold[name] = {
            "band_131073_163840_requests": s["included_requests"] - p["included_requests"],
            "band_it_tokens": s["included_it_tokens"] - p["included_it_tokens"], "band_ot_tokens": s["included_ot_tokens"] - p["included_ot_tokens"],
            "above_163840_requests": t["c163_excluded_input_above_cap"],
            "above_163840_it_tokens": t["recorded_it_tokens"] - s["included_it_tokens"],
            "primary": {k: p[k] for k in ("included_requests", "included_it_tokens", "included_ot_tokens", "it_tokens_p99", "it_tokens_max", "it_tokens_max_minute", "ot_tokens_p99", "ot_tokens_max", "requests_p99", "requests_max")},
            "sensitivity": {k: s[k] for k in ("included_requests", "included_it_tokens", "included_ot_tokens", "it_tokens_p99", "it_tokens_max", "it_tokens_max_minute", "ot_tokens_p99", "ot_tokens_max", "requests_p99", "requests_max")},
            "busiest_overlap": {m: len(set(p[f"{m}_busiest_one_percent"]) & set(s[f"{m}_busiest_one_percent"])) for m in ("requests", "it_tokens", "ot_tokens")},
            "busiest_size": w["busiest_one_percent_count"],
            "primary_busiest_it_minutes_on_04_29": sum(1 for m in p["it_tokens_busiest_one_percent"] if m.startswith("1970-04-29")),
            "sensitivity_busiest_it_minutes_on_04_29": sum(1 for m in s["it_tokens_busiest_one_percent"] if m.startswith("1970-04-29")),
        }
    threshold["account_concentration"] = {"band_131073_163840_requests": concentration([z(a["band_131_163_requests"]) for a in accounts]),
                                          "band_131073_163840_it": concentration([z(a["band_131_163_it"]) for a in accounts]),
                                          "above_163840_requests": concentration([z(a["above_163840_requests"]) for a in accounts])}
    threshold["by_day"] = [{"day": d["day"], "band_131073_163840": d["c163_included_requests"] - d["c131_included_requests"], "above_163840": d["c163_excluded_input_above_cap"]} for d in days]
    valid = "it IS NOT NULL AND isfinite(it) AND it >= 0 AND it = floor(it) AND ot IS NOT NULL AND isfinite(ot) AND ot >= 0 AND ot = floor(ot)"
    threshold["apr29_above_163840_by_account"] = rows(con, f"""
        SELECT user_id, count(*) AS requests, sum(CAST(it AS BIGINT)) AS it_tokens, min(started_at) AS first, max(started_at) AS last,
               min(CAST(it AS BIGINT)) AS min_it, max(CAST(it AS BIGINT)) AS max_it, quantile_disc(CAST(ot AS BIGINT), 0.5) AS median_ot
        FROM read_parquet({lit(blocks['b6'].source_path)}) WHERE {valid} AND it > 163840
          AND started_at >= TIMESTAMP '1970-04-28' AND started_at < TIMESTAMP '1970-04-30'
        GROUP BY user_id ORDER BY requests DESC, user_id LIMIT 10""")
    threshold["apr28_29_above_163840_by_hour"] = rows(con, f"""
        SELECT date_trunc('hour', started_at) AS hour, count(*) AS requests, count(DISTINCT user_id) AS accounts
        FROM read_parquet({lit(blocks['b6'].source_path)}) WHERE {valid} AND it > 163840
          AND started_at >= TIMESTAMP '1970-04-28' AND started_at < TIMESTAMP '1970-04-30' GROUP BY 1 ORDER BY 1""")
    threshold["apr29_above_163840_it_quantiles"] = rows(con, f"""
        SELECT quantile_disc(CAST(it AS BIGINT), [0.5, 0.9, 0.99]) AS it_q, count(DISTINCT CAST(it AS BIGINT)) AS distinct_it_values
        FROM read_parquet({lit(blocks['b6'].source_path)}) WHERE {valid} AND it > 163840 AND started_at >= TIMESTAMP '1970-04-29' AND started_at < TIMESTAMP '1970-04-30'""")
    out["threshold_comparison"] = threshold

    script = Path(__file__).read_bytes()
    out["script_sha256"] = hashlib.sha256(script).hexdigest()
    out["b2_complete"] = json.loads((run_dir / "B2_COMPLETE.json").read_text())
    out["elapsed_seconds"] = time.time() - started
    output.write_text(json.dumps(out, indent=1, sort_keys=True, default=str))
    print(json.dumps({"ok": True, "output": str(output), "elapsed_seconds": out["elapsed_seconds"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
