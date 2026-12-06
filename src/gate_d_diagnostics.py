"""Step 6 Gate D descriptive workload diagnostics (local, read-only DuckDB queries).

Inputs: the Gate D B2 derivatives of one candidate (combined account-minute rows and
minute grids), the candidate's Gate C request-level sources (request-level
missingness and extremes only), and — for the cross-round table — existing validated
round-1 and round-2 account-minute derivatives.  Round-1 and round-2 request-level
sources are never read.  Accounts are never matched across rounds: every account
identifier is used only inside its own window.

All calculations of shares, HHI, p99 and busiest sets use :mod:`src.gate_d_reports`.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

from src import gate_d_reports as rep
from src.round2_filtering import B2Config, busiest_minutes, order_statistic, window_summary

MEASURES = ("offered", "c131_requests", "c131_it", "c131_ot", "c163_requests", "c163_it", "c163_ot")
COMBINED_MEASURE_SQL = {
    "offered": "offered_request_count",
    "c131_requests": "coalesce(c131_request_count, 0)",
    "c131_it": "coalesce(c131_it_tokens, 0)",
    "c131_ot": "coalesce(c131_ot_tokens, 0)",
    "c163_requests": "coalesce(c163_request_count, 0)",
    "c163_it": "coalesce(c163_it_tokens, 0)",
    "c163_ot": "coalesce(c163_ot_tokens, 0)",
    "missing": "jointly_missing_it_ot_requests",
    "recorded_requests": "jointly_valid_token_requests",
    "band_131_163_requests": "coalesce(c163_request_count, 0) - coalesce(c131_request_count, 0)",
    "above_163840_requests": "jointly_valid_token_requests - coalesce(c163_request_count, 0)",
}


def lit(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def ts(value: datetime) -> str:
    return f"TIMESTAMP {lit(value.isoformat(sep=' '))}"


def files(paths: Sequence[Path]) -> str:
    return "read_parquet([" + ", ".join(lit(p) for p in paths) + "])"


def norm(v: Any) -> Any:
    if isinstance(v, datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return v


def rows(con, sql: str) -> list[dict[str, Any]]:
    result = con.execute(sql)
    names = [d[0] for d in result.description]
    return [{n: norm(v) for n, v in zip(names, r)} for r in result.fetchall()]


def ratio(a: float, b: float) -> float | None:
    return None if not b else a / b


def connect(temp_directory: Path):
    import duckdb

    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    temp_directory.mkdir(parents=True, exist_ok=True)
    con.execute("SET temp_directory = ?", [str(temp_directory)])
    con.execute("SET max_temp_directory_size = '30GB'")
    return con


# ---------------------------------------------------------------------------
# Generic account totals and minute series
# ---------------------------------------------------------------------------


def account_totals(con, source: str, measures: Mapping[str, str], start: datetime, end: datetime) -> dict[str, dict[str, int]]:
    """{measure: {user_id: total}} over [start, end) for every account present in ``source``."""
    select = ", ".join(f"sum({expr}) AS {name}" for name, expr in measures.items())
    result = con.execute(f"SELECT user_id, {select} FROM {source} WHERE minute_start >= {ts(start)} AND minute_start < {ts(end)} GROUP BY user_id").fetchall()
    out: dict[str, dict[str, int]] = {name: {} for name in measures}
    for row in result:
        for i, name in enumerate(measures, 1):
            out[name][row[0]] = int(row[i] or 0)
    return out


def minute_series(con, source: str, expr: str, start: datetime, end: datetime) -> list[int]:
    """Zero-filled per-minute totals over every minute of [start, end)."""
    n = int((end - start).total_seconds() // 60)
    values = [0] * n
    for minute, value in con.execute(
            f"SELECT minute_start, sum({expr}) FROM {source} WHERE minute_start >= {ts(start)} AND minute_start < {ts(end)} GROUP BY 1").fetchall():
        values[int((minute - start).total_seconds() // 60)] = int(value or 0)
    return values


def concentration_block(totals: Mapping[str, Mapping[str, int]], population: Mapping[str, int]) -> dict[str, Any]:
    """Concentration for every measure over the offered-account population (zeros explicit)."""
    return {m: rep.concentration({a: totals[m].get(a, 0) for a in population}) for m in totals}


def series_summary(values: Sequence[int], start: datetime) -> dict[str, Any]:
    minutes = [start + timedelta(minutes=i) for i in range(len(values))]
    top = busiest_minutes(minutes, values)
    return {"minutes": len(values), "p99": order_statistic(values, 0.99), "p99_index": rep.p99_index(len(values)), "max": max(values),
            "max_minute": top[0].isoformat(sep=" "), "zero_minutes": sum(1 for v in values if v == 0), "total": sum(values)}


# ---------------------------------------------------------------------------
# Candidate diagnostics
# ---------------------------------------------------------------------------


def candidate_diagnostics(con, config: B2Config, run_dir: Path, conservation_ok: bool) -> dict[str, Any]:
    blocks = config.blocks
    start, end = blocks[0].start, blocks[-1].end
    mid = blocks[0].end
    comb = files([run_dir / "blocks" / b.block_id / "combined_account_minute.parquet" for b in blocks])
    grid_src = files([run_dir / "blocks" / b.block_id / "minute_grid.parquet" for b in blocks])
    source = files([b.source_path for b in blocks])
    intervals = {"full_14d": (start, end), "b1": (start, mid), "b2": (mid, end)}
    out: dict[str, Any] = {"round": config.rehash_round, "chute_id": config.chute_id, "window": [start.isoformat(sep=" "), end.isoformat(sep=" ")]}

    summaries = {"full_14d": window_summary(con, run_dir, blocks), "b1": window_summary(con, run_dir, blocks[:1]), "b2": window_summary(con, run_dir, blocks[1:])}

    # ------------------------------------------------------------ 1. account concentration
    conc: dict[str, Any] = {}
    totals_by_interval: dict[str, dict[str, dict[str, int]]] = {}
    for name, (lo, hi) in intervals.items():
        totals = account_totals(con, comb, COMBINED_MEASURE_SQL, lo, hi)
        totals_by_interval[name] = totals
        population = totals["offered"]
        conc[name] = {"distinct_offered_accounts": len(population),
                      "measures": concentration_block({m: totals[m] for m in MEASURES}, population)}
        tops = {m: [t["user_id"] for t in conc[name]["measures"][m]["top_identities"]] for m in MEASURES}
        conc[name]["top10_identity_overlap_within_candidate"] = {
            f"{a}__{b}": rep.identity_overlap(tops[a], tops[b]) for i, a in enumerate(MEASURES) for b in MEASURES[i + 1:]}
    active = rows(con, f"""
        SELECT date_trunc('day', minute_start) AS day, count(DISTINCT user_id) AS offered_accounts,
               count(DISTINCT user_id) FILTER (WHERE c131_request_count > 0) AS c131_accounts
        FROM {comb} GROUP BY 1 ORDER BY 1""")
    hourly_active = {r["hour"]: r for r in rows(con, f"""
        SELECT date_trunc('hour', minute_start) AS hour, count(DISTINCT user_id) AS offered_accounts,
               count(DISTINCT user_id) FILTER (WHERE c131_request_count > 0) AS c131_accounts
        FROM {comb} GROUP BY 1""")}
    hours = [start + timedelta(hours=i) for i in range(int((end - start).total_seconds() // 3600))]
    hourly_accounts = [hourly_active.get(h.isoformat(sep=" "), {}).get("offered_accounts", 0) for h in hours]
    hourly_c131_accounts = [hourly_active.get(h.isoformat(sep=" "), {}).get("c131_accounts", 0) for h in hours]
    for name, (lo, hi) in intervals.items():
        d = [r for r in active if lo.isoformat(sep=" ") <= r["day"] < hi.isoformat(sep=" ")]
        idx = [i for i, h in enumerate(hours) if lo <= h < hi]
        conc[name]["median_daily_active_accounts"] = {"offered": rep.median_int([r["offered_accounts"] for r in d]),
                                                      "c131_included": rep.median_int([r["c131_accounts"] for r in d])}
        conc[name]["median_hourly_active_accounts"] = {"offered": rep.median_int([hourly_accounts[i] for i in idx]),
                                                       "c131_included": rep.median_int([hourly_c131_accounts[i] for i in idx])}
    out["concentration"] = conc

    # ------------------------------------------------------------ 2. temporal structure
    days_acc: list[dict[str, Any]] = []
    for b in blocks:
        days_acc += json.loads((run_dir / "blocks" / b.block_id / "accounting.json").read_text())["days"]
    day_user = con.execute(f"""
        SELECT date_trunc('day', minute_start) AS day, user_id, sum(offered_request_count), sum(coalesce(c131_it_tokens, 0)), sum(coalesce(c131_ot_tokens, 0))
        FROM {comb} GROUP BY 1, 2""").fetchall()
    per_day: dict[str, dict[str, dict[str, int]]] = {}
    for day, user, offered, it, ot in day_user:
        entry = per_day.setdefault(norm(day), {"offered": {}, "c131_it": {}, "c131_ot": {}})
        entry["offered"][user], entry["c131_it"][user], entry["c131_ot"][user] = int(offered), int(it or 0), int(ot or 0)
    accounts_by_day = {r["day"]: r for r in active}
    daily = []
    for d in days_acc:
        pd = per_day[d["day"]]
        c_it, c_off, c_ot = (rep.concentration(pd[k], identities=1) for k in ("c131_it", "offered", "c131_ot"))
        daily.append({
            "day": d["day"], "offered_requests": d["offered_requests"], "c131_included_requests": d["c131_included_requests"],
            "c131_it_tokens": d["c131_included_it_tokens"], "c131_ot_tokens": d["c131_included_ot_tokens"],
            "recorded_it_tokens": d["recorded_it_tokens"], "recorded_ot_tokens": d["recorded_ot_tokens"],
            "jointly_missing_requests": d["jointly_missing_it_ot_requests"], "jointly_missing_rate": ratio(d["jointly_missing_it_ot_requests"], d["offered_requests"]),
            "ttft_missing_rate": ratio(d["ttft_missing_requests"], d["offered_requests"]),
            "completed_at_missing_rate": ratio(d["completed_at_missing_requests"], d["offered_requests"]),
            "offered_accounts": accounts_by_day[d["day"]]["offered_accounts"], "c131_accounts": accounts_by_day[d["day"]]["c131_accounts"],
            "top1_share_c131_it": c_it["top1_share"], "top1_account_c131_it": (c_it["top_identities"] or [{}])[0].get("user_id"),
            "effective_accounts_c131_it": c_it["effective_accounts"], "top1_share_offered": c_off["top1_share"],
            "effective_accounts_offered": c_off["effective_accounts"], "top1_share_c131_ot": c_ot["top1_share"],
        })
    grid = rows(con, f"SELECT * FROM {grid_src} ORDER BY minute_start")
    if len(grid) != int((end - start).total_seconds() // 60):
        raise RuntimeError("minute grid incomplete")
    col = {k: [r[k] for r in grid] for k in grid[0]}
    minutes = [datetime.fromisoformat(m) for m in col["minute_start"]]
    hourly = []
    for i, h in enumerate(hours):
        sl = slice(60 * i, 60 * (i + 1))
        hourly.append({"hour": h.isoformat(sep=" "), "offered_requests": sum(col["offered_requests"][sl]), "offered_accounts": hourly_accounts[i],
                       "c131_accounts": hourly_c131_accounts[i], "c131_it_tokens": sum(col["c131_it_tokens"][sl]), "c131_ot_tokens": sum(col["c131_ot_tokens"][sl]),
                       "jointly_missing_requests": sum(col["jointly_missing_it_ot_requests"][sl])})
    profile = {}
    for name, (lo, hi) in intervals.items():
        hs = [r for r, h in zip(hourly, hours) if lo <= h < hi]
        days_n = len(hs) / 24
        profile[name] = [{"hour_of_day": k, **{m: sum(r[m] for r in hs[k::24]) / days_n for m in ("offered_requests", "offered_accounts", "c131_it_tokens", "c131_ot_tokens")}}
                         for k in range(24)]
    first_seen = rows(con, f"SELECT user_id, min(minute_start) AS first_minute, max(minute_start) AS last_minute FROM {comb} GROUP BY user_id")
    new_by_day: dict[str, int] = {}
    for r in first_seen:
        new_by_day[r["first_minute"][:10]] = new_by_day.get(r["first_minute"][:10], 0) + 1
    b1_users, b2_users = set(totals_by_interval["b1"]["offered"]), set(totals_by_interval["b2"]["offered"])
    b2_off = totals_by_interval["b2"]["offered"]
    half = {}
    for m in ("offered", "c131_requests", "c131_it", "c131_ot"):
        a, b = sum(totals_by_interval["b1"][m].values()), sum(totals_by_interval["b2"][m].values())
        half[m] = {"b1": a, "b2": b, "b2_over_b1": ratio(b, a)}
    half["distinct_offered_accounts"] = {"b1": len(b1_users), "b2": len(b2_users), "b2_over_b1": ratio(len(b2_users), len(b1_users))}
    zero_run, zero_start = rep.longest_zero_run(col["offered_requests"])
    zero_run_c131, zero_start_c131 = rep.longest_zero_run(col["c131_requests"])
    out["temporal"] = {
        "daily": daily, "hourly": hourly, "time_of_day_profile_mean_per_day": profile, "half_vs_half": half,
        "continuity": {"accounts_b1": len(b1_users), "accounts_b2": len(b2_users), "accounts_both": len(b1_users & b2_users),
                       "accounts_b1_only": len(b1_users - b2_users), "accounts_b2_only": len(b2_users - b1_users),
                       "b2_offered_from_accounts_active_in_b1": sum(v for u, v in b2_off.items() if u in b1_users),
                       "b2_offered_total": sum(b2_off.values()),
                       "new_accounts_by_first_active_day": dict(sorted(new_by_day.items())),
                       "note": "within-candidate only; absence means not observed in this window"},
        "zero_minutes": {"zero_offered_minutes": sum(1 for v in col["offered_requests"] if v == 0),
                         "zero_c131_included_minutes": sum(1 for v in col["c131_requests"] if v == 0),
                         "zero_c163_included_minutes": sum(1 for v in col["c163_requests"] if v == 0),
                         "longest_zero_offered_run": {"minutes": zero_run, "start": minutes[zero_start].isoformat(sep=" ") if zero_start is not None else None},
                         "longest_zero_c131_run": {"minutes": zero_run_c131, "start": minutes[zero_start_c131].isoformat(sep=" ") if zero_start_c131 is not None else None}},
    }
    out["discontinuity_rule"] = rep.evaluate_rule(
        days=[d["day"] for d in daily], daily_accounts=[d["offered_accounts"] for d in daily], daily_primary_it=[d["c131_it_tokens"] for d in daily],
        daily_top1_share=[d["top1_share_c131_it"] for d in daily], daily_missing_rate=[d["jointly_missing_rate"] for d in daily],
        half_accounts=(len(b1_users), len(b2_users)), hourly_accounts=hourly_accounts, offered_minutes=col["offered_requests"], conservation_ok=conservation_ok)
    for f in out["discontinuity_rule"]["flags"]:
        if "boundary_hour_index" in f:
            f["boundary_hour"] = hours[f["boundary_hour_index"]].isoformat(sep=" ")
        if f.get("start_index") is not None:
            f["start_minute"] = minutes[f["start_index"]].isoformat(sep=" ")

    # ------------------------------------------------------------ 3. missingness
    full_t = summaries["full_14d"]["totals"]
    miss: dict[str, Any] = {}
    for name, s in summaries.items():
        t = s["totals"]
        miss.setdefault("by_interval", {})[name] = {
            "offered": t["offered_requests"],
            **{k: t[k] for k in ("jointly_missing_it_ot_requests", "it_only_missing_requests", "ot_only_missing_requests", "ttft_missing_requests", "completed_at_missing_requests")},
            "jointly_missing_rate": ratio(t["jointly_missing_it_ot_requests"], t["offered_requests"]),
            "it_only_missing_rate": ratio(t["it_only_missing_requests"], t["offered_requests"]),
            "ot_only_missing_rate": ratio(t["ot_only_missing_requests"], t["offered_requests"]),
            "ttft_missing_rate": ratio(t["ttft_missing_requests"], t["offered_requests"]),
            "completed_at_missing_rate": ratio(t["completed_at_missing_requests"], t["offered_requests"])}
    miss_acc = totals_by_interval["full_14d"]["missing"]
    off_acc = totals_by_interval["full_14d"]["offered"]
    mc = rep.concentration(miss_acc)
    miss["accounts"] = {"concentration_of_jointly_missing": mc, "accounts_with_any_missing": sum(1 for v in miss_acc.values() if v),
                        "accounts_total": len(off_acc), "fraction_accounts_with_any_missing": ratio(sum(1 for v in miss_acc.values() if v), len(off_acc)),
                        "top10_missing_accounts": [{"user_id": t["user_id"], "missing": t["total"], "offered": off_acc[t["user_id"]],
                                                    "missing_rate": ratio(t["total"], off_acc[t["user_id"]])} for t in mc["top_identities"]]}
    miss["request_level_cross_tab"] = rows(con, f"""
        SELECT function_name, (it IS NULL AND ot IS NULL) AS tokens_jointly_missing,
               (it IS NOT NULL AND ot IS NOT NULL) AS tokens_both_present,
               ttft IS NULL AS ttft_missing, completed_at IS NULL AS completed_at_missing, count(*) AS requests
        FROM {source} GROUP BY ALL ORDER BY ALL""")
    ct = miss["request_level_cross_tab"]
    for label, pred in (("tokens_jointly_missing", lambda r: r["tokens_jointly_missing"]), ("tokens_both_present", lambda r: r["tokens_both_present"])):
        n = sum(r["requests"] for r in ct if pred(r))
        miss.setdefault("conditional_on_token_availability", {})[label] = {
            "requests": n, "ttft_missing_rate": ratio(sum(r["requests"] for r in ct if pred(r) and r["ttft_missing"]), n),
            "completed_at_missing_rate": ratio(sum(r["requests"] for r in ct if pred(r) and r["completed_at_missing"]), n)}
    by_fn: dict[str, dict[str, int]] = {}
    for r in ct:
        e = by_fn.setdefault(r["function_name"], {"requests": 0, "jointly_missing": 0, "ttft_missing": 0, "completed_at_missing": 0})
        e["requests"] += r["requests"]
        e["jointly_missing"] += r["requests"] if r["tokens_jointly_missing"] else 0
        e["ttft_missing"] += r["requests"] if r["ttft_missing"] else 0
        e["completed_at_missing"] += r["requests"] if r["completed_at_missing"] else 0
    miss["by_function_name"] = {k: {**v, **{f"{m}_rate": ratio(v[m], v["requests"]) for m in ("jointly_missing", "ttft_missing", "completed_at_missing")}} for k, v in by_fn.items()}

    def busiest(lo: datetime, hi: datetime) -> dict[str, Any]:
        ix = [i for i, m in enumerate(minutes) if lo <= m < hi]
        mins = [minutes[i] for i in ix]
        result: dict[str, Any] = {"minutes": len(ix), "busiest_count": rep.busiest_count(len(ix))}
        sets = {}
        for metric in ("offered_requests", "c131_requests", "recorded_it_tokens", "recorded_ot_tokens", "c131_it_tokens", "c131_ot_tokens"):
            top = set(busiest_minutes(mins, [col[metric][i] for i in ix]))
            sets[metric] = top
            if metric in ("offered_requests", "recorded_it_tokens", "recorded_ot_tokens"):
                inside = [i for i in ix if minutes[i] in top]
                outside = [i for i in ix if minutes[i] not in top]

                def pooled(sel: list[int]) -> dict[str, Any]:
                    o = sum(col["offered_requests"][i] for i in sel)
                    return {"minutes": len(sel), "offered": o,
                            "jointly_missing_rate": ratio(sum(col["jointly_missing_it_ot_requests"][i] for i in sel), o),
                            "ttft_missing_rate": ratio(sum(col["ttft_missing_requests"][i] for i in sel), o),
                            "completed_at_missing_rate": ratio(sum(col["completed_at_missing_requests"][i] for i in sel), o)}
                result[metric] = {"inside_busiest": pooled(inside), "outside_busiest": pooled(outside)}
        names = list(sets)
        result["overlaps"] = {f"{a}__{b}": len(sets[a] & sets[b]) for i, a in enumerate(names) for b in names[i + 1:]}
        return result

    miss["busiest_one_percent"] = {name: busiest(lo, hi) for name, (lo, hi) in intervals.items()}
    out["missingness"] = miss

    # ------------------------------------------------------------ 4. threshold sensitivity
    thr: dict[str, Any] = {}
    for name, s in summaries.items():
        p, q = s["scenarios"]["primary_cap_131072"], s["scenarios"]["sensitivity_cap_163840"]
        keys = ("included_requests", "included_it_tokens", "included_ot_tokens", "it_tokens_p99", "it_tokens_max", "it_tokens_max_minute",
                "ot_tokens_p99", "ot_tokens_max", "ot_tokens_max_minute", "requests_p99", "requests_max", "distinct_eligible_accounts")
        thr[name] = {"primary": {k: p[k] for k in keys}, "sensitivity": {k: q[k] for k in keys},
                     "differences_sensitivity_minus_primary": {k: q[k] - p[k] for k in keys if isinstance(p[k], (int, float))},
                     "recorded_no_cap_reference": {k: s[k] for k in ("recorded_it_tokens_p99", "recorded_it_tokens_max", "recorded_ot_tokens_p99", "recorded_ot_tokens_max")},
                     "busiest_overlap_primary_vs_sensitivity": {m: len(set(p[f"{m}_busiest_one_percent"]) & set(q[f"{m}_busiest_one_percent"])) for m in ("requests", "it_tokens", "ot_tokens")},
                     "busiest_size": s["busiest_one_percent_count"],
                     "band_131073_163840_requests": q["included_requests"] - p["included_requests"],
                     "band_131073_163840_it_tokens": q["included_it_tokens"] - p["included_it_tokens"],
                     "above_163840_requests": s["totals"]["c163_excluded_input_above_cap"],
                     "above_163840_it_tokens": s["totals"]["recorded_it_tokens"] - q["included_it_tokens"]}
    full_totals = totals_by_interval["full_14d"]
    thr["account_concentration"] = {m: rep.concentration({a: full_totals[m].get(a, 0) for a in full_totals["offered"]})
                                    for m in ("band_131_163_requests", "above_163840_requests")}
    thr["by_day"] = rows(con, f"""
        SELECT date_trunc('day', minute_start) AS day,
               sum({COMBINED_MEASURE_SQL['band_131_163_requests']}) AS band_131_163_requests,
               sum({COMBINED_MEASURE_SQL['above_163840_requests']}) AS above_163840_requests,
               count(DISTINCT user_id) FILTER (WHERE {COMBINED_MEASURE_SQL['band_131_163_requests']} > 0) AS band_accounts,
               count(DISTINCT user_id) FILTER (WHERE {COMBINED_MEASURE_SQL['above_163840_requests']} > 0) AS above_accounts
        FROM {comb} GROUP BY 1 ORDER BY 1""")
    valid = "it IS NOT NULL AND ot IS NOT NULL AND isfinite(it) AND isfinite(ot) AND it >= 0 AND ot >= 0 AND it = floor(it) AND ot = floor(ot) AND user_id IS NOT NULL AND trim(user_id) <> ''"
    fields = ("user_id, invocation_id, function_name, started_at, date_trunc('minute', started_at) AS minute_start, CAST(it AS BIGINT) AS it, CAST(ot AS BIGINT) AS ot, "
              "ct, ttft, CASE WHEN completed_at IS NOT NULL THEN epoch(completed_at) - epoch(started_at) END AS duration_seconds, "
              "it <= 131072 AS in_primary, it <= 163840 AS in_sensitivity")
    thr["extremes"] = {"top_it": rows(con, f"SELECT {fields} FROM {source} WHERE {valid} ORDER BY it DESC, invocation_id LIMIT 15"),
                       "top_ot": rows(con, f"SELECT {fields} FROM {source} WHERE {valid} ORDER BY ot DESC, invocation_id LIMIT 15"),
                       "ot_bands": rows(con, f"""SELECT count(*) FILTER (WHERE ot > 16384) AS ot_above_16384, count(*) FILTER (WHERE ot > 32768) AS ot_above_32768,
                                                     count(*) FILTER (WHERE ot >= 65536) AS ot_at_least_65536,
                                                     count(DISTINCT user_id) FILTER (WHERE ot > 32768) AS accounts_ot_above_32768,
                                                     count(*) FILTER (WHERE it > 1000000) AS it_above_1000000,
                                                     count(DISTINCT user_id) FILTER (WHERE it > 163840) AS accounts_it_above_163840
                                              FROM {source} WHERE {valid}""")[0]}
    index = {m: i for i, m in enumerate(minutes)}
    influence = {}
    for label, series_key, field, flag in (("primary_ot_top5_included", "c131_ot_tokens", "ot", "in_primary"),
                                          ("primary_it_top5_included", "c131_it_tokens", "it", "in_primary")):
        top5 = rows(con, f"SELECT date_trunc('minute', started_at) AS minute_start, CAST({field} AS BIGINT) AS v FROM {source} "
                         f"WHERE {valid} AND it <= 131072 ORDER BY {field} DESC, invocation_id LIMIT 5")
        base = list(col[series_key])
        adj = list(base)
        for r in top5:
            adj[index[datetime.fromisoformat(r["minute_start"])]] -= r["v"]
        influence[label] = {"removed_values": [r["v"] for r in top5], "p99_with": order_statistic(base, 0.99), "p99_without": order_statistic(adj, 0.99),
                            "max_with": max(base), "max_without": max(adj),
                            "busiest_overlap": len(set(busiest_minutes(minutes, base)) & set(busiest_minutes(minutes, adj))),
                            "note": "leave-out influence diagnostic only; not a workload definition or output cap"}
    thr["extreme_influence_full_14d"] = influence
    out["threshold_sensitivity"] = thr
    out["window_summaries"] = {k: {kk: vv for kk, vv in v.items() if kk != "scenarios"} | {"scenarios": {
        s: {kk: vv for kk, vv in sv.items() if not kk.endswith("busiest_one_percent")} for s, sv in v["scenarios"].items()}} for k, v in summaries.items()}

    # ------------------------------------------------------------ 5. replication preparation (descriptive)
    top10 = conc["full_14d"]["measures"]["c131_it"]
    out["replication_preparation"] = {
        "top10_primary_it_accounts_full_14d": [t["user_id"] for t in top10["top_identities"]],
        "top10_primary_it_share": top10["top10_share"],
        "real_p99": {"primary_it": summaries["full_14d"]["scenarios"]["primary_cap_131072"]["it_tokens_p99"],
                     "primary_ot": summaries["full_14d"]["scenarios"]["primary_cap_131072"]["ot_tokens_p99"],
                     "primary_requests": summaries["full_14d"]["scenarios"]["primary_cap_131072"]["requests_p99"],
                     "offered_requests": summaries["full_14d"]["offered_requests_p99"]}}
    return out


# ---------------------------------------------------------------------------
# Cross-round comparison (six 14-day windows; accounts never linked across rounds)
# ---------------------------------------------------------------------------


def cross_round_window(con, name: str, start: datetime, end: datetime, sources: Mapping[str, tuple[str, Mapping[str, str]]]) -> dict[str, Any]:
    """``sources`` maps a source label to (table expression, {measure: sql}); the offered measure defines the population."""
    totals: dict[str, dict[str, int]] = {}
    series: dict[str, list[int]] = {}
    for table, measures in sources.values():
        totals.update(account_totals(con, table, measures, start, end))
        for m in measures:
            if m in ("offered", "c131_it", "c131_ot", "c131_requests", "c163_it"):
                series[m] = minute_series(con, table, measures[m], start, end)
    population = totals["offered"]
    conc = {m: rep.concentration({a: totals[m].get(a, 0) for a in population}, identities=3) for m in totals if m not in ("missing",)}
    missing = sum(totals["missing"].values()) if "missing" in totals else None
    offered = sum(population.values())
    return {"window": name, "interval": [start.isoformat(sep=" "), end.isoformat(sep=" ")], "offered_requests": offered,
            "distinct_offered_accounts": len(population), "jointly_missing_requests": missing,
            "jointly_missing_rate": ratio(missing, offered) if missing is not None else None,
            "concentration": {m: {k: c[k] for k in ("accounts_with_positive_total", "accounts_with_zero_total", "denominator_total", "top1_share", "top5_share",
                                                    "top10_share", "top100_share", "hhi", "effective_accounts")} for m, c in conc.items()},
            "minute_series": {m: series_summary(v, start) for m, v in series.items()}}
