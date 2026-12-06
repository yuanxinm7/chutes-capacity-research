"""Step 8 descriptive mechanism diagnostics (definitions: research_notes.md, commit 7bca671).

Subcommands
-----------
``real``        per window and period (full, week_1, week_2): peak composition, account
                burstiness, time-of-day similarity, synchronization identities and burst
                concurrence, from the existing primary-cap account-minute derivatives.
                ``--windows`` selects windows; one JSON per window (refuses to overwrite).
``randomized``  aggregate-only comparison with the saved randomized minute vectors
                (variance changes = changes in net cross-account covariance; time-of-day amplitude).
``report``      mechanism-comparison tables and figures from the two outputs above.

Local only; never reads request-level sources, never randomizes, never accesses the network.
Outputs: ``outputs/step_8_mechanisms/`` (Git-excluded).
"""

from __future__ import annotations

import argparse
import json
import math
import resource
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from src import gate_d_diagnostics as gdd  # noqa: E402
from src import mechanism_diagnostics as md  # noqa: E402

OUT = REPOSITORY / "outputs" / "step_8_mechanisms"
R2 = REPOSITORY / "outputs/step_5_round2_b2/round2_42day_b2_20261206/blocks"
GD = REPOSITORY / "outputs/step_6_gate_d/filtering"
R1_PRIMARY = REPOSITORY / "outputs/step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet"
WINDOWS = {
    "R1": (datetime(1970, 1, 29), [R1_PRIMARY], "it_tokens_sum", "ot_tokens_sum"),
    "R2_W1": (datetime(1970, 3, 21), [R2 / b / "combined_account_minute.parquet" for b in ("b1", "b2")], "c131_it_tokens", "c131_ot_tokens"),
    "R2_W2": (datetime(1970, 4, 4), [R2 / b / "combined_account_minute.parquet" for b in ("b3", "b4")], "c131_it_tokens", "c131_ot_tokens"),
    "R2_W3": (datetime(1970, 4, 18), [R2 / b / "combined_account_minute.parquet" for b in ("b5", "b6")], "c131_it_tokens", "c131_ot_tokens"),
    "R3": (datetime(1970, 6, 21), [GD / "round_3/blocks" / b / "combined_account_minute.parquet" for b in ("b1", "b2")], "c131_it_tokens", "c131_ot_tokens"),
    "R4": (datetime(1970, 9, 20), [GD / "round_4/blocks" / b / "combined_account_minute.parquet" for b in ("b1", "b2")], "c131_it_tokens", "c131_ot_tokens"),
}
RUNS = {
    "R1": REPOSITORY / "outputs/step_3_runs/full_100_seed42_20261206",
    "R2_W1": REPOSITORY / "outputs/step_5_round2_b3/w1_research_20261206",
    "R2_W2": REPOSITORY / "outputs/step_5_round2_b3/w2_research_20261206",
    "R2_W3": REPOSITORY / "outputs/step_5_round2_b3/w3_research_20261206",
    "R3": REPOSITORY / "outputs/step_6_gate_d/randomization/r3_seed5301",
    "R4": REPOSITORY / "outputs/step_6_gate_d/randomization/r4_seed5401",
}
PERIODS = {"full": (0, 14), "week_1": (0, 7), "week_2": (7, 14)}
PRIMARY = "mean3x_f1"


def _write(path: Path, value) -> None:
    if path.exists():
        raise SystemExit(f"refusing to overwrite {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=1, sort_keys=True, default=float) + "\n")


def source_sql(window: str, column: str, first_day: int, last_day: int) -> str:
    start, files, _, _ = WINDOWS[window]
    lo, hi = start + timedelta(days=first_day), start + timedelta(days=last_day)
    return (f"SELECT user_id, date_diff('minute', {gdd.ts(lo)}, minute_start) AS m, coalesce({column}, 0) AS x FROM {gdd.files(files)} "
            f"WHERE minute_start >= {gdd.ts(lo)} AND minute_start < {gdd.ts(hi)}")


def peak_block(con, agg, per_minute, n, measure_label) -> dict:
    s = agg["s"]
    peak = md.busiest(list(s))
    peak_set = set(peak)
    nonpeak = [m for m in range(n) if m not in peak_set]
    middle = md.middle_band(list(s))
    top10 = [r[0] for r in con.execute("SELECT user_id FROM acct ORDER BY sx DESC, user_id LIMIT 10").fetchall()]
    t10 = np.zeros(n)
    tlist = ",".join("'" + u.replace("'", "''") + "'" for u in top10)
    for m, v in con.execute(f"SELECT m, sum(x) FROM px WHERE user_id IN ({tlist}) GROUP BY 1").fetchall():
        t10[m] = v
    pos = s > 0
    per = {"active": agg["cnt"], "top1": np.where(pos, agg["mx"] / np.where(pos, s, 1), np.nan),
           "effective": np.where(pos, s * s / np.where(agg["ss"] > 0, agg["ss"], 1), np.nan),
           "outside_top10": np.where(pos, (s - t10) / np.where(pos, s, 1), np.nan),
           "burst_accounts": per_minute[PRIMARY]["n"], "burst_share": np.where(pos, per_minute[PRIMARY]["x"] / np.where(pos, s, 1), np.nan)}
    groups = {"peak": peak, "nonpeak": nonpeak, "middle_band": middle, "all": list(range(n))}
    out = {"measure": measure_label, "peak_minutes": len(peak), "top10_period_share": float(t10.sum() / s.sum()),
           "groups": {g: {k: md.distribution(v[idx]) for k, v in per.items()} for g, idx in ((g, np.asarray(i)) for g, i in groups.items())}}
    rng = np.random.default_rng(md.SEED_NONPEAK)
    sample = sorted(int(m) for m in rng.choice(nonpeak, size=min(md.NONPEAK_SAMPLE, len(nonpeak)), replace=False))
    burst_sql = f"(active_fraction >= {md.PRIMARY_F} AND x > {md.PRIMARY_K} * mu)"
    for name, mins in (("peak", peak), ("nonpeak_sample", sample)):
        rows = md.peak_minute_composition(con, mins, top10, burst_sql)
        out["groups"].setdefault(name, {})
        for k in ("top5", "top10"):
            out["groups"][name][k] = md.distribution([r[k] for r in rows])
    out["peak_burst_contribution"] = float(per_minute[PRIMARY]["x"][peak].sum() / s[peak].sum())
    return out


def burst_block(per_minute, prob, eligible, s, n) -> dict:
    peak = md.busiest(list(s))
    middle = md.middle_band(list(s))
    pos = s > 0
    out = {"eligible": eligible, "criteria": {}}
    for key, d in per_minute.items():
        tag = key.split("_")[1]
        mu_total = eligible[tag]["sum_mu"] or 0.0
        share = np.where(pos, d["x"] / np.where(pos, s, 1), np.nan)
        wshare = d["mu"] / mu_total if mu_total else np.full(n, np.nan)
        out["criteria"][key] = {
            "mean_count_all": float(d["n"].mean()), "mean_count_peak": float(d["n"][peak].mean()), "mean_count_middle": float(d["n"][middle].mean()),
            "count_distribution_all": md.distribution(d["n"]), "count_distribution_peak": md.distribution(d["n"][peak]),
            "dispersion_index": md.dispersion_index(d["n"], prob[key]),
            # post hoc (added after first results, disclosed): population-size-neutral form of the dispersion index =
            # sigma-sigma-weighted mean pairwise correlation of per-account burst indicators (variance identity on 0/1 indicators)
            "burst_indicator_synchrony": md.synchrony(md.pvar(d["n"]), [p * (1 - p) for p in prob[key]])["synchrony_index"],
            "expected_count_independent": float(np.sum(prob[key])),
            "burst_demand_share_all_mean": float(np.nanmean(share)), "burst_demand_share_peak_mean": float(np.nanmean(share[peak])),
            "peak_contribution": float(d["x"][peak].sum() / s[peak].sum()),
            "mu_weighted_bursting_share_all_mean": float(np.mean(wshare)), "mu_weighted_bursting_share_peak_mean": float(np.mean(wshare[peak])),
        }
    return out


def tod_block(con) -> dict:
    users, mat, agg = md.hourly_profiles(con)
    weights = mat.sum(axis=1)
    loo = [md.pearson(mat[i], agg - mat[i]) for i in range(len(users))]
    loo = [math.nan if v is None else v for v in loo]
    peak_hours = mat.argmax(axis=1)
    top4 = np.argsort(-agg, kind="stable")[:4]
    top4_share = mat[:, top4].sum(axis=1) / weights
    wmap = dict(zip(users, weights))
    uni = md.uniform_sample(users, md.PROFILE_SAMPLE, md.SEED_UNIFORM)
    wts = md.weighted_sample(users, wmap, md.PROFILE_SAMPLE, md.SEED_WEIGHTED)
    idx = {u: i for i, u in enumerate(users)}
    return {"eligible_accounts": len(users), "aggregate_hourly": agg.tolist(),
            "aggregate_amplitude_max_over_min": float(agg.max() / agg.min()) if agg.min() > 0 else None,
            "aggregate_hourly_cv": float(agg.std() / agg.mean()), "aggregate_top4_hours": sorted(int(h) for h in top4),
            "aggregate_top4_share": float(agg[top4].sum() / agg.sum()),
            "loo_profile_correlation": md.summarize(loo, weights), "top4_hour_share": md.summarize(top4_share, weights),
            "peak_hour_resultant_account": md.circular_resultant(peak_hours), "peak_hour_resultant_demand": md.circular_resultant(peak_hours, weights),
            "peak_hour_entropy_account_bits": md.entropy_bits(peak_hours), "peak_hour_entropy_demand_bits": md.entropy_bits(peak_hours, weights),
            "sample_uniform": {"seed": md.SEED_UNIFORM, "size": len(uni), "mean_pairwise_correlation": md.mean_pairwise_correlation(mat[[idx[u] for u in uni]])},
            "sample_demand_weighted": {"seed": md.SEED_WEIGHTED, "size": len(wts), "mean_pairwise_correlation": md.mean_pairwise_correlation(mat[[idx[u] for u in wts]])}}


def run_window(window: str) -> dict:
    con = gdd.connect(OUT / "duckdb-temp")
    con.execute("SET threads = 4")
    _, _, it_col, ot_col = WINDOWS[window]
    result = {"window": window, "periods": {}}
    for period, (a, b) in PERIODS.items():
        days, n = b - a, (b - a) * md.MINUTES_PER_DAY
        block = {}
        for label, column in (("input", it_col), ("output", ot_col)):
            t0 = time.time()
            md.prepare(con, source_sql(window, column, a, b), n, days)
            agg = md.minute_aggregates(con, n)
            per_minute, prob, eligible = md.burst_tables(con, n, days)
            entry = {"identities": md.identities(con, agg["s"], days), "peak": peak_block(con, agg, per_minute, n, label),
                     "total": float(agg["s"].sum()), "accounts": con.execute("SELECT count(*) FROM acct").fetchone()[0]}
            if label == "input":
                entry["bursts"] = burst_block(per_minute, prob, eligible, agg["s"], n)
                b_ = md.account_burstiness(con, n)
                entry["burstiness"] = {k: md.summarize(v, b_["weights"]) for k, v in b_["stats"].items()}
                entry["tod"] = tod_block(con)
            entry["seconds"] = time.time() - t0
            block[label] = entry
            print(json.dumps({"window": window, "period": period, "measure": label, "seconds": round(entry["seconds"], 1),
                              "ru_maxrss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}), flush=True)
        result["periods"][period] = block
    result["ru_maxrss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return result


# ---------------------------------------------------------------------------
# Randomized aggregate comparison
# ---------------------------------------------------------------------------


def randomized_window(window: str) -> dict:
    run = RUNS[window]
    files = sorted((run / "draws").glob("draw_*/vectors.parquet"))
    real_path = run / "analysis_200_draws/real_minute_vectors.parquet" if window == "R1" else run / "real_vectors.parquet"
    real = pq.read_table(real_path, columns=["experiment", "period", "minute_start", "it_tokens_sum"]).to_pandas()
    real = real[real.experiment == "real"]

    def stats(frame, period):
        part = frame[frame.period == period].sort_values("minute_start")
        s = part.it_tokens_sum.to_numpy(float)
        days = len(s) // md.MINUTES_PER_DAY
        side = md.aggregate_side(s, days)
        hourly = s.reshape(days, 24, 60).sum(axis=(0, 2))
        return {**side, "hourly_cv": float(hourly.std() / hourly.mean())}

    # only periods that the randomized draws also contain (R2 W1's one-day real-only periods are excluded)
    periods = [p for p in ("full", "first_half", "second_half") if p in set(real.period.unique())]
    out = {"draws": len(files), "real": {p: stats(real, p) for p in periods}, "experiments": {}}
    acc: dict = {}
    for f in files:
        frame = pq.read_table(f, columns=["experiment", "period", "minute_start", "it_tokens_sum"]).to_pandas()
        for experiment in ("whole_day", "top10_fixed", "random_minute", "within_week"):
            sub = frame[frame.experiment == experiment]
            for p in sorted(sub.period.unique()):
                acc.setdefault((experiment, p), []).append(stats(sub, p))
    for (experiment, p), rows in acc.items():
        keys = rows[0].keys()
        mean = {k: float(np.mean([r[k] for r in rows])) for k in keys}
        mcse = {k: float(np.std([r[k] for r in rows], ddof=1) / math.sqrt(len(rows))) for k in keys}
        real_p = out["real"].get(p)
        out["experiments"].setdefault(experiment, {})[p] = {"mean": mean, "mcse": mcse, "n": len(rows),
                                                            "real_minus_mean": {k: real_p[k] - mean[k] for k in keys} if real_p else None}
    out["notes"] = ("whole_day, top10_fixed and within_week rotate whole days circularly, so each account's raw, time-of-day-adjusted, "
                    "sub-hourly and daily variances are unchanged and real-minus-mean aggregate variance equals the change in net "
                    "cross-account covariance; random_minute preserves only raw account variances")
    return out


# ---------------------------------------------------------------------------
# Report: tables and figures from the JSON outputs (no data access beyond them and Step 3/6/7 summaries)
# ---------------------------------------------------------------------------

ORDER = ["R1", "R2_W1", "R2_W2", "R2_W3", "R3", "R4"]
STEP7_OUTCOMES = REPOSITORY / "outputs/step_7_empirical_synthesis/outcomes_all.csv"
CROSS_ROUND = REPOSITORY / "outputs/step_6_gate_d/reports/cross_round_14day_comparison.json"
R1_SUMMARY = RUNS["R1"] / "analysis_200_draws/summary_by_experiment.csv"
PALETTE = ("#257de0", "#f47230", "#00b894", "#f2a600")  # validated categorical slots 1-4 (Step 7), fixed order
MARKERS = ("o", "s", "^", "D")
COMPONENTS = ("raw", "tod_adjusted", "sub_hourly", "daily")
RANDOM_EXPERIMENTS = ("whole_day", "top10_fixed", "within_week", "random_minute")


def _get(d, path, default=None):
    for k in path.split("/"):
        if not isinstance(d, dict) or k not in d:
            return default
        d = d[k]
    return d


def _ratio(a, b):
    return None if a is None or b in (None, 0) else a / b


def period_metrics(p: dict) -> dict:
    """Flat descriptive metrics for one window-period (input measure; output peak composition added)."""
    i, o = p["input"], p["output"]
    g = lambda grp, k, s: _get(i, f"peak/groups/{grp}/{k}/{s}")  # noqa: E731
    burst = i["bursts"]["criteria"][PRIMARY]
    ident = i["identities"]
    row = {
        "accounts": i["accounts"], "eligible_f1_accounts": i["bursts"]["eligible"]["f1"]["accounts"],
        "eligible_f1_demand_share": i["bursts"]["eligible"]["f1"]["demand_share"],
        "top10_period_share": i["peak"]["top10_period_share"],
        "peak_active_p50": g("peak", "active", "p50"), "nonpeak_active_p50": g("nonpeak", "active", "p50"),
        "peak_effective_p50": g("peak", "effective", "p50"), "middle_effective_p50": g("middle_band", "effective", "p50"),
        "nonpeak_effective_p50": g("nonpeak", "effective", "p50"),
        "peak_top1_p50": g("peak", "top1", "p50"), "nonpeak_top1_p50": g("nonpeak", "top1", "p50"),
        "peak_top5_p50": g("peak", "top5", "p50"), "nonpeak_sample_top5_p50": g("nonpeak_sample", "top5", "p50"),
        "peak_top10_p50": g("peak", "top10", "p50"), "nonpeak_sample_top10_p50": g("nonpeak_sample", "top10", "p50"),
        "peak_outside_top10_mean": g("peak", "outside_top10", "mean"), "all_outside_top10_mean": g("all", "outside_top10", "mean"),
        "peak_burst_accounts_p50": g("peak", "burst_accounts", "p50"), "all_burst_accounts_mean": g("all", "burst_accounts", "mean"),
        "peak_burst_share_mean": g("peak", "burst_share", "mean"), "all_burst_share_mean": g("all", "burst_share", "mean"),
        "cv_account_p50": _get(i, "burstiness/cv/account_p50"), "cv_demand_p50": _get(i, "burstiness/cv/demand_weighted_p50"),
        "conditional_cv_demand_p50": _get(i, "burstiness/conditional_cv/demand_weighted_p50"),
        "active_fraction_demand_p50": _get(i, "burstiness/active_fraction/demand_weighted_p50"),
        "peak_to_average_demand_p50": _get(i, "burstiness/peak_to_average/demand_weighted_p50"),
        "episodes_per_day_demand_p50": _get(i, "burstiness/episodes_per_day/demand_weighted_p50"),
        "acf1_demand_mean": _get(i, "burstiness/acf1/demand_weighted_mean"), "acf60_demand_mean": _get(i, "burstiness/acf60/demand_weighted_mean"),
        "aggregate_hourly_cv": i["tod"]["aggregate_hourly_cv"], "aggregate_top4_share": i["tod"]["aggregate_top4_share"],
        "loo_profile_corr_account_p50": _get(i, "tod/loo_profile_correlation/account_p50"),
        "loo_profile_corr_demand_mean": _get(i, "tod/loo_profile_correlation/demand_weighted_mean"),
        "peak_hour_resultant_demand": i["tod"]["peak_hour_resultant_demand"],
        "peak_hour_entropy_demand_bits": i["tod"]["peak_hour_entropy_demand_bits"],
        "pairwise_profile_corr_uniform": _get(i, "tod/sample_uniform/mean_pairwise_correlation"),
        "pairwise_profile_corr_weighted": _get(i, "tod/sample_demand_weighted/mean_pairwise_correlation"),
        "burst_dispersion_index": burst["dispersion_index"], "burst_peak_contribution": burst["peak_contribution"],
        "burst_indicator_synchrony": burst.get("burst_indicator_synchrony"),
        # post hoc: between-day share of aggregate minute variance = Var(daily total / 1440) / Var(minute)
        "between_day_var_share_of_raw": _ratio(ident["daily"]["aggregate_variance"] / md.MINUTES_PER_DAY ** 2, ident["raw"]["aggregate_variance"]),
        "peak_over_nonpeak_effective": _ratio(_get(i, "peak/groups/peak/effective/p50"), _get(i, "peak/groups/nonpeak/effective/p50")),
        "peak_active_per_eligible": _ratio(_get(i, "peak/groups/peak/active/p50"), i["bursts"]["eligible"]["f1"]["accounts"]),
        "burst_count_peak_over_all": _ratio(burst["mean_count_peak"], burst["mean_count_all"]),
        "output_peak_effective_p50": _get(o, "peak/groups/peak/effective/p50"),
        "output_nonpeak_effective_p50": _get(o, "peak/groups/nonpeak/effective/p50"),
        "output_peak_top1_p50": _get(o, "peak/groups/peak/top1/p50"),
        "output_synchrony_raw": o["identities"]["raw"]["synchrony_index"],
        "output_synchrony_tod_adjusted": o["identities"]["tod_adjusted"]["synchrony_index"],
    }
    for c in COMPONENTS:
        row[f"synchrony_{c}"] = ident[c]["synchrony_index"]
        row[f"net_cov_share_{c}"] = _ratio(ident[c]["net_covariance"], ident[c]["aggregate_variance"])
    row["tod_adjusted_var_share_of_raw"] = _ratio(ident["tod_adjusted"]["aggregate_variance"], ident["raw"]["aggregate_variance"])
    row["sub_hourly_var_share_of_raw"] = _ratio(ident["sub_hourly"]["aggregate_variance"], ident["raw"]["aggregate_variance"])
    return row


def report() -> int:
    import csv

    real = {w: json.loads((OUT / f"real_{w}.json").read_text()) for w in ORDER}
    rand = {w: json.loads((OUT / f"randomized_{w}.json").read_text()) for w in ORDER}
    outcomes = pd.read_csv(STEP7_OUTCOMES)
    cross = {w["window"]: w for w in json.loads(CROSS_ROUND.read_text())["windows"]}
    rep = OUT / "report"
    rep.mkdir(parents=True, exist_ok=True)

    def reduction(w, scenario, measure="input_tokens"):
        r = outcomes[(outcomes.window == w) & (outcomes.scenario == scenario) & (outcomes.measure == measure) & (outcomes.statistic == "p99")]
        return float(r.reduction_pct_of_real.iloc[0]) if len(r) else None

    def write_csv(name, rows):
        path = rep / name
        if path.exists():
            raise SystemExit(f"refusing to overwrite {path}")
        with path.open("w", newline="") as fh:
            wr = csv.DictWriter(fh, fieldnames=list(rows[0]))
            wr.writeheader()
            wr.writerows(rows)

    # 1. six-window mechanism table (full period) and per-week rows
    mech, weeks = [], []
    for w in ORDER:
        rv = rand[w]
        base = {"window": w, "whole_day_reduction_pct": reduction(w, "whole_day"), "random_minute_reduction_pct": reduction(w, "random_minute"),
                "within_week_reduction_pct": reduction(w, "within_week"),
                "effective_input_accounts": cross[w]["concentration"]["c131_it"]["effective_accounts"]}
        for e in RANDOM_EXPERIMENTS:
            for c in ("raw", "tod_adjusted", "sub_hourly", "daily"):
                d = rv["experiments"][e]["full"]["real_minus_mean"][c]
                base[f"rand_{e}_{c}_var_change_pct_of_real"] = 100 * d / rv["real"]["full"][c]
            base[f"rand_{e}_hourly_cv_mean"] = rv["experiments"][e]["full"]["mean"]["hourly_cv"]
        base["real_hourly_cv"] = rv["real"]["full"]["hourly_cv"]
        mech.append({**base, **period_metrics(real[w]["periods"]["full"])})
        for period, half in (("week_1", "first_half"), ("week_2", "second_half")):
            row = {"window": w, "period": period, **period_metrics(real[w]["periods"][period])}
            ww = rv["experiments"]["within_week"].get(half)
            if ww:
                row["within_week_raw_var_change_pct_of_real"] = 100 * ww["real_minus_mean"]["raw"] / rv["real"][half]["raw"]
                row["within_week_tod_var_change_pct_of_real"] = 100 * ww["real_minus_mean"]["tod_adjusted"] / rv["real"][half]["tod_adjusted"]
            weeks.append(row)
    s1 = pd.read_csv(R1_SUMMARY)
    for row in weeks:
        if row["window"] == "R1":
            half = "first_half" if row["period"] == "week_1" else "second_half"
            r = s1[(s1.experiment == "within_week") & (s1.period == half) & (s1.quantity == "input") & (s1.statistic == "p99")]
            row["within_week_p99_reduction_pct"] = float(r.reduction_pct_of_real.iloc[0])
            row["real_p99_input"] = float(r.real.iloc[0])
    write_csv("mechanism_table.csv", mech)
    write_csv("weekly_mechanism_table.csv", weeks)

    # 2. burst-criterion sensitivity: every criterion x eligibility, every window and period (no selection)
    sens = []
    for w in ORDER:
        for period in PERIODS:
            b = real[w]["periods"][period]["input"]["bursts"]
            for key, c in b["criteria"].items():
                tag = key.split("_")[1]
                sens.append({"window": w, "period": period, "criterion": key, "eligible_accounts": b["eligible"][tag]["accounts"],
                             "eligible_demand_share": b["eligible"][tag]["demand_share"], "mean_count_all": c["mean_count_all"],
                             "mean_count_middle": c["mean_count_middle"], "mean_count_peak": c["mean_count_peak"],
                             "expected_count_independent": c["expected_count_independent"], "dispersion_index": c["dispersion_index"],
                             "burst_indicator_synchrony": c.get("burst_indicator_synchrony"),
                             "burst_share_all_mean": c["burst_demand_share_all_mean"], "burst_share_peak_mean": c["burst_demand_share_peak_mean"],
                             "peak_contribution": c["peak_contribution"]})
    write_csv("burst_criterion_sensitivity.csv", sens)

    # 3. markdown summary of the main table
    cols = [("whole_day_reduction_pct", "WD red. %", 2), ("effective_input_accounts", "eff. accts", 1), ("eligible_f1_accounts", "elig. f≥1%", 0),
            ("peak_effective_p50", "peak eff/min", 1), ("nonpeak_effective_p50", "non-peak eff/min", 1),
            ("peak_top1_p50", "peak top-1", 3), ("nonpeak_top1_p50", "non-peak top-1", 3),
            ("peak_outside_top10_mean", "peak outside top-10", 3), ("all_outside_top10_mean", "all outside top-10", 3),
            ("cv_demand_p50", "CV (dw p50)", 2), ("acf1_demand_mean", "ACF1 (dw)", 2), ("loo_profile_corr_demand_mean", "LOO ToD r (dw)", 2),
            ("aggregate_hourly_cv", "agg. hourly CV", 3), ("synchrony_raw", "ρ̄ raw", 4), ("synchrony_tod_adjusted", "ρ̄ ToD-adj", 4),
            ("synchrony_sub_hourly", "ρ̄ sub-hour", 4), ("synchrony_daily", "ρ̄ daily", 3),
            ("net_cov_share_tod_adjusted", "net cov / Var ToD-adj", 3), ("burst_dispersion_index", "burst DI", 2),
            ("burst_indicator_synchrony", "burst-indicator ρ̄ (post hoc)", 4), ("between_day_var_share_of_raw", "between-day Var share (post hoc)", 3),
            ("burst_peak_contribution", "burst share at peaks", 3), ("rand_whole_day_raw_var_change_pct_of_real", "WD ΔVar raw %", 2),
            ("rand_whole_day_tod_adjusted_var_change_pct_of_real", "WD ΔVar ToD-adj %", 2)]

    def fmt(v, dp):
        return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else f"{v:,.{dp}f}"

    lines = ["# Step 8 mechanism table (full 14-day period, primary-cap input tokens unless noted)", "",
             "| metric | " + " | ".join(ORDER) + " |", "|---|" + "---:|" * len(ORDER)]
    for key, label, dp in cols:
        lines.append(f"| {label} | " + " | ".join(fmt(r.get(key), dp) for r in mech) + " |")
    lines += ["", "## Weekly rows", "", "| window | period | " + " | ".join(lab for _, lab, _ in cols[2:21]) + " |",
              "|---|---|" + "---:|" * 19]
    for r in weeks:
        lines.append(f"| {r['window']} | {r['period']} | " + " | ".join(fmt(r.get(k), dp) for k, _, dp in cols[2:21]) + " |")
    path = rep / "mechanism_tables.md"
    if path.exists():
        raise SystemExit(f"refusing to overwrite {path}")
    path.write_text("\n".join(lines) + "\n")

    # 4. figures
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.ticker  # noqa: F401

    plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#666666",
                         "axes.labelcolor": "#191919", "xtick.color": "#666666", "ytick.color": "#666666", "axes.grid": True,
                         "grid.color": "#e6e6e6", "grid.linewidth": 0.6})

    def save(fig, name):
        p = rep / name
        if p.exists():
            raise SystemExit(f"refusing to overwrite {p}")
        fig.savefig(p, dpi=160, bbox_inches="tight")
        plt.close(fig)

    ys = np.arange(len(ORDER))[::-1]
    groups = (("peak", "busiest 1% of minutes"), ("middle_band", "40th–60th percentile minutes"), ("nonpeak", "all other minutes"))
    panels = (("effective", "effective accounts per minute (log)", True), ("active", "active accounts per minute (log)", True),
              ("top1", "top-1 account share of minute demand", False), ("burst_share", "share from accounts in a 3×-mean burst", False))
    for measure in ("input", "output"):
        fig, axes = plt.subplots(2, 2, figsize=(10, 6.4))
        for ax, (key, label, log) in zip(axes.flat, panels):
            for k, (grp, glabel) in enumerate(groups):
                for y, w in zip(ys, ORDER):
                    d = _get(real[w], f"periods/full/{measure}/peak/groups/{grp}/{key}")
                    if not d or not d.get("n"):
                        continue
                    yy = y + (1 - k) * 0.22
                    ax.plot([d["p10"], d["p90"]], [yy, yy], color=PALETTE[k], lw=1.6, alpha=0.6, solid_capstyle="round")
                    ax.scatter([d["p50"]], [yy], s=30, marker=MARKERS[k], color=PALETTE[k], edgecolors="white", linewidths=0.8, zorder=3,
                               label=glabel if y == ys[0] else None)
            ax.set_yticks(ys, [w.replace("_", " ") for w in ORDER])
            ax.set_xlabel(label)
            if log:
                ax.set_xscale("log")
                ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
                ax.xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        fig.legend(*axes.flat[0].get_legend_handles_labels(), loc="upper center", bbox_to_anchor=(0.5, 1.0), ncol=3, frameon=False)
        fig.text(0.5, -0.02, f"Primary-cap {measure} tokens, full 14-day window. Marker: median minute; line: 10th–90th percentile of minutes.",
                 ha="center", color="#666666")
        fig.tight_layout(rect=(0, 0, 1, 0.95))
        save(fig, f"fig_peak_composition_{measure}.png")

    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    labels = {"raw": "raw minutes", "tod_adjusted": "time-of-day adjusted", "sub_hourly": "within-hour (sub-hourly)", "daily": "daily totals"}
    for k, c in enumerate(COMPONENTS):
        axes[0].scatter([r[f"synchrony_{c}"] for r in mech], ys + (1.5 - k) * 0.16, s=30, marker=MARKERS[k], color=PALETTE[k],
                        edgecolors="white", linewidths=0.8, zorder=3, label=labels[c])
        axes[1].scatter([r[f"net_cov_share_{c}"] for r in mech], ys + (1.5 - k) * 0.16, s=30, marker=MARKERS[k], color=PALETTE[k],
                        edgecolors="white", linewidths=0.8, zorder=3)
    for ax, lab in zip(axes, ("synchrony index ρ̄ (σσ-weighted mean pairwise correlation, symlog)", "net covariance / aggregate variance")):
        ax.set_yticks(ys, [w.replace("_", " ") for w in ORDER])
        ax.axvline(0, color="#9c9c9c", lw=0.8)
        ax.set_xlabel(lab)
    axes[0].set_xscale("symlog", linthresh=1e-3)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper center", bbox_to_anchor=(0.5, 1.0), ncol=4, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    save(fig, "fig_synchronization.png")

    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for k, e in enumerate(RANDOM_EXPERIMENTS):
        for ax, c in zip(axes, ("raw", "tod_adjusted")):
            ax.scatter([r[f"rand_{e}_{c}_var_change_pct_of_real"] for r in mech], ys + (1.5 - k) * 0.16, s=30, marker=MARKERS[k],
                       color=PALETTE[k], edgecolors="white", linewidths=0.8, zorder=3, label=e.replace("_", " ") if c == "raw" else None)
    for ax, lab in zip(axes, ("raw", "time-of-day adjusted")):
        ax.set_yticks(ys, [w.replace("_", " ") for w in ORDER])
        ax.axvline(0, color="#9c9c9c", lw=0.8)
        ax.set_xlabel(f"(real − mean randomized) aggregate {lab} variance, % of real")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper center", bbox_to_anchor=(0.5, 1.0), ncol=4, frameon=False)
    fig.text(0.5, -0.04, "Means over saved draws. Whole-day, top-10-fixed and within-week rotations keep every account's variances, so these are changes in "
             "net cross-account covariance; random-minute keeps only raw account variances. Variance changes are not p99 changes.",
             ha="center", color="#666666", wrap=True, fontsize=8)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    save(fig, "fig_randomized_variance_change.png")
    print(json.dumps({"report": str(rep.relative_to(REPOSITORY)), "files": sorted(p.name for p in rep.iterdir())}))
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("real")
    r.add_argument("--windows", nargs="+", choices=list(WINDOWS), required=True)
    q = sub.add_parser("randomized")
    q.add_argument("--windows", nargs="+", choices=list(WINDOWS), required=True)
    sub.add_parser("report")
    args = parser.parse_args(argv)
    if args.command == "report":
        return report()
    for window in args.windows:
        if args.command == "real":
            path = OUT / f"real_{window}.json"
            if path.exists():
                raise SystemExit(f"refusing to overwrite {path}")
            _write(path, run_window(window))
        else:
            _write(OUT / f"randomized_{window}.json", randomized_window(window))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
