"""Consolidated B3d + Gate D empirical synthesis (local, read-only on completed artifacts).

Subcommands
-----------
``workload``   descriptive account-activity and missingness profiles of the six 14-day
               windows and the 42-day round-2 window from the existing validated
               account-minute derivatives (never request-level sources).
``build``      definitive tables from the completed draws: six-window real-vs-randomized
               outcomes, matched paired contrasts, round-2 42-day attenuation, threshold
               sensitivity, consolidated convergence, rule review, reproducibility checks
               against the existing analysis outputs, and figures.
``tables``     Markdown result tables formatted from the ``build`` outputs.
``inventory``  joint minute-level vector inventory for the capacity-modeling handoff
               (paths, schemas, draw identities, grids, checksums).

Never starts randomization, filtering or extraction; never accesses the network;
refuses to overwrite outputs.  Output: ``outputs/step_7_empirical_synthesis/`` (Git-excluded).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import math
import sys
from datetime import datetime, timedelta
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from src import b3_convergence as conv  # noqa: E402
from src import empirical_synthesis as es  # noqa: E402
from src import gate_d_diagnostics as gdd  # noqa: E402

OUT = REPOSITORY / "outputs" / "step_7_empirical_synthesis"


def _module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


b3a = _module("b3_analysis", REPOSITORY / "scripts" / "analyze_step_5_b3_results.py")

R1_RUN = REPOSITORY / "outputs/step_3_runs/full_100_seed42_20261206"
R1_ANALYSIS = R1_RUN / "analysis_200_draws"
R2_B3 = REPOSITORY / "outputs/step_5_round2_b3"
R2_ANALYSIS = R2_B3 / "analysis_20261206"
GD_RAND = REPOSITORY / "outputs/step_6_gate_d/randomization"
GD_ANALYSIS = GD_RAND / "analysis_100_draws"
R2_B2_RUN = REPOSITORY / "outputs/step_5_round2_b2/round2_42day_b2_20261206"
GD_FILTER = REPOSITORY / "outputs/step_6_gate_d/filtering"
CROSS_ROUND = REPOSITORY / "outputs/step_6_gate_d/reports/cross_round_14day_comparison.json"

# (label, source run, analysis label, draws)
WINDOWS = (
    ("R1", R1_RUN, "round1_14d", 200),
    ("R2_W1", R2_B3 / "w1_research_20261206", "w1", 100),
    ("R2_W2", R2_B3 / "w2_research_20261206", "w2", 100),
    ("R2_W3", R2_B3 / "w3_research_20261206", "w3", 100),
    ("R3", GD_RAND / "r3_seed5301", "r3", 100),
    ("R4", GD_RAND / "r4_seed5401", "r4", 100),
)
FULL_42D = ("R2_42d", R2_B3 / "full_42d_research_20261206", "full_42d", 100)
MEASURES = ("input_tokens", "output_tokens", "request_count", "offered_request_count", "missing_token_request_count")
COUNTERFACTUALS = ("whole_day", "top10_fixed", "random_minute", "within_week")
R1_QUANTITY = {"input": "input_tokens", "output": "output_tokens", "requests": "request_count"}
CONTRASTS = (("top10_fixed", "whole_day"), ("random_minute", "whole_day"), ("within_week", "whole_day"),
             ("whole_day_cap163840", "whole_day"), ("regime_whole_day", "whole_day"), ("within_week", "regime_whole_day"),
             ("dominant_fixed_whole_day", "whole_day"), ("dominant_fixed_regime_whole_day", "regime_whole_day"),
             ("regime_whole_day_cap163840", "regime_whole_day"))
PAIRING = {**b3a.PAIRING, ("within_week", "regime_whole_day"): "index-paired"}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json(path: Path, value) -> None:
    if path.exists():
        raise SystemExit(f"refusing to overwrite {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


def _write_csv(path: Path, rows: list[dict]) -> None:
    if path.exists():
        raise SystemExit(f"refusing to overwrite {path}")
    pd.DataFrame(rows).to_csv(path, index=False)


# ---------------------------------------------------------------------------
# Loading completed draws
# ---------------------------------------------------------------------------


def load_round1() -> dict:
    table = pq.read_table(R1_ANALYSIS / "all_draw_statistics.parquet").to_pandas()
    table = table[table.period == "full"].sort_values(["experiment", "draw_index"], kind="stable")
    results = json.loads((R1_ANALYSIS / "results.json").read_text())
    real = next(r for r in results["real_metrics"] if r["period"] == "full")
    vectors = pq.read_table(R1_ANALYSIS / "real_minute_vectors.parquet").to_pandas()
    full = vectors[vectors.period == "full"].sort_values("minute_start")
    recomputed = {"input_tokens_p99": es.series_p99(full.it_tokens_sum.tolist()), "input_tokens_max": es.series_max(full.it_tokens_sum.tolist()),
                  "output_tokens_p99": es.series_p99(full.ot_tokens_sum.tolist()), "output_tokens_max": es.series_max(full.ot_tokens_sum.tolist()),
                  "request_count_p99": es.series_p99(full.request_count.tolist()), "request_count_max": es.series_max(full.request_count.tolist())}
    mismatch = {k: (real[k], v) for k, v in recomputed.items() if float(real[k]) != v}
    if mismatch or len(full) != es.FOURTEEN_DAY_MINUTES:
        raise SystemExit(f"round-1 real values do not reproduce: {mismatch}")
    return {"draws": {e: g.sort_values("draw_index") for e, g in table.groupby("experiment")}, "real": {"real": real},
            "experiments": sorted(table.experiment.unique()), "measures": ("input_tokens", "output_tokens", "request_count"),
            "real_recomputed_from_minute_vectors": True}


def load_b3(run_dir: Path, draws: int) -> dict:
    window = b3a.load_window(run_dir, draws)
    full = window["draws"][window["draws"].period == "full"]
    return {"draws": {e: g.sort_values("draw_index") for e, g in full.groupby("experiment")},
            "real": {"real": window["real"][("real", "full")], "real_cap163840": window["real"].get(("real_cap163840", "full"))},
            "experiments": window["experiments"], "measures": MEASURES, "raw": window}


def load_all() -> dict:
    out = {}
    for label, run, _, draws in WINDOWS + (FULL_42D,):
        out[label] = load_round1() if label == "R1" else load_b3(run, draws)
    return out


def real_for(window: dict, experiment: str) -> dict:
    return window["real"]["real_cap163840"] if experiment.endswith("_cap163840") else window["real"]["real"]


def has_measure(window: dict, experiment: str, measure: str) -> bool:
    frame = window["draws"][experiment]
    column = f"{measure}_p99"
    return measure in window["measures"] and column in frame and frame[column].notna().all()


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------


def outcome_rows(windows: dict) -> list[dict]:
    rows = []
    for label, window in windows.items():
        for experiment in window["experiments"]:
            for measure in MEASURES:
                if not has_measure(window, experiment, measure):
                    continue
                for statistic in ("p99", "max"):
                    column = f"{measure}_{statistic}"
                    frame = window["draws"][experiment]
                    row = {"window": label, "scenario": experiment, "measure": measure, "statistic": statistic}
                    row |= es.outcome_summary(float(real_for(window, experiment)[column]), frame[column].astype(float).tolist())
                    rows.append(row)
    es.check_unique_labels(rows)
    return rows


def contrast_rows(windows: dict) -> list[dict]:
    rows = []
    for label, window in windows.items():
        for first, second in CONTRASTS:
            if first not in window["draws"] or second not in window["draws"]:
                continue
            a, b = window["draws"][first], window["draws"][second]
            for measure in MEASURES:
                if not (has_measure(window, first, measure) and has_measure(window, second, measure)):
                    continue
                for statistic in ("p99", "max"):
                    column = f"{measure}_{statistic}"
                    scale = float(window["real"]["real"][column])
                    row = {"window": label, "scenario": f"{first} - {second}", "pairing": PAIRING.get((first, second), "coupled" if label == "R1" and first == "random_minute" else "index-paired"),
                           "measure": measure, "statistic": statistic}
                    row |= es.paired_contrast(a.draw_index.tolist(), a[column].astype(float).tolist(), b.draw_index.tolist(), b[column].astype(float).tolist(), scale)
                    rows.append(row)
    es.check_unique_labels(rows)
    return rows


def attenuation_rows(outcomes: list[dict]) -> list[dict]:
    index = {(r["window"], r["scenario"], r["measure"], r["statistic"]): r for r in outcomes}
    rows = []
    for window in ("R2_42d", "R2_W1"):
        for constrained in ("regime_whole_day", "within_week"):
            for measure in ("input_tokens", "output_tokens", "request_count", "offered_request_count"):
                for statistic in ("p99", "max"):
                    u, c = index.get((window, "whole_day", measure, statistic)), index.get((window, constrained, measure, statistic))
                    if not u or not c:
                        continue
                    rows.append({"window": window, "unrestricted": "whole_day", "constrained": constrained, "measure": measure, "statistic": statistic,
                                 "real": u["real"], "mean_unrestricted": u["mean_randomized"], "mean_constrained": c["mean_randomized"],
                                 **es.attenuation(u["real"], u["mean_randomized"], c["mean_randomized"])})
    return rows


def reproducibility(outcomes: list[dict], contrasts: list[dict]) -> dict:
    """Compare recomputed values with the existing analysis outputs (relative differences)."""
    existing = []
    for path, names in ((R2_ANALYSIS / "summary_by_experiment.csv", {"w1": "R2_W1", "w2": "R2_W2", "w3": "R2_W3", "full_42d": "R2_42d"}),
                        (GD_ANALYSIS / "summary_by_experiment.csv", {"r3": "R3", "r4": "R4"})):
        frame = pd.read_csv(path)
        frame = frame[frame.period == "full"]
        for _, r in frame.iterrows():
            existing.append((names[r["window"]], r["experiment"], r["measure"], r["statistic"], r))
    r1 = pd.read_csv(R1_ANALYSIS / "summary_by_experiment.csv")
    for _, r in r1[r1.period == "full"].iterrows():
        existing.append(("R1", r["experiment"], R1_QUANTITY[r["quantity"]], r["statistic"], r))
    index = {(r["window"], r["scenario"], r["measure"], r["statistic"]): r for r in outcomes}
    fields = {"real": "real", "mean_randomized": "mean", "sd_randomized": "sd", "mcse_mean": "mcse_mean", "p5_randomized": "p5",
              "p95_randomized": "p95", "reduction_pct_of_real": "reduction_pct_of_real", "excess_pct_over_randomized": "excess_pct_over_shifted"}
    worst, compared, missing = 0.0, 0, []
    for key in [(w, e, m, s) for w, e, m, s, _ in existing]:
        if key not in index:
            missing.append(key)
    for w, e, m, s, r in existing:
        mine = index.get((w, e, m, s))
        if mine is None:
            continue
        for a, b in fields.items():
            x, y = mine[a], float(r[b])
            compared += 1
            worst = max(worst, abs(x - y) / max(abs(y), 1e-12) if y else abs(x))
        if "draws_at_or_above_real" in r and not pd.isna(r["draws_at_or_above_real"]) and int(r["draws_at_or_above_real"]) != mine["draws_at_or_above_real"]:
            worst = max(worst, 1.0)
    paired_existing = []
    for path, names in ((R2_ANALYSIS / "paired_contrasts.csv", {"w1": "R2_W1", "w2": "R2_W2", "w3": "R2_W3", "full_42d": "R2_42d"}),
                        (GD_ANALYSIS / "paired_contrasts.csv", {"r3": "R3", "r4": "R4"})):
        for _, r in pd.read_csv(path).iterrows():
            paired_existing.append(((names[r["window"]], r["contrast"], r["measure"], r["statistic"]), r))
    pindex = {(r["window"], r["scenario"], r["measure"], r["statistic"]): r for r in contrasts}
    pworst, pcompared = 0.0, 0
    for key, r in paired_existing:
        mine = pindex[key]
        for a, b in (("mean_difference", "mean"), ("mcse_difference", "mcse_mean"), ("mean_difference_pct_of_real", "mean_difference_pct_of_real")):
            y = float(r[b])
            pworst = max(pworst, abs(mine[a] - y) / max(abs(y), 1e-12) if y else abs(mine[a]))
            pcompared += 1
        if (mine["draws_positive"], mine["draws_negative"]) != (int(r["draws_positive"]), int(r["draws_negative"])):
            pworst = max(pworst, 1.0)
    return {"summary_values_compared": compared, "summary_max_relative_difference": worst, "summary_rows_missing_from_recomputation": missing,
            "paired_values_compared": pcompared, "paired_max_relative_difference": pworst,
            "tolerance": 1e-9, "reproduced": worst <= 1e-9 and pworst <= 1e-9 and not missing}


def convergence_rows(windows: dict) -> tuple[list[dict], dict]:
    """Unchanged prospective criterion recomputed for every 100-draw window and compared with the saved reports."""
    saved = {**json.loads((R2_ANALYSIS / "convergence.json").read_text()), **json.loads((GD_ANALYSIS / "convergence.json").read_text())}
    names = {"R2_W1": "w1", "R2_W2": "w2", "R2_W3": "w3", "R2_42d": "full_42d", "R3": "r3", "R4": "r4"}
    rows, agreement = [], {"compared": 0, "status_mismatches": [], "mcse_max_relative_difference": 0.0}
    for label, key in names.items():
        window = windows[label]
        offered = [e for e in window["experiments"] if b3a.er.EXPERIMENTS[e].offered]
        draws = {e: window["draws"][e].to_dict("records") for e in window["experiments"]}
        result = conv.evaluate_window(draws, {"full": window["real"]["real"]}, offered, sensitivity_real=window["real"]["real_cap163840"])
        for kind in ("outcomes", "contrasts"):
            for name, ev in result[kind].items():
                old = saved[key][kind][name]
                agreement["compared"] += 1
                if old["status"] != ev["status"]:
                    agreement["status_mismatches"].append((label, name))
                agreement["mcse_max_relative_difference"] = max(agreement["mcse_max_relative_difference"],
                                                                abs(old["mcse"] - ev["mcse"]) / max(abs(old["mcse"]), 1e-12))
                metric = name.split(":")[1]
                evaluation = conv.Evaluation(ev["scale"], ev["draws"], {}, ev["stability_change_75_to_100"], ev["stability_limit"], ev["mcse"],
                                             ev["mcse_limit"], ev["stability_met"], ev["precision_met"], ev["status"])
                rows.append({"window": label, "kind": kind[:-1], "name": name, "class": es.outcome_class(metric, kind == "contrasts"),
                             "draws": ev["draws"], "scale": ev["scale"], "mcse": ev["mcse"],
                             "mcse_pct_of_scale": 100 * ev["mcse"] / ev["scale"] if ev["scale"] else None,
                             "stability_met": ev["stability_met"], "precision_met": ev["precision_met"], "status": ev["status"],
                             "recommended_total_draws": None if evaluation.met else conv.required_draws(evaluation)})
    # Round 1: original documented rule only (the B3 criterion was not its approved rule; MCSE shown descriptively).
    r1 = pd.read_csv(R1_ANALYSIS / "summary_by_experiment.csv")
    for _, r in r1[r1.period == "full"].iterrows():
        rows.append({"window": "R1", "kind": "outcome", "name": f"{r['experiment']}:{R1_QUANTITY[r['quantity']]}_{r['statistic']}",
                     "class": es.outcome_class(f"{R1_QUANTITY[r['quantity']]}_{r['statistic']}", False), "draws": int(r["n"]), "scale": r["real"],
                     "mcse": r["mcse_mean"], "mcse_pct_of_scale": 100 * r["mcse_mean"] / r["real"],
                     "stability_met": None, "precision_met": None,
                     "status": "round1_documented_rule_175_200_" + ("met" if bool(r["convergence_documented_rule_met"]) else "not_met"),
                     "recommended_total_draws": None})
    return rows, agreement


def threshold_rows(windows: dict, contrasts: list[dict], cross: dict) -> list[dict]:
    rows = []
    for w in cross["windows"]:
        s = w["minute_series"]
        rows.append({"window": w["window"], "source": "cross_round_14day_comparison.json",
                     "real_input_p99_131072": s["c131_it"]["p99"], "real_input_p99_163840": s["c163_it"]["p99"],
                     "real_input_p99_increase_pct": 100 * (s["c163_it"]["p99"] - s["c131_it"]["p99"]) / s["c131_it"]["p99"],
                     "real_input_max_131072": s["c131_it"]["max"], "real_input_max_163840": s["c163_it"]["max"],
                     "real_input_max_increase_pct": 100 * (s["c163_it"]["max"] - s["c131_it"]["max"]) / s["c131_it"]["max"]})
    for label, window in windows.items():
        if window["real"].get("real_cap163840") is None:
            continue
        a, b = window["real"]["real"], window["real"]["real_cap163840"]
        rows.append({"window": label, "source": "run_identity real statistics",
                     **{f"real_{m}_{s}_increase_pct": 100 * (b[f"{m}_{s}"] - a[f"{m}_{s}"]) / a[f"{m}_{s}"]
                        for m in ("input_tokens", "output_tokens", "request_count") for s in ("p99", "max")}})
    return rows


def rule_review() -> dict:
    out = {}
    for n in (3, 4):
        d = json.loads((REPOSITORY / f"outputs/step_6_gate_d/reports/round_{n}_diagnostics.json").read_text())
        r = d["discontinuity_rule"]
        daily = d["temporal"]["daily"]
        split = {3: "1970-06-30", 4: "1970-09-27"}[n]
        index = next(i for i, x in enumerate(daily) if x["day"].startswith(split))
        out[f"R{n}"] = {"implemented_result": r, "margins": es.rule_margins(daily, r["half_account_ratio"], r["hourly_step_ratio_range"],
                                                                             r["longest_zero_offered_run"]["minutes"], r["rule"]),
                        "drift_at_observed_change": es.drift_summary(daily, index),
                        "top1_identity_constant": len({x["top1_account_c131_it"] for x in daily}) == 1,
                        "daily": [{k: x[k] for k in ("day", "offered_accounts", "top1_share_c131_it", "effective_accounts_c131_it",
                                                     "effective_accounts_offered", "c131_it_tokens", "jointly_missing_rate")} for x in daily],
                        "max_effective_accounts_given_top1": [es.hhi_floor_from_top1(x["top1_share_c131_it"]) for x in daily]}
    return out


# ---------------------------------------------------------------------------
# Workload profiles (existing account-minute derivatives only)
# ---------------------------------------------------------------------------

R1_OFFERED = REPOSITORY / "outputs/step_2_deepseek_v3_0324_offered_account_minute_demand.parquet"
R1_PRIMARY = REPOSITORY / "outputs/step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet"
PROFILE_WINDOWS = (
    ("R1", datetime(1970, 1, 29), 14, None),
    ("R2_W1", datetime(1970, 3, 21), 14, (R2_B2_RUN, ("b1", "b2"))),
    ("R2_W2", datetime(1970, 4, 4), 14, (R2_B2_RUN, ("b3", "b4"))),
    ("R2_W3", datetime(1970, 4, 18), 14, (R2_B2_RUN, ("b5", "b6"))),
    ("R3", datetime(1970, 6, 21), 14, (GD_FILTER / "round_3", ("b1", "b2"))),
    ("R4", datetime(1970, 9, 20), 14, (GD_FILTER / "round_4", ("b1", "b2"))),
    ("R2_42d", datetime(1970, 3, 21), 42, (R2_B2_RUN, ("b1", "b2", "b3", "b4", "b5", "b6"))),
)
MINUTE_EXPRS = {
    "offered": "offered_request_count", "missing": "jointly_missing_it_ot_requests", "it_only_missing": "it_only_missing_requests",
    "ot_only_missing": "ot_only_missing_requests", "recorded_requests": "jointly_valid_token_requests",
}
COMBINED_EXTRA = {"c131_requests": "coalesce(c131_request_count, 0)", "c131_it": "coalesce(c131_it_tokens, 0)", "c131_ot": "coalesce(c131_ot_tokens, 0)",
                  "recorded_it": "coalesce(recorded_it_tokens, 0)", "ttft_missing": "ttft_missing_requests",
                  "recorded_ttft_missing": "recorded_ttft_missing_requests", "completed_missing": "completed_at_missing_requests"}
R1_PRIMARY_EXPRS = {"c131_requests": "request_count", "c131_it": "it_tokens_sum", "c131_ot": "ot_tokens_sum"}


def _series(con, table: str, exprs: dict, start: datetime, end: datetime) -> dict[str, list[float]]:
    n = int((end - start).total_seconds() // 60)
    select = ", ".join(f"sum({e}) AS {k}" for k, e in exprs.items())
    result = con.execute(f"SELECT CAST(date_diff('minute', {gdd.ts(start)}, minute_start) AS BIGINT) AS i, {select} FROM {table} "
                         f"WHERE minute_start >= {gdd.ts(start)} AND minute_start < {gdd.ts(end)} GROUP BY 1").fetchall()
    out = {k: [0.0] * n for k in exprs}
    for row in result:
        for j, k in enumerate(exprs, 1):
            out[k][row[0]] = float(row[j] or 0)
    return out


def _activity(con, offered_table: str, tokens_table: str, it_expr: str, start: datetime, days: int) -> dict:
    end = start + timedelta(days=days)
    where = f"minute_start >= {gdd.ts(start)} AND minute_start < {gdd.ts(end)}"
    daily = con.execute(f"SELECT date_trunc('day', minute_start) AS d, count(DISTINCT user_id) FROM {offered_table} WHERE {where} AND offered_request_count > 0 GROUP BY 1 ORDER BY 1").fetchall()
    hourly = [r[0] for r in con.execute(f"SELECT count(DISTINCT user_id) FROM {offered_table} WHERE {where} AND offered_request_count > 0 GROUP BY date_trunc('hour', minute_start)").fetchall()]
    weekly = con.execute(f"SELECT date_diff('day', {gdd.ts(start)}, minute_start) // 7 AS w, count(DISTINCT user_id) FROM {offered_table} WHERE {where} AND offered_request_count > 0 GROUP BY 1 ORDER BY 1").fetchall()
    days_active = dict(con.execute(f"SELECT user_id, count(DISTINCT date_trunc('day', minute_start)) FROM {offered_table} WHERE {where} AND offered_request_count > 0 GROUP BY 1").fetchall())
    it_totals = dict(con.execute(f"SELECT user_id, sum({it_expr}) FROM {tokens_table} WHERE {where} GROUP BY 1").fetchall())
    total_it = sum(float(v or 0) for v in it_totals.values())
    hourly_sorted = sorted(hourly)
    hours = days * 24

    def share(pred):
        return sum(float(it_totals.get(a, 0) or 0) for a, d in days_active.items() if pred(d)) / total_it if total_it else None

    return {"daily_active_offered_accounts": [{"day": str(d)[:10], "accounts": c} for d, c in daily],
            "daily_active_min": min(c for _, c in daily), "daily_active_max": max(c for _, c in daily),
            "daily_active_median": es_median([c for _, c in daily]),
            "hourly_active_mean": sum(hourly) / hours, "hourly_active_median": es_median(hourly_sorted + [0] * (hours - len(hourly))),
            "hourly_active_min": 0 if len(hourly) < hours else hourly_sorted[0], "hourly_active_max": hourly_sorted[-1],
            "hours_with_activity": len(hourly), "weekly_distinct_offered_accounts": [c for _, c in weekly],
            "accounts_active_every_day": sum(d == days for d in days_active.values()),
            "accounts_active_at_least_half_days": sum(2 * d >= days for d in days_active.values()),
            "accounts_active_one_day_only": sum(d == 1 for d in days_active.values()),
            "primary_it_share_accounts_active_every_day": share(lambda d: d == days),
            "primary_it_share_accounts_active_at_least_half_days": share(lambda d: 2 * d >= days)}


def es_median(values):
    s = sorted(values)
    n = len(s)
    return None if not n else (s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2)


def workload() -> dict:
    con = gdd.connect(OUT / "duckdb-temp")
    con.execute("SET threads = 4")
    out = {}
    for label, start, days, combined in PROFILE_WINDOWS:
        end = start + timedelta(days=days)
        if combined is None:
            offered_t, tokens_t = gdd.files([R1_OFFERED]), gdd.files([R1_PRIMARY])
            series = _series(con, offered_t, MINUTE_EXPRS, start, end) | _series(con, tokens_t, R1_PRIMARY_EXPRS, start, end)
            it_expr = "it_tokens_sum"
        else:
            run, blocks = combined
            offered_t = tokens_t = gdd.files([run / "blocks" / b / "combined_account_minute.parquet" for b in blocks])
            series = _series(con, offered_t, {**MINUTE_EXPRS, **COMBINED_EXTRA}, start, end)
            it_expr = "coalesce(c131_it_tokens, 0)"
        tot = {k: sum(v) for k, v in series.items()}
        offered = tot["offered"]
        miss = {"offered_requests": offered, "jointly_missing": tot["missing"], "jointly_missing_rate": tot["missing"] / offered,
                "it_only_missing": tot["it_only_missing"], "ot_only_missing": tot["ot_only_missing"],
                "recorded_token_requests": tot["recorded_requests"], "included_primary_requests": tot["c131_requests"],
                "busiest_offered": es.busiest_missing(series["offered"], series["missing"], series["offered"]),
                "busiest_primary_it": es.busiest_missing(series["offered"], series["missing"], series["c131_it"]),
                "busiest_overlap_offered_vs_primary_it": es.busiest_overlap(series["offered"], series["c131_it"]),
                "busiest_overlap_offered_vs_primary_ot": es.busiest_overlap(series["offered"], series["c131_ot"]),
                "busiest_overlap_primary_it_vs_ot": es.busiest_overlap(series["c131_it"], series["c131_ot"]),
                "busiest_set_size": len(es.busiest_minutes(series["offered"])),
                "offered_p99": es.series_p99(series["offered"]), "missing_p99": es.series_p99(series["missing"]),
                "zero_offered_minutes": sum(v == 0 for v in series["offered"])}
        if "busiest_recorded_it" not in miss and "recorded_it" in series:
            miss["busiest_recorded_it"] = es.busiest_missing(series["offered"], series["missing"], series["recorded_it"])
            ttft = tot["ttft_missing"]
            rec_ttft = tot["recorded_ttft_missing"]
            miss["ttft_missing_rate_overall"] = ttft / offered
            miss["ttft_missing_rate_given_tokens_recorded"] = rec_ttft / tot["recorded_requests"]
            miss["ttft_missing_rate_given_tokens_jointly_missing"] = (ttft - rec_ttft) / tot["missing"] if tot["missing"] else None
            miss["completed_at_missing_rate_overall"] = tot["completed_missing"] / offered
        else:
            miss["unavailable"] = "round-1 derivatives carry no TTFT, completion-time or recorded-token (pre-cap) minute fields"
        activity = _activity(con, offered_t, tokens_t, it_expr, start, days)
        daily_it = [sum(series["c131_it"][i * 1440:(i + 1) * 1440]) for i in range(days)]
        weekly_it = [sum(daily_it[w * 7:(w + 1) * 7]) for w in range(days // 7)]
        out[label] = {"interval": [str(start), str(end)], "missingness": miss, "activity": activity,
                      "trend": {"daily_primary_it": daily_it, "weekly_primary_it": weekly_it,
                                "daily_primary_it_cv": (pd.Series(daily_it).std(ddof=1) / pd.Series(daily_it).mean()),
                                "weekly_offered": [sum(series["offered"][w * 10080:(w + 1) * 10080]) for w in range(days // 7)]}}
        print(json.dumps({"window": label, "done": True}), flush=True)
    return out


# ---------------------------------------------------------------------------
# Figures
# ---------------------------------------------------------------------------

PALETTE = ("#257de0", "#f47230", "#00b894", "#f2a600")  # validated categorical slots 1-4, fixed order
MARKERS = ("o", "s", "^", "D")
WINDOW_ORDER = ("R1", "R2_W1", "R2_W2", "R2_W3", "R3", "R4")


def figures(out: Path, outcomes: list[dict], cross: dict, attenuation: list[dict], profiles: dict | None) -> list[str]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#666666",
                         "axes.labelcolor": "#191919", "xtick.color": "#666666", "ytick.color": "#666666", "axes.grid": True,
                         "grid.color": "#e6e6e6", "grid.linewidth": 0.6})
    index = {(r["window"], r["scenario"], r["measure"], r["statistic"]): r for r in outcomes}
    eff = {w["window"]: w["concentration"] for w in cross["windows"]}
    names = []

    def save(fig, name):
        path = out / name
        if path.exists():
            raise SystemExit(f"refusing to overwrite {path}")
        fig.savefig(path, dpi=160, bbox_inches="tight")
        plt.close(fig)
        names.append(name)

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.8))
    for ax, measure, conc, title in ((axes[0], "input_tokens", "c131_it", "Input tokens"), (axes[1], "output_tokens", "c131_ot", "Output tokens")):
        for w in WINDOW_ORDER:
            r = index[(w, "whole_day", measure, "p99")]
            x = eff[w][conc]["effective_accounts"]
            y, e = r["reduction_pct_of_real"], 100 * r["mcse_mean"] / r["real"]
            ax.errorbar([x], [y], yerr=[[1.96 * e], [1.96 * e]], fmt="o", ms=6, color=PALETTE[0], ecolor="#9c9c9c", elinewidth=1, capsize=2)
            ax.annotate(w.replace("_", " "), (x, y), textcoords="offset points", xytext=(6, -11) if w == "R2_W2" else (6, 4), fontsize=8, color="#191919")
        ax.axhline(0, color="#666666", lw=0.8)
        ax.set_xscale("log")
        ax.set_xlabel(f"Effective accounts, primary {title.split()[0].lower()} tokens (1/HHI, log scale)")
        ax.set_ylabel("Whole-day p99 reduction, % of real")
        ax.set_title(f"{title}: whole-day rotation", loc="left", fontsize=10)
    fig.text(0, -0.04, "Descriptive only; six observational windows; no fitted relationship. Error bars: ±1.96 MCSE (randomization only).",
             fontsize=7.5, color="#666666")
    save(fig, "figure_diversity_vs_whole_day_contrast.png")

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.8), sharey=True)
    for ax, measure, title in ((axes[0], "input_tokens", "Input-token p99"), (axes[1], "output_tokens", "Output-token p99")):
        for k, cf in enumerate(COUNTERFACTUALS):
            ys = list(range(len(WINDOW_ORDER)))
            xs = [index[(w, cf, measure, "p99")]["reduction_pct_of_real"] for w in WINDOW_ORDER]
            ax.scatter(xs, [y + (k - 1.5) * 0.16 for y in ys], s=26, marker=MARKERS[k], color=PALETTE[k], label=cf.replace("_", " "),
                       edgecolors="white", linewidths=0.8, zorder=3)
        ax.axvline(0, color="#666666", lw=0.8)
        ax.set_yticks(range(len(WINDOW_ORDER)), [w.replace("_", " ") for w in WINDOW_ORDER])
        ax.invert_yaxis()
        ax.set_xlabel("Reduction relative to real p99 (%)")
        ax.set_title(title, loc="left", fontsize=10)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=4, fontsize=8, frameon=False, bbox_to_anchor=(0.5, -0.06))
    save(fig, "figure_counterfactual_comparison.png")

    fig, ax = plt.subplots(figsize=(6.5, 3.2))
    labels, rows = [], []
    for window in ("R2_42d", "R2_W1"):
        for measure in ("input_tokens", "output_tokens"):
            labels.append(f"{window.replace('_', ' ')} {measure.split('_')[0]}")
            rows.append([index[(window, s, measure, "p99")]["excess_pct_over_randomized"] for s in ("whole_day", "regime_whole_day", "within_week")])
    for k, scenario in enumerate(("unrestricted whole-day", "regime-preserving", "within-week")):
        ax.scatter([r[k] for r in rows], [y + (k - 1) * 0.18 for y in range(len(rows))], s=28, marker=MARKERS[k], color=PALETTE[k],
                   label=scenario, edgecolors="white", linewidths=0.8, zorder=3)
    ax.set_yticks(range(len(rows)), labels)
    ax.invert_yaxis()
    ax.axvline(0, color="#666666", lw=0.8)
    ax.set_xlabel("Real p99 excess over mean randomized (%)")
    ax.set_title("Round 2: sensitivity to nonstationarity handling", loc="left", fontsize=10)
    ax.legend(fontsize=7.5, frameon=False, loc="lower right")
    save(fig, "figure_round2_nonstationarity.png")

    if profiles:
        fig, ax = plt.subplots(figsize=(6.5, 3.2))
        series = (("overall", lambda m: m["jointly_missing_rate"]), ("busiest 1% offered minutes", lambda m: m["busiest_offered"]["inside_rate"]),
                  ("busiest 1% primary-input minutes", lambda m: m["busiest_primary_it"]["inside_rate"]))
        for k, (name, f) in enumerate(series):
            ax.scatter([100 * f(profiles[w]["missingness"]) for w in WINDOW_ORDER], [y + (k - 1) * 0.18 for y in range(6)], s=28,
                       marker=MARKERS[k], color=PALETTE[k], label=name, edgecolors="white", linewidths=0.8, zorder=3)
        ax.set_yticks(range(6), [w.replace("_", " ") for w in WINDOW_ORDER])
        ax.invert_yaxis()
        ax.set_xlabel("Jointly missing input/output tokens, % of offered requests")
        ax.set_title("Missing-token rate overall and in the busiest minutes", loc="left", fontsize=10)
        ax.legend(fontsize=7.5, frameon=False, loc="lower right")
        save(fig, "figure_missingness.png")
    return names


# ---------------------------------------------------------------------------
# Inventory for the capacity-modeling handoff
# ---------------------------------------------------------------------------


def inventory() -> dict:
    out = {}
    for label, run, _, draws in WINDOWS + (FULL_42D,):
        files = sorted((run / "draws").glob("draw_*/vectors.parquet"))
        real = run / "analysis_200_draws" / "real_minute_vectors.parquet" if label == "R1" else run / "real_vectors.parquet"
        sample = pq.read_table(files[0])
        frame = sample.to_pandas()
        groups = frame.groupby(["experiment", "period"]).size().to_dict()
        minutes = frame[frame.period == "full"].groupby("experiment").minute_start.agg(["min", "max", "count"])
        real_frame = pq.read_table(real).to_pandas()
        out[label] = {"run_directory": str(run.relative_to(REPOSITORY)), "draws_present": len(files), "draws_used": draws,
                      "draw_indices": [int(p.parent.name.split("_")[1]) for p in (files[0], files[-1])],
                      "vector_file_pattern": "draws/draw_<6-digit index>/vectors.parquet",
                      "schema": {f.name: str(f.type) for f in sample.schema},
                      "experiment_period_rows_per_draw": {f"{e}|{p}": int(n) for (e, p), n in groups.items()},
                      "full_grid": {e: {"first_minute": str(r["min"]), "last_minute": str(r["max"]), "minutes": int(r["count"])} for e, r in minutes.iterrows()},
                      "real_vector_file": str(real.relative_to(REPOSITORY)), "real_vector_sha256": sha256(real),
                      "real_experiments": sorted(real_frame.experiment.unique()),
                      "vector_sha256_first_last": {files[0].parent.name: sha256(files[0]), files[-1].parent.name: sha256(files[-1])},
                      "complete_records_checked": sum(1 for p in files if (p.parent / "COMPLETE.json").exists()),
                      "units": "per normalized minute: request_count = included primary-cap requests; it/ot_tokens_sum = included input/output tokens; "
                               "offered_request_count and missing_token_request_count = offered and jointly-missing invocation counts (rounds 2-4 only)"}
        # Verify every vector file against its COMPLETE.json checksum when one is recorded.
        mismatched = 0
        for p in files:
            record = json.loads((p.parent / "COMPLETE.json").read_text())
            if record["files"]["vectors.parquet"]["sha256"] != sha256(p):
                mismatched += 1
        out[label]["vector_checksum_mismatches_vs_complete_records"] = mismatched
    return out



# ---------------------------------------------------------------------------
# Markdown result tables (formatting only; every number comes from the build outputs)
# ---------------------------------------------------------------------------


def result_tables() -> str:
    o = pd.read_csv(OUT / "outcomes_all.csv")
    c = pd.read_csv(OUT / "paired_contrasts_all.csv")
    cross = {w["window"]: w for w in json.loads(CROSS_ROUND.read_text())["windows"]}
    prof = json.loads((OUT / "workload_profiles.json").read_text())
    conv_rows = pd.read_csv(OUT / "convergence_consolidated.csv")
    lines: list[str] = []

    def f(x, d=2):
        return "—" if pd.isna(x) else f"{x:,.{d}f}"

    def g(x):
        return "—" if pd.isna(x) else f"{x:,.0f}"

    def pick(frame, **kw):
        for k, v in kw.items():
            frame = frame[frame[k] == v]
        return None if frame.empty else frame.iloc[0]

    head = ("| Window | Draws | Scenario | Real | Mean randomized | SD | MCSE | P5–P95 | Real − mean | Reduction % of real | Excess % over randomized | Draws ≥ real |\n"
            "|---|---:|---|---:|---:|---:|---:|---|---:|---:|---:|---:|")
    for measure, title, scen in (("input_tokens", "A. Input-token p99", COUNTERFACTUALS + ("whole_day_cap163840",)),
                                 ("output_tokens", "B. Output-token p99", COUNTERFACTUALS + ("whole_day_cap163840",)),
                                 ("request_count", "C. Included-request p99 (primary cap)", COUNTERFACTUALS),
                                 ("offered_request_count", "D. Offered-request p99 (rounds 2-4 only)", COUNTERFACTUALS),
                                 ("missing_token_request_count", "E. Missing-token request-count p99 (rounds 2-4 only)", COUNTERFACTUALS)):
        lines += [f"#### {title}", "", head]
        for w in WINDOW_ORDER:
            for sc in scen:
                r = pick(o, window=w, scenario=sc, measure=measure, statistic="p99")
                if r is None:
                    continue
                lines.append(f"| {w} | {int(r.n_draws)} | {sc} | {g(r.real)} | {f(r.mean_randomized, 1)} | {f(r.sd_randomized, 1)} | {f(r.mcse_mean, 1)} | "
                             f"{g(r.p5_randomized)}–{g(r.p95_randomized)} | {f(r.real_minus_mean_randomized, 1)} | {f(r.reduction_pct_of_real)} | "
                             f"{f(r.excess_pct_over_randomized)} | {int(r.draws_at_or_above_real)}/{int(r.n_draws)} |")
        lines.append("")
    lines += ["#### F. Supporting: maxima (input / output tokens)", "",
              "| Window | Scenario | Input real max | Input red. % | Input exc. % | Input MCSE % of real | ≥ real | Output real max | Output red. % | Output exc. % | Output MCSE % of real | ≥ real |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for w in WINDOW_ORDER + ("R2_42d",):
        for sc in COUNTERFACTUALS + ("regime_whole_day",):
            a, b = pick(o, window=w, scenario=sc, measure="input_tokens", statistic="max"), pick(o, window=w, scenario=sc, measure="output_tokens", statistic="max")
            if a is None:
                continue
            lines.append(f"| {w} | {sc} | {g(a.real)} | {f(a.reduction_pct_of_real)} | {f(a.excess_pct_over_randomized)} | {f(a.mcse_pct_of_real, 3)} | {int(a.draws_at_or_above_real)} | "
                         f"{g(b.real)} | {f(b.reduction_pct_of_real)} | {f(b.excess_pct_over_randomized)} | {f(b.mcse_pct_of_real, 3)} | {int(b.draws_at_or_above_real)} |")
    lines += ["", "#### G. Matched paired p99 contrasts (A − B per draw; % of real primary value; Δ reduction in percentage points)", "",
              "| Window | Contrast | Pairing | Input mean diff | MCSE | % of real | Δ reduction (pp) | Δ excess (pp) | +/− draws | Output % of real | Output Δ reduction (pp) | Output MCSE % of real |",
              "|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|"]
    for w in WINDOW_ORDER + ("R2_42d",):
        for first, second in CONTRASTS:
            sc = f"{first} - {second}"
            a, b = pick(c, window=w, scenario=sc, measure="input_tokens", statistic="p99"), pick(c, window=w, scenario=sc, measure="output_tokens", statistic="p99")
            if a is None:
                continue
            lines.append(f"| {w} | {sc} | {a.pairing} | {f(a.mean_difference, 0)} | {f(a.mcse_difference, 0)} | {f(a.mean_difference_pct_of_real, 3)} | "
                         f"{f(a.reduction_difference_pp, 3)} | {f(a.excess_difference_pp, 3)} | {int(a.draws_positive)}/{int(a.draws_negative)} | "
                         f"{f(b.mean_difference_pct_of_real, 3)} | {f(b.reduction_difference_pp, 3)} | {f(b.mcse_difference_pct_of_real, 3)} |")
    lines += ["", "#### H. Account diversity, activity and whole-day alignment (descriptive; accounts never matched across rounds)", "",
              "| Window | Offered accounts | Primary-included accounts | Eff. offered | Eff. included req. | Eff. input | Eff. output | Top-1 / top-10 input share | "
              "Top-1 / top-10 offered share | Daily active (min–max) | Hourly active mean | Active all 14 days (input share) | Daily input CV | Week 2 / week 1 input | "
              "Whole-day input / output p99 reduction % |",
              "|---|---:|---:|---:|---:|---:|---:|---|---|---|---:|---|---:|---:|---|"]
    for w in WINDOW_ORDER:
        x, a, t = cross[w]["concentration"], prof[w]["activity"], prof[w]["trend"]
        ri = pick(o, window=w, scenario="whole_day", measure="input_tokens", statistic="p99")
        ro = pick(o, window=w, scenario="whole_day", measure="output_tokens", statistic="p99")
        lines.append(f"| {w} | {cross[w]['distinct_offered_accounts']:,} | {x['c131_requests']['accounts_with_positive_total']:,} | {x['offered']['effective_accounts']:.1f} | "
                     f"{x['c131_requests']['effective_accounts']:.1f} | {x['c131_it']['effective_accounts']:.1f} | {x['c131_ot']['effective_accounts']:.1f} | "
                     f"{x['c131_it']['top1_share']:.3f} / {x['c131_it']['top10_share']:.3f} | {x['offered']['top1_share']:.3f} / {x['offered']['top10_share']:.3f} | "
                     f"{a['daily_active_min']:,}–{a['daily_active_max']:,} | {a['hourly_active_mean']:,.0f} | {a['accounts_active_every_day']:,} "
                     f"({a['primary_it_share_accounts_active_every_day']:.3f}) | {t['daily_primary_it_cv']:.3f} | {t['weekly_primary_it'][1] / t['weekly_primary_it'][0]:.3f} | "
                     f"{ri.reduction_pct_of_real:.2f} / {ro.reduction_pct_of_real:.2f} |")
    lines += ["", "#### I. Missing-token measurement (jointly missing it and ot; account-minute derivatives)", "",
              "| Window | Offered | Jointly missing (rate) | it-only / ot-only | Recorded-token requests | Included (primary) | Busiest-1% offered: in / out | "
              "Busiest-1% primary-input: in / out | Busiest-1% recorded-input: in | Overlap offered∩input / offered∩output / input∩output | Missing p99 / offered p99 | "
              "TTFT missing given tokens recorded | Completion time missing (all offered) | Zero-offered minutes |",
              "|---|---:|---|---|---:|---:|---|---|---|---|---|---:|---:|---:|"]
    for w in WINDOW_ORDER + ("R2_42d",):
        m = prof[w]["missingness"]
        rec = m.get("busiest_recorded_it", {}).get("inside_rate")
        ttft = m.get("ttft_missing_rate_given_tokens_recorded")
        comp = m.get("completed_at_missing_rate_overall")
        lines.append(f"| {w} | {m['offered_requests']:,.0f} | {m['jointly_missing']:,.0f} ({100 * m['jointly_missing_rate']:.2f}%) | {m['it_only_missing']:,.0f} / "
                     f"{m['ot_only_missing']:,.0f} | {m['recorded_token_requests']:,.0f} | {m['included_primary_requests']:,.0f} | "
                     f"{100 * m['busiest_offered']['inside_rate']:.1f}% / {100 * m['busiest_offered']['outside_rate']:.2f}% | "
                     f"{100 * m['busiest_primary_it']['inside_rate']:.2f}% / {100 * m['busiest_primary_it']['outside_rate']:.2f}% | "
                     f"{'—' if rec is None else f'{100 * rec:.2f}%'} | {m['busiest_overlap_offered_vs_primary_it']} / {m['busiest_overlap_offered_vs_primary_ot']} / "
                     f"{m['busiest_overlap_primary_it_vs_ot']} (of {m['busiest_set_size']}) | {m['missing_p99']:,.0f} / {m['offered_p99']:,.0f} | "
                     f"{'—' if ttft is None else f'{100 * ttft:.2f}%'} | {'—' if comp is None else f'{100 * comp:.2f}%'} | {m['zero_offered_minutes']} |")
    lines += ["", "#### J. Convergence (unchanged prospective criterion; outcomes met / total per class)", "",
              "| Window | Draws | Input p99 | Output p99 | Included p99 | Offered p99 | Paired p99 contrasts | Max outcomes | Paired max contrasts | Largest p99-class MCSE % of real | Recommended total draws |",
              "|---|---:|---|---|---|---|---|---|---|---:|---:|"]
    classes = ("input_p99", "output_p99", "included_request_p99", "offered_request_p99", "paired_p99_contrast", "max_outcome", "paired_max_contrast")
    for w in ("R2_W1", "R2_W2", "R2_W3", "R2_42d", "R3", "R4"):
        part = conv_rows[conv_rows.window == w]
        cells = []
        for cl in classes:
            sub = part[part["class"] == cl]
            cells.append(f"{int((sub.status == 'met').sum())}/{len(sub)}")
        p99 = part[~part["class"].isin(["max_outcome", "paired_max_contrast"])]
        lines.append(f"| {w} | 100 | {' | '.join(cells)} | {p99.mcse_pct_of_scale.max():.3f} | {int(part.recommended_total_draws.max())} |")
    return "\n".join(lines) + "\n"

# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("workload", "build", "inventory", "tables"):
        sub.add_parser(name)
    args = parser.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    if args.command == "workload":
        _write_json(OUT / "workload_profiles.json", workload())
        return 0
    if args.command == "inventory":
        _write_json(OUT / "vector_inventory.json", inventory())
        return 0
    if args.command == "tables":
        path = OUT / "result_tables.md"
        if path.exists():
            raise SystemExit(f"refusing to overwrite {path}")
        path.write_text(result_tables())
        return 0
    windows = load_all()
    outcomes = outcome_rows(windows)
    contrasts = contrast_rows(windows)
    attenuation = attenuation_rows(outcomes)
    convergence, agreement = convergence_rows(windows)
    cross = json.loads(CROSS_ROUND.read_text())
    profiles_path = OUT / "workload_profiles.json"
    profiles = json.loads(profiles_path.read_text()) if profiles_path.exists() else None
    repro = reproducibility(outcomes, contrasts)
    _write_csv(OUT / "outcomes_all.csv", outcomes)
    _write_csv(OUT / "paired_contrasts_all.csv", contrasts)
    _write_csv(OUT / "round2_attenuation.csv", attenuation)
    _write_csv(OUT / "convergence_consolidated.csv", convergence)
    _write_csv(OUT / "threshold_sensitivity.csv", threshold_rows(windows, contrasts, cross))
    _write_json(OUT / "rule_review.json", rule_review())
    _write_json(OUT / "reproducibility.json", {"analysis_outputs": repro, "convergence_reports": agreement})
    names = figures(OUT, outcomes, cross, attenuation, profiles)
    inputs = [R1_ANALYSIS / "all_draw_statistics.parquet", R1_ANALYSIS / "summary_by_experiment.csv", R1_ANALYSIS / "real_minute_vectors.parquet",
              R2_ANALYSIS / "summary_by_experiment.csv", R2_ANALYSIS / "paired_contrasts.csv", R2_ANALYSIS / "convergence.json",
              GD_ANALYSIS / "summary_by_experiment.csv", GD_ANALYSIS / "paired_contrasts.csv", GD_ANALYSIS / "convergence.json", CROSS_ROUND]
    inputs += [run / "RUN_COMPLETE.json" for _, run, _, _ in WINDOWS + (FULL_42D,)]
    produced = sorted(p for p in OUT.iterdir() if p.is_file() and p.name != "synthesis_manifest.json")
    _write_json(OUT / "synthesis_manifest.json", {"inputs": {str(p.relative_to(REPOSITORY)): sha256(p) for p in inputs},
                                                  "outputs": {p.name: sha256(p) for p in produced}, "figures": names,
                                                  "script_sha256": sha256(Path(__file__)), "module_sha256": sha256(REPOSITORY / "src/empirical_synthesis.py")})
    print(json.dumps({"reproduced": repro["reproduced"], "summary_max_rel": repro["summary_max_relative_difference"],
                      "paired_max_rel": repro["paired_max_relative_difference"], "convergence_status_mismatches": agreement["status_mismatches"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
