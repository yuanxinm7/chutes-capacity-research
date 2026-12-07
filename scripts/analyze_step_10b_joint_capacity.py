"""Step 10B: relative joint-workload capacity from the existing validated joint minute vectors (no new draws).

Reads only completed, previously validated artifacts (read-only):
  * real joint minute vectors and saved randomized draw vectors of every completed research run
    (R1 step_3 run, R2 B3 runs, Gate D runs) and the Step 9 temporal-scale runs (within-hour/within-day;
    random-minute compatibility replicas are excluded);
  * the saved per-draw statistics (only to cross-check the marginal p99 recomputation);
  * the saved Step 10A latency count tables (for the missing-TTFT-by-demand-band table).
Each vector file's sha256 is checked against its draw COMPLETE.json before use.

For every workload vector separately (real, and every draw of every experiment): W_t = (1 - c) I_t + r O_t
minute by minute for the six approved (c, r) points, then the exact strict-exceedance order statistics for
0.1 %, 1 % and 5 %.  Marginal input-only / output-only statistics are computed from the same vectors for the
marginal-versus-joint comparison only.  No integer rounding.

Outputs (Git-excluded): outputs/step_10b_joint_capacity/
  per_draw.parquet, real.parquet, outcomes.csv, contrasts.csv, convergence.csv, robustness.csv,
  marginal_vs_joint.csv, latency_bands.csv, tables.md, manifest.json

Usage: .venv/bin/python scripts/analyze_step_10b_joint_capacity.py
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
import sys
import time

import numpy as np
import pandas as pd
import psutil
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import b3_convergence as conv  # noqa: E402
from src import joint_capacity as jc  # noqa: E402
from src import machine_state  # noqa: E402
from src.checkpointed_rotation import sha256_file  # noqa: E402
from src.rotation_analysis import documented_convergence, order_statistic_quantile  # noqa: E402

OUT = ROOT / "outputs" / "step_10b_joint_capacity"
RSS_REVIEW, RSS_STOP = 4 * 2**30, 6 * 2**30
COLS = ["experiment", "period", "minute_start", "it_tokens_sum", "ot_tokens_sum"]
EXCLUDED = {"random_minute_replica"}  # compatibility replicas: validation only, never research evidence
MAIN = ("whole_day", "within_day_circular", "within_hour_circular", "random_minute")
LABEL = {"whole_day": "whole-day", "within_day_circular": "within-day", "within_hour_circular": "within-hour",
         "random_minute": "random-minute", "within_week": "within-week", "top10_fixed": "top-10 fixed",
         "regime_whole_day": "regime-preserving whole-day", "dominant_fixed_whole_day": "dominant-fixed whole-day",
         "dominant_fixed_regime_whole_day": "dominant-fixed regime whole-day",
         "whole_day_cap163840": "whole-day, 163,840 cap", "regime_whole_day_cap163840": "regime whole-day, 163,840 cap"}
WINDOW_ORDER = ("R1", "R2_W1", "R2_W2", "R2_W3", "R3", "R4", "R2_42d")


@dataclass(frozen=True)
class Window:
    name: str
    saved: Path
    real: Path
    saved_draws: int
    step9: Path | None


def windows() -> dict[str, Window]:
    s3 = ROOT / "outputs/step_3_runs/full_100_seed42_20261206"
    b3 = ROOT / "outputs/step_5_round2_b3"
    gd = ROOT / "outputs/step_6_gate_d/randomization"
    s9 = ROOT / "outputs/step_9_temporal_scale/runs"
    return {
        "R1": Window("R1", s3, s3 / "analysis_200_draws/real_minute_vectors.parquet", 200, s9 / "r1_seed42"),
        "R2_W1": Window("R2_W1", b3 / "w1_research_20261206", b3 / "w1_research_20261206/real_vectors.parquet", 100, s9 / "r2_w1_seed5201"),
        "R2_W2": Window("R2_W2", b3 / "w2_research_20261206", b3 / "w2_research_20261206/real_vectors.parquet", 100, s9 / "r2_w2_seed5202"),
        "R2_W3": Window("R2_W3", b3 / "w3_research_20261206", b3 / "w3_research_20261206/real_vectors.parquet", 100, s9 / "r2_w3_seed5203"),
        "R3": Window("R3", gd / "r3_seed5301", gd / "r3_seed5301/real_vectors.parquet", 100, s9 / "r3_seed5301"),
        "R4": Window("R4", gd / "r4_seed5401", gd / "r4_seed5401/real_vectors.parquet", 100, s9 / "r4_seed5401"),
        "R2_42d": Window("R2_42d", b3 / "full_42d_research_20261206", b3 / "full_42d_research_20261206/real_vectors.parquet", 100, None),
    }


# (A, B, pairing): per-draw A - B on the same draw index; pairings as recorded in Steps 7 and 9
CONTRASTS = (
    ("within_hour_circular", "within_day_circular", "coupled"),
    ("within_day_circular", "random_minute", "coupled"),
    ("within_hour_circular", "random_minute", "coupled"),
    ("within_day_circular", "whole_day", "index-paired"),
    ("within_hour_circular", "whole_day", "index-paired"),
    ("within_day_circular", "within_week", "index-paired"),
    ("random_minute", "whole_day", "coupled"),
    ("top10_fixed", "whole_day", "matched"),
    ("within_week", "whole_day", "index-paired"),
    ("regime_whole_day", "whole_day", "index-paired"),
    ("within_week", "regime_whole_day", "index-paired"),
    ("dominant_fixed_whole_day", "whole_day", "matched"),
    ("dominant_fixed_regime_whole_day", "regime_whole_day", "matched"),
    ("whole_day_cap163840", "whole_day", "matched"),
    ("regime_whole_day_cap163840", "regime_whole_day", "matched"),
)


def gate() -> None:
    state, failed = machine_state.check(machine_state.MachineGate(
        min_available_bytes=int(2.5 * 2**30), min_free_disk_bytes=10 * 10**9, disk_path=str(ROOT),
        duplicate_patterns=["analyze_step_10b_joint_capacity"], require_ac_power=True))
    if failed:
        raise SystemExit(f"machine gate failed: {failed} {state}")


def rss_check(where: str) -> None:
    rss = psutil.Process().memory_info().rss
    if rss >= RSS_STOP:
        raise SystemExit(f"RSS hard stop at {where}: {rss / 2**30:.2f} GiB")
    if rss >= RSS_REVIEW:
        print(f"RSS review threshold reached at {where}: {rss / 2**30:.2f} GiB", flush=True)


def full_vectors(path: Path) -> dict[str, pd.DataFrame]:
    t = pq.read_table(path, columns=COLS, filters=[("period", "=", "full")]).to_pandas()
    return {e: g.sort_values("minute_start").reset_index(drop=True) for e, g in t.groupby("experiment", sort=False)}


def verified_draw(run: Path, d: int) -> tuple[Path, Path]:
    directory = run / "draws" / f"draw_{d:06d}"
    record = json.loads((directory / "COMPLETE.json").read_text())
    vec, stats = directory / "vectors.parquet", directory / "statistics.parquet"
    if record["draw_index"] != d or sha256_file(vec) != record["files"]["vectors.parquet"]["sha256"]:
        raise RuntimeError(f"checksum mismatch for {vec}")
    return vec, stats


def process_window(w: Window) -> tuple[list[dict], list[dict], dict]:
    real_vec = full_vectors(w.real)
    grid = real_vec["real"].minute_start.to_numpy()
    n = len(grid)
    reals = []
    for exp, frame in real_vec.items():
        if not np.array_equal(frame.minute_start.to_numpy(), grid):
            raise RuntimeError(f"{w.name} {exp}: real grid mismatch")
        for (combo, target), value in jc.capacities(frame.it_tokens_sum.to_numpy(), frame.ot_tokens_sum.to_numpy()).items():
            reals.append({"window": w.name, "real_experiment": exp, "combo": combo, "target": target, "minutes": n, "value": value})
    check = {"minutes": n, "vector_files_verified": 0, "marginal_p99_crosschecks": 0, "marginal_p99_mismatches": 0}
    if w.step9 is not None:  # the Step 9 run's own real vector must be the same joint vector
        s9_real = full_vectors(w.step9 / "real_vectors.parquet")["real"]
        if not (np.array_equal(s9_real.it_tokens_sum, real_vec["real"].it_tokens_sum)
                and np.array_equal(s9_real.ot_tokens_sum, real_vec["real"].ot_tokens_sum)):
            raise RuntimeError(f"{w.name}: Step 9 real vector differs from the saved real vector")
        check["step9_real_vector_identical"] = True
    rows = []
    sources = [("saved", w.saved, w.saved_draws)] + ([("step9", w.step9, 100)] if w.step9 is not None else [])
    for source, run, draws in sources:
        for d in range(draws):
            vec_path, stats_path = verified_draw(run, d)
            check["vector_files_verified"] += 1
            stats = pq.read_table(stats_path, columns=["experiment", "period", "input_tokens_p99", "output_tokens_p99"]).to_pandas()
            stats = stats[stats.period == "full"].set_index("experiment")
            for exp, frame in full_vectors(vec_path).items():
                if exp in EXCLUDED:
                    continue
                if not np.array_equal(frame.minute_start.to_numpy(), grid):
                    raise RuntimeError(f"{w.name} {exp} draw {d}: minute grid mismatch")
                caps = jc.capacities(frame.it_tokens_sum.to_numpy(), frame.ot_tokens_sum.to_numpy())
                check["marginal_p99_crosschecks"] += 2
                check["marginal_p99_mismatches"] += int(caps[("input_only", "1%")] != float(stats.loc[exp, "input_tokens_p99"]))
                check["marginal_p99_mismatches"] += int(caps[("output_only", "1%")] != float(stats.loc[exp, "output_tokens_p99"]))
                for (combo, target), value in caps.items():
                    rows.append({"window": w.name, "source": source, "experiment": exp, "draw_index": d,
                                 "combo": combo, "target": target, "value": value})
        rss_check(f"{w.name}/{source}")
    if check["marginal_p99_mismatches"]:
        raise RuntimeError(f"{w.name}: marginal p99 recomputation differs from saved statistics: {check}")
    return rows, reals, check


# ----------------------------------------------------------------------------- summaries


def describe(values: np.ndarray, real: float) -> dict:
    v = values.astype(np.float64)
    mean = conv.mean(v.tolist())
    sd = float(np.std(v, ddof=1))
    se = sd / math.sqrt(v.size)
    return {"n_draws": int(v.size), "real": real, "mean_randomized": mean, "sd_randomized": sd, "mcse": se,
            "mcse_pct_of_real": 100.0 * se / abs(real) if real else math.nan,
            "p5": order_statistic_quantile(v.tolist(), 0.05), "p50": order_statistic_quantile(v.tolist(), 0.5),
            "p95": order_statistic_quantile(v.tolist(), 0.95), "min": float(v.min()), "max": float(v.max()),
            "real_minus_mean": real - mean, "reduction_pct_of_real": jc.reduction_pct_of_real(real, mean),
            "real_excess_pct_over_randomized": jc.excess_pct_over_randomized(real, mean),
            "frac_draws_ge_real": float(np.mean(v >= real))}


def convergence_fields(values: np.ndarray, scale: float, basis: str) -> dict:
    if basis == "draws_0_199":  # R1 original 200 draws: round-1 documented rule, reported descriptively
        dc = documented_convergence(values.tolist(), 175, 200)
        se = float(np.std(values, ddof=1) / math.sqrt(values.size))
        return {"criterion": "round1_documented_175_200 (descriptive)", "stability_met": dc["mean_criterion_met"],
                "precision_met": 100.0 * se / abs(scale) <= 0.2 if scale else False,
                "status": "met" if dc["documented_rule_met"] else "not_met", "recommended_draws": None}
    ev = conv.evaluate(values.tolist(), scale)
    return {"criterion": "B3 (|mean100-mean75|<=1% real; MCSE<=0.2% real)", "stability_met": ev.stability_met,
            "precision_met": ev.precision_met, "status": ev.status, "stability_change": ev.stability_change,
            "recommended_draws": conv.required_draws(ev)}


def summarize(per_draw: pd.DataFrame, real: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    rk = real.set_index(["window", "real_experiment", "combo", "target"]).value
    outcomes, contrasts = [], []
    for (window, combo, target), part in per_draw.groupby(["window", "combo", "target"], sort=False):
        primary_real = float(rk[(window, "real", combo, target)])
        bases = [("draws_0_99", 100)] + ([("draws_0_199", 200)] if window == "R1" else [])
        series = {e: g.sort_values("draw_index") for e, g in part.groupby("experiment")}
        for basis, nd in bases:
            vals = {}
            for exp, g in series.items():
                g = g[g.draw_index < nd]
                if len(g) != nd:
                    continue  # Step 9 experiments have 100 draws only
                assert g.draw_index.tolist() == list(range(nd))
                vals[exp] = g.value.to_numpy()
                r = float(rk[(window, "real_cap163840", combo, target)]) if exp.endswith("_cap163840") else primary_real
                outcomes.append({"window": window, "basis": basis, "experiment": exp, "combo": combo, "target": target,
                                 **describe(vals[exp], r), **convergence_fields(vals[exp], r, basis)})
            for a, b, pairing in CONTRASTS:
                if a not in vals or b not in vals:
                    continue
                diff = vals[a] - vals[b]
                se = float(np.std(diff, ddof=1) / math.sqrt(diff.size))
                contrasts.append({"window": window, "basis": basis, "a": a, "b": b, "pairing": pairing, "combo": combo, "target": target,
                                  "real_scale": primary_real, "mean_a": float(vals[a].mean()), "mean_b": float(vals[b].mean()),
                                  "mean_diff_a_minus_b": float(diff.mean()), "diff_pct_of_real": 100.0 * float(diff.mean()) / primary_real,
                                  "reduction_difference_pp": -100.0 * float(diff.mean()) / primary_real,
                                  "sd_diff": float(np.std(diff, ddof=1)), "mcse_paired": se, "mcse_pct_of_real": 100.0 * se / primary_real,
                                  "p5_diff": order_statistic_quantile(diff.tolist(), 0.05), "p95_diff": order_statistic_quantile(diff.tolist(), 0.95),
                                  "draws_negative": int((diff < 0).sum()), "draws_zero": int((diff == 0).sum()), "draws_positive": int((diff > 0).sum()),
                                  **convergence_fields(diff, primary_real, basis)})
    return pd.DataFrame(outcomes), pd.DataFrame(contrasts)


def robustness(outcomes: pd.DataFrame) -> pd.DataFrame:
    rows = []
    o = outcomes[outcomes.basis == "draws_0_99"]
    for (window, exp, target), g in o.groupby(["window", "experiment", "target"]):
        joint = g[g.combo.str.startswith("c")]
        mi = g[g.combo == "input_only"].reduction_pct_of_real.iloc[0]
        mo = g[g.combo == "output_only"].reduction_pct_of_real.iloc[0]
        red = joint.reduction_pct_of_real
        rows.append({"window": window, "experiment": exp, "target": target, "joint_min_reduction_pct": red.min(),
                     "joint_max_reduction_pct": red.max(), "joint_range_pp": red.max() - red.min(),
                     "joint_sign": "mixed" if (red.min() < 0 < red.max()) else ("negative" if red.max() < 0 else "non-negative"),
                     "marginal_input_reduction_pct": mi, "marginal_output_reduction_pct": mo,
                     "joint_within_marginal_bracket": bool(min(mi, mo) - 1e-9 <= red.min() and red.max() <= max(mi, mo) + 1e-9),
                     "combos_not_met": int((joint.status != "met").sum())})
    return pd.DataFrame(rows)


def latency_bands() -> pd.DataFrame:
    rows = []
    base = ROOT / "outputs/step_10a_latency"
    for wname in ("R1", "R3", "R4", "R2_W1", "R2_W2", "R2_W3"):
        files = sorted(p for p in (base / wname).glob("*.parquet") if p.name != "bands.parquet")
        t = pd.concat([pq.read_table(f).to_pandas() for f in files])
        for set_name, band_col, ranking in (("availability", "band_in", "input-ranked (primary)"),
                                            ("availability_band_out", "band_out", "output-ranked (secondary)")):
            a = t[(t["set"] == set_name) & (t.cls == "stream")]
            for band in ("high", "ordinary", "low"):
                b = a[a[band_col] == band]
                for pop_label, sel in (("all streaming", b), ("streaming, recorded tokens (primary)", b[b["pop"] == "included"]),
                                       ("streaming, missing tokens", b[b["pop"] == "missing_it_or_ot"])):
                    total = int(sel.n.sum())
                    missing = int(sel[sel.ttft_st == "missing"].n.sum())
                    rows.append({"window": wname, "ranking": ranking, "band": band, "population": pop_label,
                                 "streaming_rows": total, "ttft_missing": missing,
                                 "ttft_missing_pct": 100.0 * missing / total if total else math.nan})
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------- tables


def f(x, d=1):
    return "n/a" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x:,.{d}f}"


def tables(outcomes, contrasts, rob, mvj, lat, checks) -> str:
    out = ["# Step 10B joint-workload capacity tables", ""]
    o = outcomes[outcomes.basis == "draws_0_99"]
    out += ["## Real joint capacity (index tokens/min) and reduction relative to real (%), 1% criterion, draws 0-99", ""]
    combos = [jc.combo_label(c, r) for c, r in jc.GRID]
    for window in WINDOW_ORDER:
        exps = [e for e in MAIN if e in set(o[o.window == window].experiment)] + \
               sorted(set(o[o.window == window].experiment) - set(MAIN))
        out += [f"### {window}", "", "| Experiment | " + " | ".join(f"{c} (eff. {jc.effective_weight(*p):g})" for c, p in zip(combos, jc.GRID)) +
                " | input-only | output-only |", "|---|" + "---:|" * (len(combos) + 2)]
        for exp in exps:
            cells = []
            for combo in combos + ["input_only", "output_only"]:
                r = o[(o.window == window) & (o.experiment == exp) & (o.combo == combo) & (o.target == "1%")]
                if r.empty:
                    cells.append("")
                    continue
                r = r.iloc[0]
                flag = "" if r.status == "met" else "†"
                cells.append(f"{f(r.reduction_pct_of_real, 2)} ({f(r.mcse_pct_of_real, 3)}){flag}")
            out.append(f"| {LABEL.get(exp, exp)} | " + " | ".join(cells) + " |")
        reals = o[(o.window == window) & (o.experiment == "whole_day") & (o.target == "1%")].set_index("combo").real
        out += ["", "Real 1% capacity: " + "; ".join(f"{c} {f(reals.get(c), 0)}" for c in combos + ["input_only", "output_only"]), ""]
    out += ["Cells: reduction % of real (MCSE as % of real). † = prospective stability/precision criterion not met.", ""]
    out += ["## All exceedance targets, main counterfactuals, c0_r10 and range across the six combos", "",
            "| Window | Experiment | Target | Real | Mean randomized | Real − mean | Reduction % | Excess % | p5–p95 reduction % | MCSE % real | Status | Range of reduction across 6 combos |",
            "|---|---|---|---:|---:|---:|---:|---:|---|---:|---|---|"]
    for window in WINDOW_ORDER:
        for exp in MAIN:
            for target in ("0.1%", "1%", "5%"):
                r = o[(o.window == window) & (o.experiment == exp) & (o.combo == "c0_r10") & (o.target == target)]
                if r.empty:
                    continue
                r = r.iloc[0]
                rr = rob[(rob.window == window) & (rob.experiment == exp) & (rob.target == target)].iloc[0]
                lo, hi = 100 * (r.real - r.p95) / r.real, 100 * (r.real - r.p5) / r.real
                out.append(f"| {window} | {LABEL[exp]} | {target} | {f(r.real, 0)} | {f(r.mean_randomized, 0)} | {f(r.real_minus_mean, 0)} | "
                           f"{f(r.reduction_pct_of_real, 2)} | {f(r.real_excess_pct_over_randomized, 2)} | {f(lo, 2)} – {f(hi, 2)} | "
                           f"{f(r.mcse_pct_of_real, 3)} | {r.status} | {f(rr.joint_min_reduction_pct, 2)} – {f(rr.joint_max_reduction_pct, 2)} |")
    out += ["", "## Paired contrasts (reduction difference A − B in pp of real; MCSE pp), c0_r10, draws 0-99", "",
            "| Window | A − B | Pairing | 0.1% | 1% | 5% | 1% range across combos |", "|---|---|---|---:|---:|---:|---|"]
    c = contrasts[contrasts.basis == "draws_0_99"]
    for window in WINDOW_ORDER:
        for (a, b, pairing) in CONTRASTS:
            sel = c[(c.window == window) & (c.a == a) & (c.b == b)]
            if sel.empty:
                continue
            cells = []
            for target in ("0.1%", "1%", "5%"):
                r = sel[(sel.combo == "c0_r10") & (sel.target == target)].iloc[0]
                cells.append(f"{f(r.reduction_difference_pp, 2)} ({f(r.mcse_pct_of_real, 3)}){'' if r.status == 'met' else '†'}")
            j = sel[(sel.target == "1%") & sel.combo.str.startswith("c")].reduction_difference_pp
            out.append(f"| {window} | {LABEL.get(a, a)} − {LABEL.get(b, b)} | {pairing} | " + " | ".join(cells) +
                       f" | {f(j.min(), 2)} – {f(j.max(), 2)} |")
    out += ["", "## R1 original 200-draw estimates (1%, reduction % of real; MCSE % real)", "",
            "| Experiment | " + " | ".join(combos) + " | input-only | output-only |", "|---|" + "---:|" * (len(combos) + 2)]
    r1 = outcomes[(outcomes.window == "R1") & (outcomes.basis == "draws_0_199") & (outcomes.target == "1%")]
    for exp in ("whole_day", "random_minute", "within_week", "top10_fixed"):
        cells = []
        for combo in combos + ["input_only", "output_only"]:
            r = r1[(r1.experiment == exp) & (r1.combo == combo)].iloc[0]
            cells.append(f"{f(r.reduction_pct_of_real, 2)} ({f(r.mcse_pct_of_real, 3)})")
        out.append(f"| {LABEL[exp]} | " + " | ".join(cells) + " |")
    out += ["", "## Convergence summary (draws 0-99, B3 criterion; joint combos only)", "",
            "| Target | Outcomes met / evaluated | Contrasts met / evaluated |", "|---|---:|---:|"]
    oj, cj = o[o.combo.str.startswith("c")], c[c.combo.str.startswith("c")]
    for target in ("0.1%", "1%", "5%"):
        a, b = oj[oj.target == target], cj[cj.target == target]
        out.append(f"| {target} | {(a.status == 'met').sum()} / {len(a)} | {(b.status == 'met').sum()} / {len(b)} |")
    out += ["", "## Missing TTFT among streaming rows by demand band (saved Step 10A count tables)", "",
            "| Window | Ranking | Band | All streaming: missing / rows (%) | Recorded-token streaming | Missing-token streaming |", "|---|---|---|---|---|---|"]
    for (window, ranking, band), g in lat.groupby(["window", "ranking", "band"], sort=False):
        cells = [f"{r.ttft_missing:,} / {r.streaming_rows:,} ({f(r.ttft_missing_pct, 2)})" for r in g.itertuples()]
        out.append(f"| {window} | {ranking} | {band} | " + " | ".join(cells) + " |")
    out += ["", "## Checks", "", "```", json.dumps(checks, indent=1), "```", ""]
    return "\n".join(out)


def main() -> int:
    gate()
    OUT.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    rows, reals, checks = [], [], {}
    for name, w in windows().items():
        r, re, ch = process_window(w)
        rows += r
        reals += re
        checks[name] = ch
        print(f"{name}: {ch['vector_files_verified']} draw files verified, {len(r):,} capacity rows, "
              f"{ch['marginal_p99_crosschecks']} marginal cross-checks exact, {time.monotonic() - t0:.0f} s", flush=True)
    per_draw, real = pd.DataFrame(rows), pd.DataFrame(reals)
    per_draw.to_parquet(OUT / "per_draw.parquet", index=False)
    real.to_parquet(OUT / "real.parquet", index=False)
    outcomes, contrasts = summarize(per_draw, real)
    rob = robustness(outcomes)
    mvj = rob[["window", "experiment", "target", "marginal_input_reduction_pct", "marginal_output_reduction_pct",
               "joint_min_reduction_pct", "joint_max_reduction_pct", "joint_within_marginal_bracket"]]
    lat = latency_bands()
    outcomes.to_csv(OUT / "outcomes.csv", index=False)
    contrasts.to_csv(OUT / "contrasts.csv", index=False)
    conv_cols = ["window", "basis", "combo", "target", "status", "stability_met", "precision_met", "recommended_draws"]
    pd.concat([outcomes.assign(kind="outcome", name=outcomes.experiment)[["kind", "name"] + conv_cols],
               contrasts.assign(kind="contrast_" + contrasts.pairing, name=contrasts.a + " - " + contrasts.b)[["kind", "name"] + conv_cols]]
              ).to_csv(OUT / "convergence.csv", index=False)
    rob.to_csv(OUT / "robustness.csv", index=False)
    mvj.to_csv(OUT / "marginal_vs_joint.csv", index=False)
    lat.to_csv(OUT / "latency_bands.csv", index=False)
    (OUT / "tables.md").write_text(tables(outcomes, contrasts, rob, mvj, lat, checks))
    manifest = {"elapsed_seconds": time.monotonic() - t0, "checks": checks,
                "peak_rss_bytes": psutil.Process().memory_info().rss,
                "implementation_sha256": {p: sha256_file(ROOT / p) for p in ("src/joint_capacity.py", "scripts/analyze_step_10b_joint_capacity.py")},
                "outputs_sha256": {p.name: sha256_file(p) for p in sorted(OUT.glob("*")) if p.is_file() and p.name != "manifest.json"}}
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=1, default=str))
    print(f"done in {manifest['elapsed_seconds']:.0f} s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
