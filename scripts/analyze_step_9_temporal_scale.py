"""Analyze the completed, independently validated Step 9 temporal-scale runs (no new Monte Carlo draws).

Reads, per window: the Step 9 run (within_hour_circular, within_day_circular, random_minute_replica; draws 0-99),
the previously completed saved run of the same window (whole_day, within_week, random_minute, top10_fixed; draws
0-99 used for matched comparisons; R1's full 200-draw estimates are reported separately), and the window's
sparse derivative files (only for the exact analytic expected-variance identities).

Outputs (Git-excluded) under outputs/step_9_temporal_scale/analysis/:
  summary.csv            per window x experiment x period x measure x statistic (p99, max)
  contrasts.csv          paired contrasts with their pairing construction and MCSE
  convergence.csv        prospective criterion (src/b3_convergence.py, unchanged) for full-window p99/max outcomes and contrasts
  variance_check.csv     exact real variance, analytic expected variance and empirical mean randomized variance
  r1_saved_200_draws.csv the accepted original R1 estimates (200 draws), kept separately
  tables.md              markdown tables used in research_notes.md
  fig_step9_p99_reduction.png, fig_step9_contrasts.png
  analysis_manifest.json input checksums and output checksums

Usage: .venv/bin/python scripts/analyze_step_9_temporal_scale.py [--skip-variance]
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

from src import b3_convergence as conv  # noqa: E402
from src import temporal_scale_rotation as ts  # noqa: E402
from src.checkpointed_rotation import STATISTICS_FILE, VECTOR_FILE, RunPaths, sha256_file  # noqa: E402


def _launcher():
    spec = importlib.util.spec_from_file_location("step9_launcher", REPOSITORY / "scripts" / "run_step_9_temporal_scale.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["step9_launcher"] = module
    spec.loader.exec_module(module)
    return module


L = _launcher()
OUT = L.ROOT / "analysis"
DRAWS = 100
N = 20160
P99_RANK = -(-99 * N // 100)  # 19959 (1-indexed)
WINDOW_LABEL = {"r1": "R1", "r2_w1": "R2 W1", "r2_w2": "R2 W2", "r2_w3": "R2 W3", "r3": "R3", "r4": "R4"}
EXPERIMENTS = ("whole_day", "within_week", "random_minute", "within_day_circular", "within_hour_circular", "top10_fixed")
LABEL = {"whole_day": "whole-day", "within_week": "within-week", "random_minute": "random-minute", "within_day_circular": "within-day",
         "within_hour_circular": "within-hour", "top10_fixed": "top-10 fixed (context)", "random_minute_replica": "random-minute replica"}
NEW = ("within_hour_circular", "within_day_circular")
MEASURES = {"input": "input_tokens", "output": "output_tokens", "requests": "request_count", "offered": "offered_request_count",
            "missing": "missing_token_request_count"}
VECTOR_COLUMN = {"input": "it_tokens_sum", "output": "ot_tokens_sum", "requests": "request_count", "offered": "offered_request_count",
                 "missing": "missing_token_request_count"}
SOURCE_COLUMN = {"input": ("primary", "it_tokens_sum"), "output": ("primary", "ot_tokens_sum"), "requests": ("primary", "request_count"),
                 "offered": ("offered", "offered_request_count"), "missing": ("offered", "jointly_missing_it_ot_requests")}
# (A, B, pairing): A minus B on the same draw index
CONTRASTS = (
    ("within_hour_circular", "within_day_circular", "coupled",
     "common random numbers: b_a = o_a mod 60 where o_a is the within-day offset of the same account in the same draw"),
    ("within_day_circular", "random_minute", "coupled",
     "common random numbers: the saved random-minute offset is whole_day_a + o_a with the same o_a (saved draws 0-99)"),
    ("within_hour_circular", "random_minute", "coupled", "common random numbers through o_a (saved draws 0-99)"),
    ("within_day_circular", "whole_day", "index_paired",
     "same draw index only: whole-day uses the independent 'whole_day' stream; no shared random numbers"),
    ("within_hour_circular", "whole_day", "index_paired", "same draw index only; no shared random numbers"),
    ("within_day_circular", "within_week", "index_paired",
     "same draw index only: within-week uses the independent 'first_half'/'second_half' streams"),
    ("random_minute", "whole_day", "coupled_saved",
     "existing saved contrast: random-minute shares the whole-day offset (saved draws 0-99)"),
)


def stats_frame(directory: Path, draws: int) -> pd.DataFrame:
    paths = RunPaths(directory)
    return pd.concat([pq.read_table(paths.draw_directory(d) / STATISTICS_FILE).to_pandas() for d in range(draws)], ignore_index=True)


def availability(window: str, experiment: str, measure: str) -> str:
    if measure in ("input", "output", "requests"):
        return "original_saved" if experiment not in NEW else "new_step9"
    if window == "r1":
        return "newly_recovered" if experiment in NEW else "unavailable"
    return "original_saved" if experiment not in NEW else "new_step9"


def describe(values: np.ndarray, real: float) -> dict:
    mean = conv.mean(values.tolist())
    sd = float(np.std(values, ddof=1))
    return {"real": real, "mean": mean, "abs_diff_mean_minus_real": mean - real,
            "reduction_pct_of_real": 100.0 * (real - mean) / real if real else math.nan,
            "real_excess_pct_over_mean": 100.0 * (real - mean) / mean if mean else math.nan,
            "sd": sd, "mcse": conv.mcse(values.tolist()), "p5": float(np.quantile(values, 0.05)), "p95": float(np.quantile(values, 0.95)),
            "frac_draws_ge_real": float(np.mean(values >= real)), "min": float(values.min()), "max_draw": float(values.max()), "draws": len(values)}


def load(window: str):
    w = L.WINDOWS[window]
    new = stats_frame(L.run_dir(window), DRAWS)
    saved = stats_frame(w.saved.path, DRAWS)
    identity = json.loads((L.run_dir(window) / "run_identity.json").read_text())
    real = {r["period"]: r for r in identity["real_statistics"]}
    return new, saved, real, identity


def frame_for(new, saved, experiment):
    if experiment in NEW or experiment == "random_minute_replica":
        return new[new.experiment == experiment]
    return saved[saved.experiment == experiment]


def summaries(window, new, saved, real):
    rows, conv_rows = [], []
    for experiment in EXPERIMENTS + ("random_minute_replica",):
        part = frame_for(new, saved, experiment)
        for period in sorted(part.period.unique(), key=lambda p: ("full", "first_half", "second_half").index(p) if p in ("full", "first_half", "second_half") else 9):
            pp = part[part.period == period].sort_values("draw_index")
            assert pp.draw_index.tolist() == list(range(DRAWS)), (window, experiment, period)
            for measure, prefix in MEASURES.items():
                source = availability(window, experiment, measure)
                for stat in ("p99", "max"):
                    column = f"{prefix}_{stat}"
                    if source == "unavailable" or column not in pp or pp[column].isna().any():
                        if period == "full" and stat == "p99":
                            rows.append({"window": window, "experiment": experiment, "period": period, "measure": measure, "statistic": stat,
                                         "field_source": "unavailable"})
                        continue
                    values = pp[column].to_numpy(np.float64)
                    r = float(real[period][column])
                    row = {"window": window, "experiment": experiment, "period": period, "measure": measure, "statistic": stat,
                           "field_source": source, **describe(values, r)}
                    if period == "full":
                        evaluation = conv.evaluate(values.tolist(), r)
                        row["convergence"] = evaluation.status
                        row["recommended_draws_if_not_met"] = conv.required_draws(evaluation)
                        conv_rows.append({"window": window, "outcome": f"{experiment}:{column}", "kind": "outcome",
                                          **{k: v for k, v in evaluation.as_dict().items() if k != "checkpoints"},
                                          **{f"mean_at_{n}": c["mean"] for n, c in evaluation.as_dict()["checkpoints"].items()},
                                          **{f"mcse_at_{n}": c["mcse"] for n, c in evaluation.as_dict()["checkpoints"].items()},
                                          "recommended_draws": conv.required_draws(evaluation)})
                    rows.append(row)
    return rows, conv_rows


def contrasts(window, new, saved, real):
    rows, conv_rows = [], []
    for a, b, pairing, construction in CONTRASTS:
        fa = frame_for(new, saved, a)
        fb = frame_for(new, saved, b)
        fa = fa[fa.period == "full"].sort_values("draw_index")
        fb = fb[fb.period == "full"].sort_values("draw_index")
        for measure, prefix in MEASURES.items():
            if "unavailable" in (availability(window, a, measure), availability(window, b, measure)):
                continue
            for stat in ("p99", "max"):
                column = f"{prefix}_{stat}"
                va, vb = fa[column].to_numpy(np.float64), fb[column].to_numpy(np.float64)
                diff = va - vb
                r = float(real["full"][column])
                mcse_a, mcse_b = conv.mcse(va.tolist()), conv.mcse(vb.tolist())
                evaluation = conv.evaluate(diff.tolist(), r)
                rows.append({"window": window, "a": a, "b": b, "pairing": pairing, "construction": construction, "measure": measure,
                             "statistic": stat, "real": r, "mean_a": float(va.mean()), "mean_b": float(vb.mean()),
                             "mean_diff_a_minus_b": conv.mean(diff.tolist()), "diff_pp_of_real": 100.0 * conv.mean(diff.tolist()) / r,
                             "sd_diff": float(np.std(diff, ddof=1)), "mcse_paired": conv.mcse(diff.tolist()),
                             "mcse_if_independent": math.sqrt(mcse_a ** 2 + mcse_b ** 2),
                             "corr_a_b": float(np.corrcoef(va, vb)[0, 1]) if va.std() and vb.std() else math.nan,
                             "p5_diff": float(np.quantile(diff, 0.05)), "p95_diff": float(np.quantile(diff, 0.95)),
                             "frac_a_lt_b": float(np.mean(diff < 0)), "convergence": evaluation.status})
                conv_rows.append({"window": window, "outcome": f"{a}-{b}:{column}", "kind": f"contrast_{pairing}",
                                  **{k: v for k, v in evaluation.as_dict().items() if k != "checkpoints"},
                                  **{f"mean_at_{n}": c["mean"] for n, c in evaluation.as_dict()["checkpoints"].items()},
                                  **{f"mcse_at_{n}": c["mcse"] for n, c in evaluation.as_dict()["checkpoints"].items()},
                                  "recommended_draws": conv.required_draws(evaluation)})
    return rows, conv_rows


def variance_check(window: str) -> list[dict]:
    directory = L.run_dir(window)
    real = pq.read_table(directory / ts.REAL_VECTOR_FILE).to_pandas()
    real = real[(real.experiment == "real") & (real.period == "full")].sort_values("minute_start")
    columns = list(VECTOR_COLUMN.values())
    empirical = {e: {c: [] for c in columns} for e in ("within_hour_circular", "within_day_circular", "random_minute_replica")}
    paths = RunPaths(directory)
    for d in range(DRAWS):
        table = pq.read_table(paths.draw_directory(d) / VECTOR_FILE, columns=["experiment", "period", "minute_start"] + columns).to_pandas()
        table = table[table.period == "full"]
        for e in empirical:
            part = table[table.experiment == e].sort_values("minute_start")
            for c in columns:
                empirical[e][c].append(ts.pvar(part[c].to_numpy(np.float64)))
    srcs = L.sources(window)
    con = L.connect(L.ROOT / "analysis-duckdb-temp" / window)
    rows = []
    try:
        for measure, column in VECTOR_COLUMN.items():
            kind, source_column = SOURCE_COLUMN[measure]
            files = srcs.primary if kind == "primary" else srcs.offered
            aggregate = real[column].to_numpy(np.float64)
            for experiment, width in (("within_hour_circular", 60), ("within_day_circular", 1440), ("random_minute_replica", N)):
                within = ts.sparse_account_within(con, files, L.WINDOWS[window].spec, source_column, width, N)
                analytic = ts.expected_variance(aggregate, within, width)
                values = np.asarray(empirical[experiment][column])
                mean, mcse = float(values.mean()), conv.mcse(values.tolist())
                rows.append({"window": window, "experiment": experiment, "measure": measure, "block_minutes": width,
                             "field_source": "newly_recovered" if window == "r1" and measure in ("offered", "missing") else "available",
                             **analytic, "expected_reduction_pct": 100.0 * analytic["within_block_net_covariance"] / analytic["real_variance"],
                             "empirical_mean_variance": mean, "empirical_mcse": mcse, "empirical_minus_expected": mean - analytic["expected_variance"],
                             "relative_diff_pct": 100.0 * (mean - analytic["expected_variance"]) / analytic["expected_variance"],
                             "z_mcse": (mean - analytic["expected_variance"]) / mcse if mcse else math.nan,
                             "empirical_reduction_pct": 100.0 * (analytic["real_variance"] - mean) / analytic["real_variance"]})
    finally:
        con.close()
    return rows


def r1_saved_200() -> list[dict]:
    w = L.WINDOWS["r1"]
    saved = stats_frame(w.saved.path, 200)
    identity = json.loads((L.run_dir("r1") / "run_identity.json").read_text())
    real = {r["period"]: r for r in identity["real_statistics"]}
    rows = []
    for experiment in ("whole_day", "within_week", "random_minute", "top10_fixed"):
        part = saved[(saved.experiment == experiment) & (saved.period == "full")].sort_values("draw_index")
        assert part.draw_index.tolist() == list(range(200))
        for measure in ("input", "output", "requests"):
            for stat in ("p99", "max"):
                column = f"{MEASURES[measure]}_{stat}"
                rows.append({"window": "r1", "experiment": experiment, "period": "full", "measure": measure, "statistic": stat,
                             "basis": "accepted original 200-draw estimate", **describe(part[column].to_numpy(np.float64), float(real["full"][column]))})
    return rows


# ---------------------------------------------------------------------------
# Tables and figures
# ---------------------------------------------------------------------------


def fmt(x, digits=1):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "n/a"
    return f"{x:,.{digits}f}"


def markdown(summary: pd.DataFrame, contrast: pd.DataFrame, variance: pd.DataFrame | None, convergence: pd.DataFrame, r1: pd.DataFrame) -> str:
    out = []
    full = summary[(summary.period == "full")]
    for stat, title in (("p99", "p99"), ("max", "maximum")):
        for measure in ("input", "output"):
            out.append(f"\n**Full-window {title} reduction relative to real, {measure} tokens (% of real; mean of draws 0-99; [p5, p95] of draws)**\n")
            out.append("| Experiment | " + " | ".join(WINDOW_LABEL[w] for w in L.WINDOW_ORDER) + " |")
            out.append("|---|" + "---:|" * len(L.WINDOW_ORDER))
            for e in EXPERIMENTS:
                cells = []
                for w in L.WINDOW_ORDER:
                    row = full[(full.window == w) & (full.experiment == e) & (full.measure == measure) & (full.statistic == stat)]
                    if row.empty or row.iloc[0].field_source == "unavailable":
                        cells.append("n/a")
                        continue
                    r = row.iloc[0]
                    lo, hi = 100 * (r.real - r.p95) / r.real, 100 * (r.real - r.p5) / r.real
                    cells.append(f"{fmt(r.reduction_pct_of_real)} [{fmt(lo)}, {fmt(hi)}]")
                out.append(f"| {LABEL[e]} | " + " | ".join(cells) + " |")
    out.append("\n**Companion measures, full-window p99 reduction (% of real); R1 within-hour/within-day values are newly recovered; saved R1 experiments have no companion fields**\n")
    out.append("| Measure | Experiment | " + " | ".join(WINDOW_LABEL[w] for w in L.WINDOW_ORDER) + " |")
    out.append("|---|---|" + "---:|" * len(L.WINDOW_ORDER))
    for measure in ("requests", "offered", "missing"):
        for e in ("whole_day", "random_minute", "within_day_circular", "within_hour_circular"):
            cells = []
            for w in L.WINDOW_ORDER:
                row = full[(full.window == w) & (full.experiment == e) & (full.measure == measure) & (full.statistic == "p99")]
                cells.append("n/a" if row.empty or row.iloc[0].field_source == "unavailable" else fmt(row.iloc[0].reduction_pct_of_real))
            out.append(f"| {measure} | {LABEL[e]} | " + " | ".join(cells) + " |")
    out.append("\n**Detail for the new experiments (full-window p99; real and mean in tokens)**\n")
    out.append("| Window | Experiment | Measure | Real p99 | Mean randomized | Mean - real | Reduction % | Real excess % | SD | MCSE | p5 | p95 | Frac >= real | Convergence |")
    out.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for w in L.WINDOW_ORDER:
        for e in NEW:
            for measure in ("input", "output"):
                r = full[(full.window == w) & (full.experiment == e) & (full.measure == measure) & (full.statistic == "p99")].iloc[0]
                out.append(f"| {WINDOW_LABEL[w]} | {LABEL[e]} | {measure} | {fmt(r.real, 0)} | {fmt(r['mean'], 0)} | {fmt(r.abs_diff_mean_minus_real, 0)} | "
                           f"{fmt(r.reduction_pct_of_real, 2)} | {fmt(r.real_excess_pct_over_mean, 2)} | {fmt(r.sd, 0)} | {fmt(r.mcse, 0)} | {fmt(r.p5, 0)} | "
                           f"{fmt(r.p95, 0)} | {fmt(r.frac_draws_ge_real, 2)} | {r.convergence} |")
    out.append("\n**Paired contrasts, full-window p99 (A - B as percentage points of real p99; MCSE of the paired mean in the same units)**\n")
    out.append("| Window | A - B | Pairing | Input pp | Input MCSE pp | Output pp | Output MCSE pp | Corr(A,B) input | Convergence (input/output) |")
    out.append("|---|---|---|---:|---:|---:|---:|---:|---|")
    for w in L.WINDOW_ORDER:
        for a, b, pairing, _ in CONTRASTS:
            rows = contrast[(contrast.window == w) & (contrast.a == a) & (contrast.b == b) & (contrast.statistic == "p99")]
            i, o = rows[rows.measure == "input"].iloc[0], rows[rows.measure == "output"].iloc[0]
            out.append(f"| {WINDOW_LABEL[w]} | {LABEL[a]} - {LABEL[b]} | {pairing} | {fmt(i.diff_pp_of_real, 2)} | {fmt(100 * i.mcse_paired / i.real, 2)} | "
                       f"{fmt(o.diff_pp_of_real, 2)} | {fmt(100 * o.mcse_paired / o.real, 2)} | {fmt(i.corr_a_b, 2)} | {i.convergence}/{o.convergence} |")
    if variance is not None:
        out.append("\n**Aggregate variance: exact real, analytic expectation and empirical mean of draws 0-99 (relative reductions in % of real variance)**\n")
        out.append("| Window | Rotation | Measure | Expected reduction % | Empirical reduction % | Empirical - expected (% of expected) | z (MCSE units) |")
        out.append("|---|---|---|---:|---:|---:|---:|")
        for _, r in variance[variance.measure.isin(["input", "output"])].iterrows():
            out.append(f"| {WINDOW_LABEL[r.window]} | {LABEL[r.experiment]} | {r.measure} | {fmt(r.expected_reduction_pct, 2)} | "
                       f"{fmt(r.empirical_reduction_pct, 2)} | {fmt(r.relative_diff_pct, 3)} | {fmt(r.z_mcse, 2)} |")
    failed = convergence[~convergence.met]
    out.append(f"\n**Convergence (unchanged criterion).** {len(convergence)} full-window outcomes/contrasts evaluated; {len(failed)} not met.\n")
    if len(failed):
        out.append("| Window | Outcome | Status | Stability change / limit | MCSE / limit | Recommended draws |")
        out.append("|---|---|---|---:|---:|---:|")
        for _, r in failed.iterrows():
            out.append(f"| {WINDOW_LABEL[r.window]} | {r.outcome} | {'stability' if not r.stability_met else ''}{' precision' if not r.precision_met else ''} | "
                       f"{fmt(r.stability_change_75_to_100 / r.stability_limit, 2)} | {fmt(r.mcse / r.mcse_limit, 2)} | {int(r.recommended_draws)} |")
    out.append("\n**R1 accepted original estimates (200 saved draws; reported separately from the matched first-100 comparisons)**\n")
    out.append("| Experiment | Input p99 reduction % (200) | Output p99 reduction % (200) | Input max reduction % (200) | Output max reduction % (200) |")
    out.append("|---|---:|---:|---:|---:|")
    for e in ("whole_day", "within_week", "random_minute", "top10_fixed"):
        g = r1[r1.experiment == e].set_index(["measure", "statistic"])
        out.append(f"| {LABEL[e]} | {fmt(g.loc[('input', 'p99')].reduction_pct_of_real, 2)} | {fmt(g.loc[('output', 'p99')].reduction_pct_of_real, 2)} | "
                   f"{fmt(g.loc[('input', 'max')].reduction_pct_of_real, 2)} | {fmt(g.loc[('output', 'max')].reduction_pct_of_real, 2)} |")
    return "\n".join(out) + "\n"


PALETTE = {"whole_day": "#257de0", "within_week": "#f47230", "random_minute": "#00b894", "within_day_circular": "#f2a600",
           "within_hour_circular": "#ee7fac"}  # categorical slots 1-5 in fixed order (validated palette from earlier steps)


def figures(summary: pd.DataFrame, contrast: pd.DataFrame) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#666666",
                         "axes.labelcolor": "#191919", "xtick.color": "#666666", "ytick.color": "#666666", "axes.grid": True,
                         "grid.color": "#e6e6e6", "grid.linewidth": 0.6})
    paths = []
    full = summary[(summary.period == "full") & (summary.statistic == "p99")]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2), sharey=False)
    order = ("whole_day", "within_week", "random_minute", "within_day_circular", "within_hour_circular")
    for ax, measure in zip(axes, ("input", "output")):
        for k, e in enumerate(order):
            xs, ys, lo, hi = [], [], [], []
            for j, w in enumerate(L.WINDOW_ORDER):
                r = full[(full.window == w) & (full.experiment == e) & (full.measure == measure)].iloc[0]
                xs.append(j + (k - 2) * 0.14)
                ys.append(r.reduction_pct_of_real)
                lo.append(r.reduction_pct_of_real - 100 * (r.real - r.p95) / r.real)
                hi.append(100 * (r.real - r.p5) / r.real - r.reduction_pct_of_real)
            ax.errorbar(xs, ys, yerr=[lo, hi], fmt="o", ms=5, color=PALETTE[e], ecolor=PALETTE[e], elinewidth=1, capsize=0,
                        label=LABEL[e], markeredgecolor="white", markeredgewidth=0.8)
        ax.axhline(0, color="#999999", linewidth=1)
        ax.set_xticks(range(len(L.WINDOW_ORDER)), [WINDOW_LABEL[w] for w in L.WINDOW_ORDER])
        ax.set_title(f"{measure} tokens", loc="left", fontsize=10, color="#191919")
        ax.set_ylabel("p99 reduction vs real (% of real)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=5, frameon=False, bbox_to_anchor=(0.5, 1.0))
    fig.text(0.01, 0.005, "Marker: mean of draws 0-99; bar: 5th-95th percentile of draws (not a confidence interval). Positive = randomized p99 below real.",
             fontsize=7.5, color="#666666")
    fig.tight_layout(rect=(0, 0.03, 1, 0.92))
    path = OUT / "fig_step9_p99_reduction.png"
    fig.savefig(path, dpi=160)
    plt.close(fig)
    paths.append(path)

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.0))
    pairs = (("within_hour_circular", "within_day_circular"), ("within_day_circular", "random_minute"), ("within_hour_circular", "random_minute"))
    colors = ("#257de0", "#f47230", "#00b894")
    for ax, measure in zip(axes, ("input", "output")):
        for k, (a, b) in enumerate(pairs):
            xs, ys, err = [], [], []
            for j, w in enumerate(L.WINDOW_ORDER):
                r = contrast[(contrast.window == w) & (contrast.a == a) & (contrast.b == b) & (contrast.measure == measure) & (contrast.statistic == "p99")].iloc[0]
                xs.append(j + (k - 1) * 0.18)
                ys.append(r.diff_pp_of_real)
                err.append(1.96 * 100 * r.mcse_paired / r.real)
            ax.errorbar(xs, ys, yerr=err, fmt="s", ms=5, color=colors[k], ecolor=colors[k], elinewidth=1, capsize=2,
                        label=f"{LABEL[a]} - {LABEL[b]}", markeredgecolor="white", markeredgewidth=0.8)
        ax.axhline(0, color="#999999", linewidth=1)
        ax.set_xticks(range(len(L.WINDOW_ORDER)), [WINDOW_LABEL[w] for w in L.WINDOW_ORDER])
        ax.set_title(f"{measure} tokens", loc="left", fontsize=10, color="#191919")
        ax.set_ylabel("mean paired p99 difference (pp of real p99)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, frameon=False, bbox_to_anchor=(0.5, 1.0))
    fig.text(0.01, 0.005, "Coupled (common-random-number) contrasts, draws 0-99. Bars: +/-1.96 Monte Carlo SE of the paired mean (simulation error only).",
             fontsize=7.5, color="#666666")
    fig.tight_layout(rect=(0, 0.03, 1, 0.92))
    path = OUT / "fig_step9_contrasts.png"
    fig.savefig(path, dpi=160)
    plt.close(fig)
    paths.append(path)
    return paths


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-variance", action="store_true")
    args = parser.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    for window in L.WINDOW_ORDER:
        report = json.loads((L.run_dir(window) / "independent_validation.json").read_text())
        if not report["ok"]:
            raise SystemExit(f"{window}: independent validation did not pass; refusing to analyze")
    summary_rows, contrast_rows, conv_rows, variance_rows, inputs = [], [], [], [], {}
    for window in L.WINDOW_ORDER:
        new, saved, real, identity = load(window)
        rows, c1 = summaries(window, new, saved, real)
        crow, c2 = contrasts(window, new, saved, real)
        summary_rows += rows
        contrast_rows += crow
        conv_rows += c1 + c2
        # the replica must equal the saved random-minute statistics on every common field (already validated on vectors)
        rep = new[(new.experiment == "random_minute_replica")].sort_values("draw_index").reset_index(drop=True)
        sav = saved[(saved.experiment == "random_minute") & (saved.period == "full")].sort_values("draw_index").reset_index(drop=True)
        common = [c for c in sav.columns if c in rep.columns and c.endswith(("_p99", "_max", "_total"))]
        assert all(np.array_equal(rep[c].to_numpy(np.float64), sav[c].to_numpy(np.float64), equal_nan=True) for c in common), window  # NaN: transition-day fields absent without a regime
        if not args.skip_variance:
            variance_rows += variance_check(window)
            print(f"{window}: variance check done", flush=True)
        inputs[window] = {"run_complete_sha256": sha256_file(L.run_dir(window) / "RUN_COMPLETE.json"),
                          "run_identity_sha256": sha256_file(L.run_dir(window) / "run_identity.json"),
                          "independent_validation_sha256": sha256_file(L.run_dir(window) / "independent_validation.json"),
                          "saved_run_complete_sha256": sha256_file(L.WINDOWS[window].saved.path / "RUN_COMPLETE.json")}
    summary = pd.DataFrame(summary_rows)
    contrast = pd.DataFrame(contrast_rows)
    convergence = pd.DataFrame(conv_rows)
    variance = pd.DataFrame(variance_rows) if variance_rows else None
    r1 = pd.DataFrame(r1_saved_200())
    summary.to_csv(OUT / "summary.csv", index=False)
    contrast.to_csv(OUT / "contrasts.csv", index=False)
    convergence.to_csv(OUT / "convergence.csv", index=False)
    r1.to_csv(OUT / "r1_saved_200_draws.csv", index=False)
    if variance is not None:
        variance.to_csv(OUT / "variance_check.csv", index=False)
    (OUT / "tables.md").write_text(markdown(summary, contrast, variance, convergence, r1))
    figs = figures(summary, contrast)
    outputs = {p.name: sha256_file(p) for p in sorted(OUT.glob("*")) if p.is_file() and p.name != "analysis_manifest.json"}
    (OUT / "analysis_manifest.json").write_text(json.dumps({"inputs": inputs, "outputs": outputs, "p99_rank_1_indexed": P99_RANK,
                                                            "minutes": N, "draws": DRAWS, "figures": [p.name for p in figs]}, indent=2))
    print(json.dumps({"outputs": outputs}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
