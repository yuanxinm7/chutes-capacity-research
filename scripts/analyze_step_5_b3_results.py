"""Summarize, compare and plot the completed Step 5 B3c research-seed rotation runs.

Local only; reads completed run directories (never starts computation) and
the round-1 200-draw analysis for comparison.  Conventions are those of
round 1 (``src/rotation_analysis.py``): order-statistic percentiles
x_(ceil(qn)), MCSE = s/sqrt(n), reduction % = (real - mean)/real, excess % =
(real - mean)/mean.  Convergence uses the unchanged prospective criterion in
``src/b3_convergence.py``.

    .venv/bin/python scripts/analyze_step_5_b3_results.py \\
        --run w2=outputs/step_5_round2_b3/<w2> --run w3=... --run w1=... --run full_42d=... \\
        --round1 outputs/step_3_runs/full_100_seed42_20261206/analysis_200_draws \\
        --out outputs/step_5_round2_b3/analysis_<date> --draws 100
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from src import b3_convergence as conv  # noqa: E402
from src import expanded_rotation as er  # noqa: E402
from src import process_sampler  # noqa: E402
from src import rotation_analysis as ra  # noqa: E402
from src.checkpointed_rotation import STATISTICS_FILE, RunPaths, sha256_file  # noqa: E402

WINDOW_ORDER = ("w1", "w2", "w3", "full_42d")
MEASURES = (("input_tokens", "input"), ("output_tokens", "output"), ("request_count", "included requests"),
            ("offered_request_count", "offered requests"), ("missing_token_request_count", "missing-token requests"))
TOKEN_MEASURES = {"input_tokens", "output_tokens"}
OFFERED_MEASURES = {"offered_request_count", "missing_token_request_count"}
STATISTICS = ("p99", "max")
# Pairing of each reported contrast: "matched" = identical offsets for every account not held
# (or, for caps, the same offsets on two workload definitions); "coupled" = random-minute adds a
# within-day offset to the same whole-day offset; "index-paired" = different offset streams, paired
# only by draw index (the difference's MCSE is still valid; its correlation is incidental).
PAIRING = {
    ("top10_fixed", "whole_day"): "matched",
    ("random_minute", "whole_day"): "coupled",
    ("within_week", "whole_day"): "index-paired",
    ("regime_whole_day", "whole_day"): "index-paired",
    ("dominant_fixed_whole_day", "whole_day"): "matched",
    ("dominant_fixed_regime_whole_day", "regime_whole_day"): "matched",
    ("whole_day_cap163840", "whole_day"): "matched",
    ("regime_whole_day_cap163840", "regime_whole_day"): "matched",
}
ROUND1_QUANTITY = {"input": "input_tokens", "output": "output_tokens", "requests": "request_count"}
TRANSITION_COLUMNS = ("transition_day_input_tokens_max", "transition_day_output_tokens_max", "transition_day_offered_request_count_max",
                      "top1pct_input_minutes_in_transition_day", "top1pct_output_minutes_in_transition_day",
                      "top1pct_offered_minutes_in_transition_day")


def load_window(run_dir: Path, draws: int) -> dict:
    identity = json.loads((run_dir / "run_identity.json").read_text())
    real = {(row["experiment"], row["period"]): row for row in identity["real_statistics"]}
    paths = RunPaths(run_dir)
    frames = [pq.read_table(paths.draw_directory(i) / STATISTICS_FILE).to_pandas() for i in range(draws)]
    table = pd.concat(frames, ignore_index=True).sort_values(["experiment", "period", "draw_index"], kind="stable")
    experiments = [item["name"] for item in identity["methodology"]["experiments"]]
    return {"identity": identity, "real": real, "draws": table, "experiments": experiments}


def real_row(window: dict, experiment: str, period: str) -> dict:
    name = "real_cap163840" if experiment.endswith("_cap163840") else "real"
    return window["real"][(name, period)]


def summary_rows(name: str, window: dict) -> list[dict]:
    rows = []
    table = window["draws"]
    grouped = dict(list(table.groupby(["experiment", "period"], sort=False)))
    order = [tuple(key) for key in window["identity"]["methodology"]["expected_groups"]]
    for experiment, period in order:
        part = grouped[(experiment, period)]
        offered = er.EXPERIMENTS[experiment].offered
        real = real_row(window, experiment, period)
        for measure, label in MEASURES:
            if measure in OFFERED_MEASURES and not offered:
                continue
            for statistic in STATISTICS:
                values = part[f"{measure}_{statistic}"].astype(float).tolist()
                real_value = float(real[f"{measure}_{statistic}"])
                row = {"window": name, "experiment": experiment, "period": period, "measure": measure, "statistic": statistic}
                row |= ra.summarize_draws(values) | ra.real_versus_shifted(real_value, values)
                row["draws_at_or_above_real"] = sum(value >= real_value for value in values)
                excess = [100.0 * (real_value - v) / v for v in values if v != 0]
                row["per_draw_excess_pct_p5"] = ra.order_statistic_quantile(excess, 0.05) if excess else None
                row["per_draw_excess_pct_p95"] = ra.order_statistic_quantile(excess, 0.95) if excess else None
                rows.append(row)
    return rows


def paired_rows(name: str, window: dict) -> list[dict]:
    rows = []
    full = window["draws"][window["draws"].period == "full"]
    for (first, second), pairing in PAIRING.items():
        if first not in window["experiments"] or second not in window["experiments"]:
            continue
        a = full[full.experiment == first].sort_values("draw_index")
        b = full[full.experiment == second].sort_values("draw_index")
        both_offered = er.EXPERIMENTS[first].offered and er.EXPERIMENTS[second].offered
        for measure, _ in MEASURES:
            if measure in OFFERED_MEASURES and not both_offered:
                continue
            for statistic in STATISTICS:
                column = f"{measure}_{statistic}"
                summary = ra.paired_differences(a[column].astype(float).tolist(), b[column].astype(float).tolist())
                real_value = float(window["real"][("real", "full")][column])
                rows.append({"window": name, "contrast": f"{first} - {second}", "pairing": pairing, "measure": measure,
                             "statistic": statistic, "real_primary": real_value,
                             "mean_difference_pct_of_real": 100.0 * summary["mean"] / real_value if real_value else None,
                             **summary})
    return rows


def convergence(name: str, window: dict) -> dict:
    full = window["draws"][window["draws"].period == "full"]
    draws = {experiment: full[full.experiment == experiment].sort_values("draw_index").to_dict("records")
             for experiment in window["experiments"]}
    offered = [e for e in window["experiments"] if er.EXPERIMENTS[e].offered]
    sensitivity = window["real"].get(("real_cap163840", "full"))
    result = conv.evaluate_window(draws, {"full": window["real"][("real", "full")]}, offered, sensitivity_real=sensitivity)
    # Non-gating: within-week block periods, reported at the same checkpoints.
    non_gating = {}
    table = window["draws"]
    for (experiment, period), part in table.groupby(["experiment", "period"], sort=False):
        if period == "full":
            continue
        real = real_row(window, experiment, period)
        for metric in conv.monitored_metrics(er.EXPERIMENTS[experiment].offered):
            evaluation = conv.evaluate(part.sort_values("draw_index")[metric].astype(float).tolist(), real[metric])
            non_gating[f"{experiment}:{period}:{metric}"] = evaluation.as_dict()
    result["non_gating_period_outcomes"] = non_gating
    result["window"] = name
    return result


def transition_rows(name: str, window: dict) -> list[dict]:
    if window["identity"]["regime_partition"] is None:
        return []
    rows = []
    real = window["real"][("real", "full")]
    full = window["draws"][window["draws"].period == "full"]
    for experiment in window["experiments"]:
        part = full[full.experiment == experiment]
        reference = real_row(window, experiment, "full")
        for column in TRANSITION_COLUMNS:
            values = part[column].astype(float)
            rows.append({"window": name, "experiment": experiment, "quantity": column,
                         "real": float(reference.get(column, real.get(column))) if reference.get(column) is not None else None,
                         "mean_shifted": float(values.mean()), "min_shifted": float(values.min()), "max_shifted": float(values.max())})
    return rows


def round1_rows(round1: Path) -> list[dict]:
    frame = pd.read_csv(round1 / "summary_by_experiment.csv")
    frame = frame[frame.period == "full"]
    rows = []
    for _, item in frame.iterrows():
        rows.append({"window": "round1_14d", "experiment": item["experiment"], "period": "full",
                     "measure": ROUND1_QUANTITY[item["quantity"]], "statistic": item["statistic"], "n": int(item["n"]),
                     "real": item["real"], "mean": item["mean"], "median_midpoint": item["median_midpoint"], "sd": item["sd"],
                     "p5": item["p5"], "p95": item["p95"], "mcse_mean": item["mcse_mean"],
                     "real_minus_mean_shifted": item["real_minus_mean_shifted"],
                     "reduction_pct_of_real": item["reduction_pct_of_real"], "excess_pct_over_shifted": item["excess_pct_over_shifted"]})
    return rows


def execution(name: str, run_dir: Path, draws: int) -> dict:
    events = [json.loads(line) for line in (run_dir / "events.jsonl").read_text().splitlines() if line.strip()]
    sessions, identity_seconds = [], []
    started = None
    for event in events:
        if event["event"] == "session_started":
            started = pd.Timestamp(event["at"])
            sessions.append(event["session_id"])
        if event["event"] == "identity_created" and started is not None:
            identity_seconds.append((pd.Timestamp(event["at"]) - started).total_seconds())
    completed = [e for e in events if e["event"] == "draw_completed"]
    compute = [e["compute_seconds"] for e in completed]
    elapsed = [e["elapsed_seconds"] for e in completed]
    telemetry = {}
    for csv_path in sorted(run_dir.parent.glob(f"{run_dir.name}.telemetry_batch_*.csv")):
        telemetry[csv_path.name] = process_sampler.summarize(csv_path)
    first = pd.Timestamp(events[0]["at"])
    last = pd.Timestamp(events[-1]["at"])
    sizes = sum(p.stat().st_size for p in run_dir.rglob("*") if p.is_file() and "duckdb-temp" not in p.parts
                and "validation_reproduction" not in p.parts)
    diagnostics = [json.loads((RunPaths(run_dir).draw_directory(i) / "diagnostics.json").read_text()) for i in range(draws)]
    return {
        "window": name, "sessions": len(sessions), "draws_completed_events": len(completed),
        "quarantine_entries": len(list((run_dir / "quarantine").iterdir())) if (run_dir / "quarantine").exists() else 0,
        "identity_build_seconds_per_session": identity_seconds,
        "compute_seconds": {"total": sum(compute), "mean": statistics.fmean(compute), "min": min(compute), "max": max(compute)},
        "checkpoint_overhead_seconds_mean": statistics.fmean(e - c for e, c in zip(elapsed, compute)),
        "wall_seconds_first_to_last_event": (last - first).total_seconds(),
        "ru_maxrss_bytes_max": max(d["measured_peak_rss_bytes_lifetime_to_date"] for d in diagnostics),
        "sampled_peak_rss_bytes_in_draws_max": max(d["sampled_peak_rss_bytes"] for d in diagnostics),
        "sampled_peak_temp_bytes_in_draws_max": max(d["sampled_peak_temp_directory_bytes"] for d in diagnostics),
        "preflight_min_available_bytes": min(d["preflight_machine_state"]["available_bytes"] for d in diagnostics),
        "preflight_max_pressure_level": max(d["preflight_machine_state"]["memory_pressure_level"] for d in diagnostics),
        "preflight_max_swap_used_mib": max(d["preflight_machine_state"]["swap_used_mib"] for d in diagnostics),
        "external_telemetry": telemetry,
        "persistent_output_bytes": sizes,
        "run_complete_sha256": sha256_file(run_dir / "RUN_COMPLETE.json"),
        "run_identity_sha256": sha256_file(run_dir / "run_identity.json"),
        "real_vectors_sha256": sha256_file(run_dir / er.REAL_VECTOR_FILE),
    }


# ---------------------------------------------------------------------------
# Tables and figures
# ---------------------------------------------------------------------------


def fmt(measure: str, value) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "—"
    if measure in TOKEN_MEASURES:
        return f"{value / 1e6:.3f}"
    return f"{value:,.1f}" if abs(value) < 100 else f"{value:,.0f}"


def pct(value) -> str:
    return "—" if value is None or (isinstance(value, float) and math.isnan(value)) else f"{value:.2f}"


def markdown(path: Path, summaries: list[dict], paired: list[dict], conv_results: dict, round1: list[dict], transitions: list[dict]) -> None:
    lines = ["# Step 5 B3c results (research seeds; 100 draws per window)", "",
             "Token values in millions per minute; request values in requests per minute. Reduction % = (real − mean)/real;"
             " excess % = (real − mean)/mean. P5/P95 are order statistics x_(ceil(qn)). Descriptive counterfactual contrasts only.", ""]
    for window in WINDOW_ORDER + ("round1_14d",):
        rows = [r for r in (round1 if window == "round1_14d" else summaries) if r["window"] == window and r["period"] == "full"]
        if not rows:
            continue
        lines += [f"## {window} (full period)", "",
                  "| Experiment | Measure | Stat | Real | Mean (median; SD; P5–P95; MCSE) | Real − mean | Reduction % | Excess % |",
                  "|---|---|---|---:|---|---:|---:|---:|"]
        for r in rows:
            m = r["measure"]
            lines.append(f"| {r['experiment']} | {m} | {r['statistic']} | {fmt(m, r['real'])} | {fmt(m, r['mean'])} ({fmt(m, r['median_midpoint'])}; "
                         f"{fmt(m, r['sd'])}; {fmt(m, r['p5'])}–{fmt(m, r['p95'])}; {fmt(m, r['mcse_mean'])}) | {fmt(m, r['real_minus_mean_shifted'])} | "
                         f"{pct(r['reduction_pct_of_real'])} | {pct(r['excess_pct_over_shifted'])} |")
        lines.append("")
        periods = [r for r in summaries if r["window"] == window and r["period"] != "full"]
        if periods:
            lines += [f"### {window} within-week block periods (non-gating)", "", "| Period | Measure | Stat | Real | Mean (MCSE) | Reduction % | Excess % |",
                      "|---|---|---|---:|---|---:|---:|"]
            for r in periods:
                m = r["measure"]
                lines.append(f"| {r['period']} | {m} | {r['statistic']} | {fmt(m, r['real'])} | {fmt(m, r['mean'])} ({fmt(m, r['mcse_mean'])}) | "
                             f"{pct(r['reduction_pct_of_real'])} | {pct(r['excess_pct_over_shifted'])} |")
            lines.append("")
    lines += ["## Paired per-draw differences (A − B, full period)", "",
              "| Window | Contrast | Pairing | Measure | Stat | Mean ± MCSE | % of real | Draws > 0 |", "|---|---|---|---|---|---:|---:|---:|"]
    for r in paired:
        m = r["measure"]
        lines.append(f"| {r['window']} | {r['contrast']} | {r['pairing']} | {m} | {r['statistic']} | {fmt(m, r['mean'])} ± {fmt(m, r['mcse_mean'])} | "
                     f"{pct(r['mean_difference_pct_of_real'])} | {r['draws_positive']}/{r['n']} |")
    lines += ["", "## Convergence (prospective criterion, unchanged)", ""]
    for window in WINDOW_ORDER:
        result = conv_results.get(window)
        if not result:
            continue
        failing = [k for k, v in {**result["outcomes"], **result["contrasts"]}.items() if not v["met"]]
        lines.append(f"- **{window}:** all gating outcomes met: {result['all_met']}; recommended total draws {result['recommended_total_draws']}; "
                     f"failing: {', '.join(failing) if failing else 'none'}.")
    if transitions:
        lines += ["", "## Transition day (1970-03-31) quantities, full period", "", "| Window | Experiment | Quantity | Real | Mean shifted (min–max) |", "|---|---|---|---:|---|"]
        for r in transitions:
            lines.append(f"| {r['window']} | {r['experiment']} | {r['quantity']} | {r['real']} | {r['mean_shifted']:.2f} ({r['min_shifted']:.0f}–{r['max_shifted']:.0f}) |")
    path.write_text("\n".join(lines) + "\n")


SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]


def _dot_panel(ax, labels, series, title):
    """Dot = excess % of real over mean shifted; whisker = per-draw excess P5–P95."""
    import matplotlib.ticker as ticker
    offsets = np.linspace(-0.3, 0.3, len(series)) if len(series) > 1 else [0.0]
    for k, (series_name, values) in enumerate(series.items()):
        for i, label in enumerate(labels):
            item = values.get(label)
            if item is None:
                continue
            y = i + offsets[k]
            ax.plot([item[1], item[2]], [y, y], color=SERIES[k], linewidth=2, solid_capstyle="round")
            ax.plot(item[0], y, "o", markersize=8, color=SERIES[k], markeredgecolor="white", markeredgewidth=1.5)
        ax.plot([], [], "o", markersize=8, color=SERIES[k], label=series_name)
    ax.set_yticks(range(len(labels)))
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    ax.axvline(0, color="#999999", linewidth=1)
    ax.xaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.grid(axis="x", color="#e6e6e6", linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.set_title(title, fontsize=11, loc="left")


def _point(rows, window, experiment, measure, statistic, period="full"):
    for r in rows:
        if (r["window"], r["experiment"], r["measure"], r["statistic"], r["period"]) == (window, experiment, measure, statistic, period):
            low = r.get("per_draw_excess_pct_p5")
            high = r.get("per_draw_excess_pct_p95")
            if low is None or (isinstance(low, float) and math.isnan(low)):
                # round-1 summaries: convert shifted P95/P5 to excess bounds
                low = 100.0 * (r["real"] - r["p95"]) / r["p95"]
                high = 100.0 * (r["real"] - r["p5"]) / r["p5"]
            return (r["excess_pct_over_shifted"], low, high)
    return None


def figures(out: Path, summaries: list[dict], round1: list[dict], paired: list[dict], conv_results: dict, windows: dict) -> list[str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size": 10, "axes.edgecolor": "#999999", "axes.labelcolor": "#191919", "xtick.color": "#666666", "ytick.color": "#191919"})
    rows = summaries + round1
    names = []
    note = "Dot: real demand excess over mean randomized (%). Line: per-draw excess, P5–P95."

    def save(fig, name):
        fig.text(0.01, 0.005, note, fontsize=8, color="#666666")
        handles, labels_ = fig.axes[0].get_legend_handles_labels()
        if fig.axes[0].get_legend():
            fig.axes[0].get_legend().remove()
        if handles:
            fig.legend(handles, labels_, loc="upper center", ncol=len(handles), frameon=False, fontsize=9)
        fig.tight_layout(rect=(0, 0.03, 1, 0.95 if handles else 1))
        fig.savefig(out / name, dpi=150)
        plt.close(fig)
        names.append(name)

    # 1. Cross-window replication of the four original experiments (input vs output p99 and max).
    experiments = ["whole_day", "top10_fixed", "random_minute", "within_week"]
    series_windows = {"round 1 (200 draws)": "round1_14d", "W1": "w1", "W2": "w2", "W3": "w3"}
    fig, axes = plt.subplots(2, 2, figsize=(11, 7), sharex=False)
    for ax, (measure, statistic) in zip(axes.flat, [("input_tokens", "p99"), ("output_tokens", "p99"), ("input_tokens", "max"), ("output_tokens", "max")]):
        series = {label: {e: p for e in experiments if (p := _point(rows, w, e, measure, statistic))} for label, w in series_windows.items()}
        _dot_panel(ax, experiments, series, f"{measure.split('_')[0]} tokens, {statistic}")
    axes[0, 0].legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "figure_cross_window_replication.png")

    # 2. Full-window and W1 experiments: unrestricted, within-week, regime-preserving, dominant-fixed.
    full_experiments = ["whole_day", "within_week", "regime_whole_day", "dominant_fixed_whole_day", "dominant_fixed_regime_whole_day"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for ax, measure in zip(axes, ("input_tokens", "output_tokens")):
        series = {
            "42-day window": {e: p for e in full_experiments if (p := _point(rows, "full_42d", e, measure, "p99"))},
            "W1": {e: p for e in full_experiments if (p := _point(rows, "w1", e, measure, "p99"))},
        }
        _dot_panel(ax, full_experiments, series, f"{measure.split('_')[0]} tokens, p99")
    axes[0].legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "figure_regime_within_week_dominant.png")

    # 3. Offered versus included request demand (whole-day; and regime for full window).
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    labels = ["W1", "W2", "W3", "42-day", "42-day regime"]
    keys = [("w1", "whole_day"), ("w2", "whole_day"), ("w3", "whole_day"), ("full_42d", "whole_day"), ("full_42d", "regime_whole_day")]
    for ax, statistic in zip(axes, STATISTICS):
        series = {}
        for measure, label in (("request_count", "included requests"), ("offered_request_count", "offered requests"),
                               ("missing_token_request_count", "missing-token requests")):
            series[label] = {lab: p for lab, (w, e) in zip(labels, keys) if (p := _point(rows, w, e, measure, statistic))}
        _dot_panel(ax, labels, series, f"request counts, {statistic}")
    axes[0].legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "figure_offered_vs_included.png")

    # 4. Input-threshold sensitivity (131072 versus 163840).
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    keys = [("w1", "whole_day", "whole_day_cap163840"), ("w2", "whole_day", "whole_day_cap163840"), ("w3", "whole_day", "whole_day_cap163840"),
            ("full_42d", "whole_day", "whole_day_cap163840"), ("full_42d", "regime_whole_day", "regime_whole_day_cap163840")]
    for ax, measure in zip(axes, ("input_tokens", "output_tokens")):
        series = {"131072 cap": {}, "163840 cap": {}}
        for (w, base, cap), lab in zip(keys, labels):
            for statistic in STATISTICS:
                key = f"{lab} {statistic}"
                if (p := _point(rows, w, base, measure, statistic)):
                    series["131072 cap"][key] = p
                if (p := _point(rows, w, cap, measure, statistic)):
                    series["163840 cap"][key] = p
        _dot_panel(ax, list(series["131072 cap"]), series, f"{measure.split('_')[0]} tokens")
    axes[0].legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "figure_threshold_sensitivity.png")

    # 5. Monte Carlo convergence: running mean (relative to the 100-draw mean, % of real) with ±2 MCSE.
    note_saved = note
    note = "Running mean minus final mean, % of real; band ±2 MCSE of the running mean. Dashed: ±1% stability tolerance."
    fig, axes = plt.subplots(2, 4, figsize=(13, 5.6), sharex=True)
    for col, w in enumerate(WINDOW_ORDER):
        if w not in windows:
            continue
        full = windows[w]["draws"]
        full = full[(full.period == "full") & (full.experiment == "whole_day")].sort_values("draw_index")
        for row, metric in enumerate(("input_tokens_p99", "output_tokens_p99")):
            values = full[metric].astype(float).to_numpy()
            real = float(windows[w]["real"][("real", "full")][metric])
            n = np.arange(1, len(values) + 1)
            running = np.cumsum(values) / n
            sd = np.array([np.std(values[:k], ddof=1) if k > 1 else np.nan for k in n])
            mcse = sd / np.sqrt(n)
            final = running[-1]
            ax = axes[row, col]
            ax.fill_between(n, 100 * (running - final - 2 * mcse) / real, 100 * (running - final + 2 * mcse) / real, color=SERIES[0], alpha=0.18, linewidth=0)
            ax.plot(n, 100 * (running - final) / real, color=SERIES[0], linewidth=2)
            for bound in (-1, 1):
                ax.axhline(bound, color="#999999", linewidth=1, linestyle="--")
            ax.set_ylim(-2, 2)
            ax.grid(color="#e6e6e6", linewidth=0.8)
            for side in ("top", "right"):
                ax.spines[side].set_visible(False)
            ax.set_title(f"{w}: whole-day {metric.split('_')[0]} p99", fontsize=10, loc="left")
            if row == 1:
                ax.set_xlabel("draws")
    save(fig, "figure_convergence.png")
    note = note_saved
    return names


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", action="append", required=True, help="window=run_dir")
    parser.add_argument("--round1", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--draws", type=int, default=100)
    arguments = parser.parse_args(argv)
    runs = dict(item.split("=", 1) for item in arguments.run)
    out = arguments.out
    out.mkdir(parents=True, exist_ok=True)
    windows, summaries, paired, conv_results, transitions, executions = {}, [], [], {}, [], {}
    for name in WINDOW_ORDER:
        if name not in runs:
            continue
        run_dir = Path(runs[name]).resolve()
        status = er.read_status(run_dir, verify=True)
        if not (status["run_complete_verified"] and status["verified_valid_draws"] == list(range(arguments.draws))):
            raise SystemExit(f"{name}: run is not complete and verified")
        windows[name] = load_window(run_dir, arguments.draws)
        summaries += summary_rows(name, windows[name])
        paired += paired_rows(name, windows[name])
        conv_results[name] = convergence(name, windows[name])
        transitions += transition_rows(name, windows[name])
        executions[name] = execution(name, run_dir, arguments.draws)
    round1 = round1_rows(arguments.round1)
    pd.DataFrame(summaries).to_csv(out / "summary_by_experiment.csv", index=False)
    pd.DataFrame(paired).to_csv(out / "paired_contrasts.csv", index=False)
    pd.DataFrame(round1).to_csv(out / "round1_comparison_rows.csv", index=False)
    pd.DataFrame(transitions).to_csv(out / "transition_day.csv", index=False)
    pd.concat([w["draws"].assign(window=n) for n, w in windows.items()]).to_parquet(out / "all_draw_statistics.parquet", index=False)
    path_rows = []
    for name, result in conv_results.items():
        for key, value in {**result["outcomes"], **{f"contrast:{k}": v for k, v in result["contrasts"].items()},
                           **{f"nongating:{k}": v for k, v in result["non_gating_period_outcomes"].items()}}.items():
            for checkpoint, item in value["checkpoints"].items():
                path_rows.append({"window": name, "outcome": key, "draws": int(checkpoint), "mean": item["mean"], "mcse": item["mcse"],
                                  "scale": value["scale"], "status": value["status"]})
    with (out / "convergence_path.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(path_rows[0]))
        writer.writeheader()
        writer.writerows(path_rows)
    (out / "convergence.json").write_text(json.dumps(conv_results, indent=2, default=str))
    (out / "execution.json").write_text(json.dumps(executions, indent=2, default=str))
    markdown(out / "result_tables.md", summaries, paired, conv_results, round1, transitions)
    figure_names = figures(out, summaries, round1, paired, conv_results, windows)
    manifest = {
        "inputs": {name: {"run_dir": str(Path(runs[name]).resolve().relative_to(REPOSITORY)),
                          "run_complete_sha256": executions[name]["run_complete_sha256"]} for name in windows},
        "round1_summary_sha256": sha256_file(arguments.round1 / "summary_by_experiment.csv"),
        "outputs": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(out.iterdir()) if p.is_file() and p.name != "analysis_manifest.json"},
        "figures": figure_names,
    }
    (out / "analysis_manifest.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps({name: {"all_met": r["all_met"], "recommended_total_draws": r["recommended_total_draws"]} for name, r in conv_results.items()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
