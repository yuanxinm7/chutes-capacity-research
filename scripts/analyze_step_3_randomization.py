"""Validate a completed checkpointed Step 3 run and produce descriptive results.

Reads only the completed run directory and the approved primary derivative (to
form the real, unshifted aggregate vectors through the same rotation code path
with all offsets zero).  No remote or request-level-source access.  Writes all
outputs into ``<run-dir>/analysis/`` (Git-excluded).
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import time
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import psutil

from src import dataset_catalog as catalog
from src import rotation_analysis as ra
from src.checkpointed_rotation import (
    EXPECTED_DRAW_PERIODS,
    STATISTICS_FILE,
    VECTOR_FILE,
    VECTOR_SCHEMA,
    RunPaths,
    _vectors_table,
    atomic_write_json,
    measured_peak_rss_bytes,
    read_run_status,
    sha256_file,
)

EXPECTED = {
    "derivative_sha256": "5fe7a63403b901ad87329483390bda627212abedfc08691b7d3e323d0e746e91",
    "distinct_accounts": 63_883,
    "account_minute_rows": 50_003_370,
    "request_count": 98_760_905,
    "input_tokens": 730_946_724_549.0,
    "output_tokens": 40_476_160_011.0,
    "master_seed": 42,
    "draws": 100,
    "top_input_accounts": [
        "u1_0062728", "u1_0079704", "u1_0005219", "u1_0041947", "u1_0044169",
        "u1_0115119", "u1_0054572", "u1_0003256", "u1_0041875", "u1_0016394",
    ],
}
QUANTITIES = {"input": "it_tokens_sum", "output": "ot_tokens_sum", "requests": "request_count"}
METRIC_PREFIX = {"input": "input_tokens", "output": "output_tokens", "requests": "request_count"}
RECOMPUTE_DRAWS = {100: (0, 49, 99), 200: (0, 49, 99, 100, 149, 199)}
# Convergence comparisons per total draw count.  The documented rule compares
# 75 -> 100 draws; for the approved 200-draw extension the same final-quarter
# structure (175 -> 200) is primary and 100 -> 200 is reported as a secondary reading.
CONVERGENCE_WINDOWS = {100: ((75, 100),), 200: ((175, 200), (100, 200), (75, 100))}


class ValidationFailure(RuntimeError):
    pass


def _check(condition: bool, message: str, failures: list[str]) -> None:
    if not condition:
        failures.append(message)


def _connection(temp_directory: Path) -> duckdb.DuckDBPyConnection:
    temp_directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("SET threads = 1")
    connection.execute("SET memory_limit = '2GB'")
    connection.execute("SET max_temp_directory_size = '30GB'")
    connection.execute("SET temp_directory = ?", [str(temp_directory)])
    connection.execute("SET enable_progress_bar = false")
    return connection


def _vector_arrays(table: pa.Table) -> dict[tuple[str, str], dict[str, np.ndarray]]:
    experiment = table.column("experiment").to_pylist()
    period = table.column("period").to_pylist()
    keys = list(zip(experiment, period))
    result: dict[tuple[str, str], dict[str, np.ndarray]] = {}
    start = 0
    columns = {name: table.column(name).to_numpy() for name in ("minute_start", "request_count", "it_tokens_sum", "ot_tokens_sum")}
    while start < len(keys):
        end = start
        while end < len(keys) and keys[end] == keys[start]:
            end += 1
        if keys[start] in result:
            raise ValidationFailure(f"duplicated experiment/period group {keys[start]}")
        result[keys[start]] = {name: values[start:end] for name, values in columns.items()}
        start = end
    return result


def _p99_independent(values: np.ndarray) -> tuple[float, int, int]:
    ordered = np.sort(values, kind="stable")
    n = len(values)
    position = -(-99 * n // 100)
    p99 = float(ordered[position - 1])
    return p99, int((values > p99).sum()), int((values >= p99).sum())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--draws", type=int, choices=sorted(RECOMPUTE_DRAWS), default=100)
    parser.add_argument("--output-subdir", default="analysis", help="separate folder per draw count preserves earlier results")
    arguments = parser.parse_args(argv)
    started = time.monotonic()
    paths = RunPaths(arguments.run_dir.resolve())
    EXPECTED["draws"] = arguments.draws
    draws = arguments.draws
    analysis = paths.root / arguments.output_subdir
    if analysis.exists() and any(analysis.iterdir()) and arguments.output_subdir != "analysis":
        raise SystemExit(f"refusing to overwrite existing analysis directory {analysis}")
    analysis.mkdir(exist_ok=True)
    failures: list[str] = []
    checks: dict[str, Any] = {}

    # 1. Durable run status and every checkpoint, re-verified from disk.
    status = read_run_status(paths.root, verify=True)
    _check(status["run_complete_verified"], "RUN_COMPLETE.json does not verify against run_manifest.json", failures)
    _check(status["verified_valid_draws"] == list(range(EXPECTED["draws"])), f"not exactly draws 0..{draws - 1} verified", failures)
    _check(not status["verified_rejected_draws"], f"rejected draws: {status['verified_rejected_draws']}", failures)
    _check(status["status"]["state"] == "completed", "status state is not completed", failures)
    _check(not status["failure_reports"], "failure reports present", failures)
    checks["checkpoints_verified"] = len(status["verified_valid_draws"])

    # 2. Provenance and identity.
    identity = json.loads(paths.identity.read_text())
    manifest = json.loads(paths.manifest.read_text())
    summary = identity["derivative_summary"]
    _check(identity["input_derivative"]["sha256"] == EXPECTED["derivative_sha256"], "derivative checksum", failures)
    for key in ("distinct_accounts", "account_minute_rows", "request_count", "input_tokens", "output_tokens"):
        _check(summary[key] == EXPECTED[key], f"derivative summary {key}", failures)
    _check(identity["account_ordering"]["count"] == EXPECTED["distinct_accounts"], "account ordering count", failures)
    _check(identity["seed_configuration"]["master_seed"] == EXPECTED["master_seed"], "master seed", failures)
    _check(identity["top_input_accounts"] == EXPECTED["top_input_accounts"], "top-10 identities", failures)
    _check(manifest["target_draws"] == EXPECTED["draws"] and manifest["validated_draws"] == EXPECTED["draws"], "manifest draw counts", failures)
    _check(sha256_file(Path(identity["input_derivative"]["path"])) == EXPECTED["derivative_sha256"], "derivative checksum on disk now", failures)
    from src.checkpointed_rotation import implementation_fingerprint

    _check(identity["implementation"]["fingerprint_sha256"] == implementation_fingerprint(), "implementation fingerprint", failures)
    checks["run_identity_sha256"] = manifest["run_identity_sha256"]

    window_start = datetime.fromisoformat(identity["window"]["start_inclusive"])
    window_end = datetime.fromisoformat(identity["window"]["end_exclusive"])
    total_minutes = identity["window"]["minutes"]
    half = total_minutes // 2
    expected_grid = np.array([np.datetime64(window_start, "us") + np.timedelta64(i, "m") for i in range(total_minutes)])

    # 3. Load every draw; independent structural, p99, and conservation checks.
    statistics_tables = []
    outcome: dict[tuple[str, str, str, str], list[float]] = {}
    p99_mismatches = exceedance_violations = grid_failures = conservation_failures = half_failures = 0
    for draw_index in range(EXPECTED["draws"]):
        directory = paths.draw_directory(draw_index)
        vectors = pq.read_table(directory / VECTOR_FILE)
        stats_table = pq.read_table(directory / STATISTICS_FILE)
        statistics_tables.append(stats_table)
        groups = _vector_arrays(vectors)
        if list(groups) != list(EXPECTED_DRAW_PERIODS):
            failures.append(f"draw {draw_index} groups {list(groups)}")
            continue
        stat_rows = {(row["experiment"], row["period"]): row for row in stats_table.to_pylist()}
        for key, arrays in groups.items():
            offset = half if key[1] == "second_half" else 0
            length = total_minutes if key[1] == "full" else half
            if len(arrays["minute_start"]) != length or not np.array_equal(arrays["minute_start"], expected_grid[offset : offset + length]):
                grid_failures += 1
            for name, column in QUANTITIES.items():
                values = arrays[column].astype(np.float64)
                p99, above, at_or_above = _p99_independent(values)
                stored = stat_rows[key][f"{METRIC_PREFIX[name]}_p99"]
                if p99 != stored:
                    p99_mismatches += 1
                allowed = (length * 1) // 100  # strictly fewer than 1% exceed: 201 full / 100 half
                position = -(-99 * length // 100)  # ceil(0.99 * n): 19959 full / 9980 half
                # p99 = x_(position) is minimal: at least n - position + 1 values are >= it.
                if above > allowed or at_or_above < length - position + 1:
                    exceedance_violations += 1
                outcome.setdefault((key[0], key[1], name, "p99"), []).append(stored)
                outcome.setdefault((key[0], key[1], name, "max"), []).append(stat_rows[key][f"{METRIC_PREFIX[name]}_max"])
            if key[1] == "full":
                if (
                    int(arrays["request_count"].sum()) != summary["request_count"]
                    or float(arrays["it_tokens_sum"].sum()) != summary["input_tokens"]
                    or float(arrays["ot_tokens_sum"].sum()) != summary["output_tokens"]
                ):
                    conservation_failures += 1
        full, first, second = groups[("within_week", "full")], groups[("within_week", "first_half")], groups[("within_week", "second_half")]
        for column in ("request_count", "it_tokens_sum", "ot_tokens_sum"):
            if not np.array_equal(np.concatenate([first[column], second[column]]), full[column]):
                half_failures += 1
    for name, count in (
        ("p99 mismatches vs independent numpy order statistic", p99_mismatches),
        ("p99 exceedance-rule violations", exceedance_violations),
        ("minute-grid failures", grid_failures),
        ("full-window conservation failures", conservation_failures),
        ("within-week half recombination failures", half_failures),
    ):
        _check(count == 0, f"{name}: {count}", failures)
        checks[name] = count
    all_statistics = pa.concat_tables(statistics_tables)
    keys = list(zip(all_statistics.column("experiment").to_pylist(), all_statistics.column("draw_index").to_pylist(), all_statistics.column("period").to_pylist()))
    _check(len(keys) == len(set(keys)) == 6 * draws, f"experiment-draw-period groups: {len(keys)} rows, {len(set(keys))} unique", failures)
    checks["experiment_draw_period_groups"] = len(set(keys))

    # 4. Real vectors via the same code path with zero offsets; matched checks.
    connection = _connection(paths.root / "analysis-duckdb-temp")
    derivative = identity["input_derivative"]["path"]
    derivative_summary, account_order, top_accounts = catalog.summarize_account_minute_derivative(derivative, connection)
    _check(list(top_accounts) == EXPECTED["top_input_accounts"], "top-10 recomputed from derivative", failures)
    zero = tuple(catalog.AccountRotationOffsets(uid, 0, 0, 0, 0) for uid in account_order)
    real = catalog.rotate_account_minute_derivative(derivative, window_start, window_end, zero, "whole_day", connection)
    real_within = catalog.rotate_account_minute_derivative(derivative, window_start, window_end, zero, "within_week", connection)
    _check(real == real_within, "zero-offset whole-day and within-week real vectors differ", failures)
    real_records = [catalog.RandomizationDraw("real", 0, "full", real, catalog._vector_metrics(real))]
    for period, a, b in (("first_half", 0, half), ("second_half", half, total_minutes)):
        part = catalog.MinuteDemandVector(real.minute_starts[a:b], real.request_counts[a:b], real.input_tokens[a:b], real.output_tokens[a:b])
        real_records.append(catalog.RandomizationDraw("real", 0, period, part, catalog._vector_metrics(part)))
    real_metrics = {record.period: record.metrics for record in real_records}
    _check(real_metrics["full"]["input_tokens_total"] == summary["input_tokens"], "real input conservation", failures)
    _check(real_metrics["full"]["output_tokens_total"] == summary["output_tokens"], "real output conservation", failures)
    _check(real_metrics["full"]["request_count_total"] == summary["request_count"], "real request conservation", failures)
    _check(real_metrics["full"]["minutes"] == total_minutes, "real minute grid", failures)
    checks["real_zero_workload_minutes"] = int(sum(1 for value in real.request_counts if value == 0))
    real_table = _vectors_table(real_records)
    pq.write_table(real_table, analysis / "real_minute_vectors.parquet", compression="zstd")

    # Matched top-10: whole_day_d - top10_fixed_d must equal rotated_top10_d - real_top10 exactly.
    top_set = set(EXPECTED["top_input_accounts"])
    top_path = paths.root / "analysis-duckdb-temp" / "top10_rows.parquet"
    def _literal(text: str) -> str:
        return "'" + text.replace("'", "''") + "'"

    account_list = ", ".join(_literal(uid) for uid in EXPECTED["top_input_accounts"])
    connection.execute(
        f"COPY (SELECT * FROM read_parquet({_literal(derivative)}) WHERE user_id IN ({account_list})) "
        f"TO {_literal(str(top_path))} (FORMAT PARQUET)"
    )
    top_zero = tuple(item for item in zero if item.user_id in top_set)
    real_top = catalog.rotate_account_minute_derivative(str(top_path), window_start, window_end, top_zero, "whole_day", connection)
    matched_failures = 0
    for draw_index in range(EXPECTED["draws"]):
        offsets = catalog.make_account_rotation_offsets(account_order, master_seed=EXPECTED["master_seed"], draw_index=draw_index)
        rotated_top = catalog.rotate_account_minute_derivative(
            str(top_path), window_start, window_end, tuple(item for item in offsets if item.user_id in top_set), "whole_day", connection
        )
        groups = _vector_arrays(pq.read_table(paths.draw_directory(draw_index) / VECTOR_FILE))
        for column, attribute in (("request_count", "request_counts"), ("it_tokens_sum", "input_tokens"), ("ot_tokens_sum", "output_tokens")):
            observed = groups[("whole_day", "full")][column] - groups[("top10_fixed", "full")][column]
            expected = np.array(getattr(rotated_top, attribute)) - np.array(getattr(real_top, attribute))
            if not np.array_equal(observed, expected):
                matched_failures += 1
    _check(matched_failures == 0, f"top-10 matched-draw failures: {matched_failures}", failures)
    checks["top10_matched_draw_failures"] = matched_failures

    # Independent recomputation of sample draws (all four experiments, coupled offsets).
    recompute_failures = 0
    for draw_index in RECOMPUTE_DRAWS[draws]:
        records = catalog.compute_account_rotation_draw(
            derivative, window_start, window_end, connection, summary=derivative_summary, account_order=account_order,
            top_input_accounts=top_accounts, master_seed=EXPECTED["master_seed"], draw_index=draw_index,
        )
        if not _vectors_table(records).equals(pq.read_table(paths.draw_directory(draw_index) / VECTOR_FILE)):
            recompute_failures += 1
    _check(recompute_failures == 0, f"independent recomputation mismatches: {recompute_failures}", failures)
    checks["independently_recomputed_draws"] = list(RECOMPUTE_DRAWS[draws])
    checks["independent_recomputation_mismatches"] = recompute_failures
    connection.close()

    # 5. Descriptive results.
    rows = []
    for experiment, period in EXPECTED_DRAW_PERIODS:
        for name in QUANTITIES:
            for statistic in ("p99", "max"):
                values = outcome[(experiment, period, name, statistic)]
                real_value = real_metrics[period][f"{METRIC_PREFIX[name]}_{statistic}"]
                rows.append(
                    {
                        "experiment": experiment, "period": period, "quantity": name, "statistic": statistic,
                        **ra.real_versus_shifted(real_value, values), **ra.summarize_draws(values),
                        **{
                            (f"convergence_{k}" if (before, after) == CONVERGENCE_WINDOWS[draws][0] else f"convergence_{before}_{after}_{k}"): v
                            for before, after in CONVERGENCE_WINDOWS[draws]
                            for k, v in ra.documented_convergence(values, before, after).items()
                        },
                        "path": ra.convergence_path(values, tuple(range(25, draws + 1, 25))),
                    }
                )
    paired = []
    for label, first, second, matched in (
        ("top10_fixed_minus_whole_day", "top10_fixed", "whole_day", "matched: identical whole-day offsets for all non-top-10 accounts"),
        ("whole_day_minus_random_minute", "whole_day", "random_minute", "coupled: random-minute offset = same whole-day offset + independent within-day term"),
        ("within_week_minus_whole_day", "within_week", "whole_day", "NOT matched: independent offset streams; per-draw pairing is by index only"),
    ):
        for name in QUANTITIES:
            for statistic in ("p99", "max"):
                paired.append(
                    {
                        "contrast": label, "pairing": matched, "quantity": name, "statistic": statistic,
                        **ra.paired_differences(outcome[(first, "full", name, statistic)], outcome[(second, "full", name, statistic)]),
                    }
                )
    real_rows = [{"period": period, **metrics} for period, metrics in real_metrics.items()]

    flat_fields = [k for k in rows[0] if k != "path"]
    with (analysis / "summary_by_experiment.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=flat_fields)
        writer.writeheader()
        writer.writerows({k: row[k] for k in flat_fields} for row in rows)
    with (analysis / "paired_contrasts.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(paired[0]))
        writer.writeheader()
        writer.writerows(paired)
    with (analysis / "convergence_path.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["experiment", "period", "quantity", "statistic", "n", "mean", "sd", "mcse_mean"])
        for row in rows:
            for point in row["path"]:
                writer.writerow([row["experiment"], row["period"], row["quantity"], row["statistic"], point["n"], point["mean"], point["sd"], point["mcse_mean"]])
    pq.write_table(all_statistics, analysis / "all_draw_statistics.parquet", compression="zstd")
    _markdown_tables(analysis / "result_tables.md", rows, paired, draws)

    _figures(analysis, outcome, real_metrics, draws)

    results = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "run_directory": str(paths.root),
        "run_identity_sha256": manifest["run_identity_sha256"],
        "validation": {"passed": not failures, "failures": failures, "checks": checks},
        "real_metrics": real_rows,
        "summary": rows,
        "paired": paired,
        "se_change_pct_implied_by_n_alone": {f"{b}->{a}": ra.expected_se_change_pct_for_stable_sd(b, a) for b, a in CONVERGENCE_WINDOWS[draws]},
        "convergence_windows": [list(w) for w in CONVERGENCE_WINDOWS[draws]],
        "analysis_seconds": time.monotonic() - started,
        "analysis_measured_peak_rss_bytes": measured_peak_rss_bytes(),
    }
    atomic_write_json(analysis / "results.json", results)
    outputs = sorted(p for p in analysis.iterdir() if p.is_file() and p.name != "analysis_manifest.json")
    atomic_write_json(
        analysis / "analysis_manifest.json",
        {"files": {p.name: {"sha256": sha256_file(p), "size_bytes": p.stat().st_size} for p in outputs}, "validation_passed": not failures},
    )
    print(json.dumps({"validation_passed": not failures, "failures": failures}, indent=2))
    return 0 if not failures else 1


def _markdown_tables(path: Path, rows: list[dict], paired: list[dict], draws: int = 100) -> None:
    """Human-readable tables; tokens in millions per minute, requests per minute."""
    def scale(quantity: str, value: float) -> str:
        return f"{value / 1e6:,.3f}" if quantity != "requests" else f"{value:,.1f}"

    lines = [
        f"# Step 3 randomization results (descriptive; seed 42, {draws} draws)",
        "",
        "Tokens in millions per minute; requests per minute. reduction % = 100(real - mean)/real; "
        "excess % = 100(real - mean)/mean. Percentiles are order statistics x_(ceil(q n)).",
        "",
        "| Experiment | Period | Quantity | Stat | Real | Mean | Median | SD | P5 | P95 | MCSE | Real - mean | Reduction % of real | Excess % over shifted | Documented rule met |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in rows:
        q = row["quantity"]
        lines.append(
            f"| {row['experiment']} | {row['period']} | {q} | {row['statistic']} | {scale(q, row['real'])} | {scale(q, row['mean'])} | "
            f"{scale(q, row['median_midpoint'])} | {scale(q, row['sd'])} | {scale(q, row['p5'])} | {scale(q, row['p95'])} | "
            f"{scale(q, row['mcse_mean'])} | {scale(q, row['real_minus_mean_shifted'])} | {row['reduction_pct_of_real']:.2f} | "
            f"{row['excess_pct_over_shifted']:.2f} | {row['convergence_documented_rule_met']} |"
        )
    lines += [
        "",
        "## Per-draw paired differences",
        "",
        "| Contrast | Pairing | Quantity | Stat | Mean | SD | MCSE | P5 | P95 | Draws +/0/- |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---|",
    ]
    for row in paired:
        q = row["quantity"]
        lines.append(
            f"| {row['contrast']} | {row['pairing'].split(':')[0]} | {q} | {row['statistic']} | {scale(q, row['mean'])} | {scale(q, row['sd'])} | "
            f"{scale(q, row['mcse_mean'])} | {scale(q, row['p5'])} | {scale(q, row['p95'])} | "
            f"{row['draws_positive']}/{row['draws_zero']}/{row['draws_negative']} |"
        )
    marks = list(range(25, draws + 1, 25))
    before, after = CONVERGENCE_WINDOWS[draws][0]
    lines += ["", f"## Convergence path (mean ± MCSE) at {'/'.join(map(str, marks))} draws", "",
              "| Experiment | Period | Quantity | Stat | " + " | ".join(f"n={m}" for m in marks)
              + f" | Mean change {before}→{after} % | SE change {before}→{after} % | Rule met |",
              "|---|---|---|---|" + "---|" * len(marks) + "---:|---:|---|"]
    for row in rows:
        q = row["quantity"]
        cells = " | ".join(f"{scale(q, p['mean'])} ± {scale(q, p['mcse_mean'])}" for p in row["path"])
        lines.append(
            f"| {row['experiment']} | {row['period']} | {q} | {row['statistic']} | {cells} | "
            f"{row['convergence_mean_change_pct_of_100_draw_mean']:.3f} | {row['convergence_se_change_pct']:.1f} | {row['convergence_documented_rule_met']} |"
        )
    path.write_text("\n".join(lines) + "\n")


def _figures(analysis: Path, outcome: dict, real_metrics: dict, draws: int = 100) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    series = "#257de0"
    ink, muted, grid = "#191919", "#666666", "#e6e6e6"
    plt.rcParams.update({"font.size": 9, "axes.edgecolor": muted, "axes.labelcolor": ink, "xtick.color": muted, "ytick.color": muted})
    experiments = [("whole_day", "Whole-day rotation"), ("top10_fixed", "Top-10 fixed"), ("random_minute", "Random-minute"), ("within_week", "Within-week")]

    for statistic, label in (("p99", "p99"), ("max", "maximum")):
        figure, axes = plt.subplots(1, 2, figsize=(10, 3.6))
        for axis, (name, title) in zip(axes, (("input", "Input tokens"), ("output", "Output tokens"))):
            real_value = real_metrics["full"][f"{METRIC_PREFIX[name]}_{statistic}"] / 1e6
            rng = np.random.default_rng(0)  # jitter only, for display
            for row, (experiment, experiment_label) in enumerate(experiments):
                values = np.array(outcome[(experiment, "full", name, statistic)]) / 1e6
                axis.scatter(values, row + rng.uniform(-0.18, 0.18, len(values)), s=10, color=series, alpha=0.55, linewidths=0)
                axis.plot([values.mean()] * 2, [row - 0.3, row + 0.3], color=ink, linewidth=2)
            axis.axvline(real_value, color=muted, linestyle="--", linewidth=1.5)
            axis.text(real_value, len(experiments) - 0.45, " real", color=ink, va="bottom", ha="left")
            axis.set_yticks(range(len(experiments)), [e[1] for e in experiments])
            axis.invert_yaxis()
            axis.set_xlabel(f"{label} demand, million tokens per minute")
            axis.set_title(title, color=ink, loc="left")
            axis.grid(axis="x", color=grid, linewidth=0.8)
            axis.set_axisbelow(True)
            for spine in ("top", "right"):
                axis.spines[spine].set_visible(False)
        figure.suptitle(f"Full-window {label}: {draws} shifted draws (dots, bar = mean) vs real workload (dashed)", color=ink, x=0.01, ha="left")
        figure.tight_layout()
        figure.savefig(analysis / f"figure_{statistic}_distribution.png", dpi=160)
        plt.close(figure)

    figure, axes = plt.subplots(2, 4, figsize=(12, 5), sharex=True)
    for column, (experiment, experiment_label) in enumerate(experiments):
        for row_index, name in enumerate(("input", "output")):
            axis = axes[row_index][column]
            values = np.array(outcome[(experiment, "full", name, "p99")]) / 1e6
            n = np.arange(1, len(values) + 1)
            means = np.cumsum(values) / n
            se = np.array([values[:k].std(ddof=1) / math.sqrt(k) if k > 1 else np.nan for k in n])
            axis.fill_between(n, means - 2 * se, means + 2 * se, color=series, alpha=0.18, linewidth=0)
            axis.plot(n, means, color=series, linewidth=2)
            for mark in range(25, draws + 1, 25):
                axis.axvline(mark, color=grid, linewidth=0.8, zorder=0)
            axis.set_title(f"{experiment_label}\n{'input' if name == 'input' else 'output'} p99", color=ink, loc="left", fontsize=9)
            for spine in ("top", "right"):
                axis.spines[spine].set_visible(False)
            if row_index == 1:
                axis.set_xlabel("draws")
            if column == 0:
                axis.set_ylabel("running mean, M tokens/min")
    figure.suptitle("Running Monte Carlo mean of shifted p99 with ±2 standard-error band", color=ink, x=0.01, ha="left")
    figure.tight_layout()
    figure.savefig(analysis / "figure_convergence_p99.png", dpi=160)
    plt.close(figure)

    figure, axes = plt.subplots(1, 2, figsize=(10, 3.2))
    for axis, (name, title) in zip(axes, (("input", "Input-token p99"), ("output", "Output-token p99"))):
        labels = []
        for row, (period, period_label) in enumerate((("first_half", "Days 0–6"), ("second_half", "Days 7–13"), ("full", "Full 14 days"))):
            values = np.array(outcome[("within_week", period, name, "p99")]) / 1e6
            axis.scatter(values, np.full(len(values), row) + np.random.default_rng(row).uniform(-0.18, 0.18, len(values)), s=10, color=series, alpha=0.55, linewidths=0)
            real_value = real_metrics[period][f"{METRIC_PREFIX[name]}_p99"] / 1e6
            axis.plot([real_value] * 2, [row - 0.32, row + 0.32], color=muted, linestyle="--", linewidth=1.5)
            labels.append(period_label)
        axis.set_yticks(range(3), labels)
        axis.invert_yaxis()
        axis.set_title(title, color=ink, loc="left")
        axis.set_xlabel("million tokens per minute")
        axis.grid(axis="x", color=grid, linewidth=0.8)
        for spine in ("top", "right"):
            axis.spines[spine].set_visible(False)
    figure.suptitle(f"Within-week rotation by period: {draws} shifted draws (dots) vs real workload (dashed)", color=ink, x=0.01, ha="left")
    figure.tight_layout()
    figure.savefig(analysis / "figure_within_week_halves_p99.png", dpi=160)
    plt.close(figure)


if __name__ == "__main__":
    raise SystemExit(main())
