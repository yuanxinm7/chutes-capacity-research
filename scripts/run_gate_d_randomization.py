"""Step 6 Gate D replication runs for the Gate C candidates (R3 seed 5301, R4 seed 5401).

Reuses, unchanged, the B3 expanded-rotation engine (``src/expanded_rotation.py``), the
checkpointed runner and its safeguards, the independent validator
(``src/b3_validation.py``), the round-2 analysis helpers and the prospective convergence
criterion (``src/b3_convergence.py``).  Only the window specifications, the derivative
paths (the Gate D B2 runs) and the validation reference (Gate D minute grids and the
Gate D conservation report) differ.

Experiments per candidate (the round-2 14-day design): whole_day, top10_fixed,
random_minute, within_week and the matched whole_day_cap163840 sensitivity (same draws'
offsets, hence in the same run).  Draws are never extended automatically.

    .venv/bin/python scripts/run_gate_d_randomization.py describe --candidate r3
    .venv/bin/python scripts/run_gate_d_randomization.py run --candidate r3 --target-draws 100 --confirm-approved-empirical-run
    .venv/bin/python scripts/run_gate_d_randomization.py validate --candidate r3 --draws 100 --reproduce-draws 0 99
    .venv/bin/python scripts/run_gate_d_randomization.py analyze --draws 100
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import sys

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import numpy as np  # noqa: E402

from src import b3_validation as validation  # noqa: E402
from src import expanded_rotation as er  # noqa: E402
from src import gate_d  # noqa: E402
from src import machine_state  # noqa: E402
from src.checkpointed_rotation import RunnerConfig, sha256_file  # noqa: E402


def _load(name: str, file: str):
    spec = importlib.util.spec_from_file_location(name, REPOSITORY / "scripts" / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


b3 = _load("b3_launcher", "run_step_5_b3_randomization.py")
b3_validator = _load("b3_validator", "validate_step_5_b3_run.py")
b3_analysis = _load("b3_analysis", "analyze_step_5_b3_results.py")

RUNS_ROOT = REPOSITORY / gate_d.GATE_D_ROOT / "randomization"
EXPERIMENTS = b3.FOURTEEN_DAY + ("whole_day_cap163840",)
CANDIDATE_ROUND = {"r3": 3, "r4": 4}


def spec_for(candidate: str) -> er.WindowSpec:
    cand = gate_d.CANDIDATES[CANDIDATE_ROUND[candidate]]
    return er.WindowSpec(candidate, datetime.fromisoformat(cand.window[0]), datetime.fromisoformat(cand.window[1]), cand.seed, EXPERIMENTS)


def b2_run(candidate: str) -> Path:
    path = gate_d.filtering_run_dir(CANDIDATE_ROUND[candidate], REPOSITORY)
    if not (path / "B2_COMPLETE.json").exists():
        raise SystemExit(f"{candidate}: Gate D B2 filtering is not complete")
    return path


def sources(candidate: str) -> er.SourceFiles:
    return b3.sources_for(("b1", "b2"), b2_run(candidate))


def run_dir(candidate: str) -> Path:
    return RUNS_ROOT / f"{candidate}_seed{gate_d.CANDIDATES[CANDIDATE_ROUND[candidate]].seed}"


def build_config(spec: er.WindowSpec, run_directory: Path, target_draws: int, timeout: float) -> RunnerConfig:
    """Identical to the B3 launcher's configuration, with this launcher added to the duplicate-process patterns."""
    gate = machine_state.MachineGate(
        min_available_bytes=int(2.5 * b3.GIB),
        min_free_disk_bytes=30 * 10**9 + 10 * 10**9 + target_draws * b3.ESTIMATED_OUTPUT_BYTES_PER_DRAW,
        disk_path=str(run_directory.parent),
        duplicate_patterns=("run_gate_d_randomization.py run", "run_step_5_b3_randomization.py run", "run_gate_d.py filter",
                            "run_step_5_b2_filtering.py run", "run_step_5_blockwise_extraction.py", "run_step_3_checkpointed_randomization.py run"),
        exclude_pid=os.getpid(),
    )
    return RunnerConfig(derivative_path=sources(spec.name).primary[0], window_start=spec.start, window_end=spec.end, master_seed=spec.master_seed,
                        per_draw_hard_timeout_seconds=timeout, rss_review_bytes=4 * b3.GIB, rss_hard_stop_bytes=6 * b3.GIB,
                        preflight=lambda: machine_state.check(gate), pressure_reader=machine_state.pressure_level)


def reference(con, candidate: str, spec: er.WindowSpec) -> validation.Reference:
    """Reference from the Gate D minute grids and the Gate D conservation report (independent of the B3 engine)."""
    layout = er.window_layout(spec)
    files = [b2_run(candidate) / "blocks" / b / "minute_grid.parquet" for b in ("b1", "b2")]
    grid = con.execute(
        f"""SELECT c131_requests, c131_it_tokens, c131_ot_tokens, c163_requests, c163_it_tokens, c163_ot_tokens,
                   offered_requests, jointly_missing_it_ot_requests, date_diff('minute', {er._ts(spec.start)}, minute_start) AS i
            FROM read_parquet({er._files(files)})
            WHERE minute_start >= {er._ts(spec.start)} AND minute_start < {er._ts(spec.end)} ORDER BY minute_start""").fetchnumpy()
    if not np.array_equal(grid["i"], np.arange(layout.minutes)):
        raise SystemExit("Gate D minute grid is incomplete for this window")
    report = json.loads((REPOSITORY / gate_d.GATE_D_ROOT / "reports" / f"round_{CANDIDATE_ROUND[candidate]}_conservation.json").read_text())
    if not report["all_conserved"]:
        raise SystemExit("conservation report does not pass")
    full = report["full_14d"]
    totals, scenarios = full["totals"], full["scenarios"]
    return validation.Reference(
        grid={"primary": {"request_count": grid["c131_requests"], "it_tokens_sum": grid["c131_it_tokens"], "ot_tokens_sum": grid["c131_ot_tokens"],
                          "offered_request_count": grid["offered_requests"], "missing_token_request_count": grid["jointly_missing_it_ot_requests"]},
              "sensitivity": {"request_count": grid["c163_requests"], "it_tokens_sum": grid["c163_it_tokens"], "ot_tokens_sum": grid["c163_ot_tokens"]}},
        totals={"primary": {"request_count": totals["c131_included_requests"], "it_tokens_sum": totals["c131_included_it_tokens"],
                            "ot_tokens_sum": totals["c131_included_ot_tokens"], "offered_request_count": totals["offered_requests"],
                            "missing_token_request_count": totals["jointly_missing_it_ot_requests"]},
                "sensitivity": {"request_count": totals["c163_included_requests"], "it_tokens_sum": totals["c163_included_it_tokens"],
                                "ot_tokens_sum": totals["c163_included_ot_tokens"]}},
        populations={"primary": scenarios["primary_cap_131072"]["distinct_eligible_accounts"],
                     "sensitivity": scenarios["sensitivity_cap_163840"]["distinct_eligible_accounts"],
                     "offered": full["distinct_offered_valid_accounts"]},
        zero_minutes={"primary_workload": scenarios["primary_cap_131072"]["zero_workload_minutes"], "offered": full["zero_offered_minutes"]},
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("describe", "run", "status", "validate"):
        p = sub.add_parser(name)
        p.add_argument("--candidate", choices=sorted(CANDIDATE_ROUND), required=True)
        if name == "run":
            p.add_argument("--target-draws", type=int, required=True)
            p.add_argument("--max-new-draws", type=int, default=None)
            p.add_argument("--per-draw-hard-timeout-seconds", type=float, default=1800.0)
            p.add_argument("--confirm-approved-empirical-run", action="store_true")
        if name == "status":
            p.add_argument("--verify", action="store_true")
        if name == "validate":
            p.add_argument("--draws", type=int, required=True)
            p.add_argument("--reproduce-draws", type=int, nargs="*", default=[])
    an = sub.add_parser("analyze")
    an.add_argument("--draws", type=int, default=100)
    args = parser.parse_args(argv)

    if args.command == "analyze":
        return analyze(args.draws)
    spec = spec_for(args.candidate)
    directory = run_dir(args.candidate)
    if args.command == "describe":
        layout = er.window_layout(spec)
        print(json.dumps({"window": asdict(spec) | {"start": spec.start.isoformat(), "end": spec.end.isoformat()}, "b2_run": str(b2_run(args.candidate)),
                          "run_dir": str(directory), "layout": asdict(layout), "streams": list(er.needed_streams(spec, layout)),
                          "expected_groups": er.expected_groups(spec, layout), "real_periods": list(er.real_periods(spec, layout))}, indent=2, default=str))
        return 0
    if args.command == "status":
        print(json.dumps(er.read_status(directory, verify=args.verify), indent=2, sort_keys=True, default=str))
        return 0
    if args.command == "validate":
        import duckdb

        con = duckdb.connect()
        con.execute("SET threads = 1")
        con.execute("SET memory_limit = '2GB'")
        temp = directory / "validation-duckdb-temp"
        temp.mkdir(exist_ok=True)
        con.execute(f"SET temp_directory = '{temp}'")
        con.execute("SET max_temp_directory_size = '30GB'")
        try:
            result = validation.validate_run(directory, spec, sources(args.candidate), reference(con, args.candidate, spec), expected_draws=args.draws, con=con)
        finally:
            con.close()
        if args.reproduce_draws:
            # the B3 validator's reproduce() calls its launcher's build_config; the same safeguards apply
            reproduced = b3_validator.reproduce(directory, spec, sources(args.candidate), args.draws, args.reproduce_draws)
            result["checks"].append({"check": "selected_draws_reproduce_byte_identically", "ok": all(i["ok"] for i in reproduced.values()),
                                     "basis": "runner_verification", "detail": reproduced})
            result["ok"] = all(i["ok"] for i in result["checks"])
            result["failed"] = [i["check"] for i in result["checks"] if not i["ok"]]
            result["n_checks"] = len(result["checks"])
        (directory / "independent_validation.json").write_text(json.dumps(result, indent=2, default=str))
        print(json.dumps({k: result[k] for k in ("window", "draws", "ok", "failed", "n_checks", "subset_sizes")}, default=str))
        return 0 if result["ok"] else 1
    if not args.confirm_approved_empirical_run:
        parser.error("refusing to start an empirical run without --confirm-approved-empirical-run")
    if args.target_draws != 100:
        parser.error("Gate D authorizes exactly 100 draws per candidate; extensions require approval")
    if args.candidate == "r4" and not (run_dir("r3") / "RUN_COMPLETE.json").exists():
        parser.error("candidates run sequentially: complete r3 first")
    directory.mkdir(parents=True, exist_ok=True)
    engine = er.ExpandedRotationEngine(spec, sources(args.candidate), projected_temp_fixed_bytes=b3.PROJECTED_TEMP_FIXED_BYTES)
    result = er.run(engine, build_config(spec, directory, args.target_draws, args.per_draw_hard_timeout_seconds), directory,
                    target_draws=args.target_draws, max_new_draws=args.max_new_draws)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result["state"] == "completed" else 3


def analyze(draws: int) -> int:
    import pandas as pd

    out = RUNS_ROOT / f"analysis_{draws}_draws"
    out.mkdir(parents=True, exist_ok=True)
    summaries, paired, conv, executions = [], [], {}, {}
    for candidate in ("r3", "r4"):
        directory = run_dir(candidate)
        status = er.read_status(directory, verify=True)
        if not (status["run_complete_verified"] and status["verified_valid_draws"] == list(range(draws))):
            raise SystemExit(f"{candidate}: run is not complete and verified")
        window = b3_analysis.load_window(directory, draws)
        summaries += b3_analysis.summary_rows(candidate, window)
        paired += b3_analysis.paired_rows(candidate, window)
        conv[candidate] = b3_analysis.convergence(candidate, window)
        executions[candidate] = b3_analysis.execution(candidate, directory, draws)
    pd.DataFrame(summaries).to_csv(out / "summary_by_experiment.csv", index=False)
    pd.DataFrame(paired).to_csv(out / "paired_contrasts.csv", index=False)
    (out / "convergence.json").write_text(json.dumps(conv, indent=2, default=str))
    (out / "execution.json").write_text(json.dumps(executions, indent=2, default=str))
    print(json.dumps({c: {"all_met": r["all_met"], "recommended_total_draws": r["recommended_total_draws"]} for c, r in conv.items()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
