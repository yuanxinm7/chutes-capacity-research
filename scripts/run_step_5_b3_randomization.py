"""Describe, launch, resume, or inspect the Step 5 B3 round-2 rotation runs.

Empirical use requires prior user approval (B3a implemented and synthetically
validated these runs; it did not execute them).  Local only: reads the
validated B2 derivatives; never accesses the network.  Windows, master seeds,
experiments, the regime partition and the dominant account are fixed here and
cannot be overridden from the command line.  Research runs live under the
Git-excluded ``outputs/step_5_round2_b3/``; performance-pilot runs must use
``--pilot`` and live under the separate ``outputs/step_5_round2_b3_pilot/``.

    .venv/bin/python scripts/run_step_5_b3_randomization.py describe --window w1
    .venv/bin/python scripts/run_step_5_b3_randomization.py status --run-dir outputs/step_5_round2_b3/<name> --verify
    # only after approval:
    .venv/bin/python scripts/run_step_5_b3_randomization.py run --window w1 --run-dir outputs/step_5_round2_b3/<name> \\
        --target-draws 100 --confirm-approved-empirical-run
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, replace
from datetime import datetime
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import expanded_rotation as er  # noqa: E402
from src import machine_state  # noqa: E402
from src.checkpointed_rotation import RunnerConfig  # noqa: E402

WORKSPACE = Path(__file__).resolve().parents[1]
B2_RUN = WORKSPACE / "outputs" / "step_5_round2_b2" / "round2_42day_b2_20261206"
B2_COMPLETE_SHA256 = "2f02e3282e54c5462426666dc276fd4cdb42fb886886e376622d25c44a6b42ec"
RUNS_ROOT = WORKSPACE / "outputs" / "step_5_round2_b3"
PILOT_ROOT = WORKSPACE / "outputs" / "step_5_round2_b3_pilot"

DOMINANT_ACCOUNT = "u2_0081968"
REGIME = er.RegimePartition(
    transition_start=datetime(1970, 3, 31),
    transition_end=datetime(1970, 4, 1),
    observed_discontinuity="account-population discontinuity observed between 1970-03-31 11:28 and 11:29 (B2)",
)
FOURTEEN_DAY = ("whole_day", "top10_fixed", "random_minute", "within_week")
WINDOWS: dict[str, tuple[er.WindowSpec, tuple[str, ...]]] = {
    "w1": (
        er.WindowSpec("w1", datetime(1970, 3, 21), datetime(1970, 4, 4), 5201,
                      FOURTEEN_DAY + ("regime_whole_day", "whole_day_cap163840"), regime=REGIME),
        ("b1", "b2"),
    ),
    "w2": (er.WindowSpec("w2", datetime(1970, 4, 4), datetime(1970, 4, 18), 5202, FOURTEEN_DAY + ("whole_day_cap163840",)), ("b3", "b4")),
    "w3": (er.WindowSpec("w3", datetime(1970, 4, 18), datetime(1970, 5, 2), 5203, FOURTEEN_DAY + ("whole_day_cap163840",)), ("b5", "b6")),
    "full_42d": (
        er.WindowSpec(
            "full_42d", datetime(1970, 3, 21), datetime(1970, 5, 2), 5242,
            ("whole_day", "within_week", "regime_whole_day", "dominant_fixed_whole_day",
             "dominant_fixed_regime_whole_day", "whole_day_cap163840", "regime_whole_day_cap163840"),
            regime=REGIME, dominant_account=DOMINANT_ACCOUNT,
        ),
        ("b1", "b2", "b3", "b4", "b5", "b6"),
    ),
}
DERIVATIVE_FILES = {
    "primary": "primary_cap_131072_account_minute_tokens.parquet",
    "sensitivity": "sensitivity_cap_163840_account_minute_tokens.parquet",
    "offered": "offered_account_minute_demand.parquet",
}
GIB = 2**30
# Performance-pilot draws use different master seeds, so a pilot draw is never one of the research draws
# and its identity can never be combined with a research run (the runner rejects mismatched identities).
PILOT_SEED_OFFSET = 1_000_000
ESTIMATED_OUTPUT_BYTES_PER_DRAW = 10 * 10**6
# Projected DuckDB temp use.  B3b measured a setup-phase (identity build) peak of 1.21 GB
# (full 42-day window; 0.54 GB W1, 0 W2) and no temp use during draws, so the fixed
# planning estimate is that observed peak rounded up (it replaced the 0.27 GB engine default).
# It is compared with the unchanged 27 GB review threshold; the 30 GB DuckDB limit is unchanged.
PROJECTED_TEMP_FIXED_BYTES = int(1.25 * 10**9)


def sources_for(blocks: tuple[str, ...], b2_run: Path = B2_RUN) -> er.SourceFiles:
    """Block derivative files with expected checksums from each block's B2 manifest."""
    expected: dict[str, str] = {}
    files: dict[str, list[Path]] = {kind: [] for kind in DERIVATIVE_FILES}
    for block in blocks:
        manifest = json.loads((b2_run / "blocks" / block / "manifest.json").read_text())
        for kind, name in DERIVATIVE_FILES.items():
            path = (b2_run / "blocks" / block / name).resolve()
            files[kind].append(path)
            expected[str(path)] = manifest["files"][name]["sha256"]
    return er.SourceFiles(tuple(files["primary"]), tuple(files["sensitivity"]), tuple(files["offered"]), expected)


def _run_directory(text: str) -> Path:
    path = Path(text).resolve()
    if RUNS_ROOT.resolve() not in path.parents and PILOT_ROOT.resolve() not in path.parents:
        raise argparse.ArgumentTypeError(f"run directory must be inside {RUNS_ROOT} or {PILOT_ROOT}")
    return path


def pilot_spec(spec: er.WindowSpec) -> er.WindowSpec:
    return replace(spec, name=f"{spec.name}_performance_pilot", master_seed=spec.master_seed + PILOT_SEED_OFFSET)


def describe(window: str) -> dict:
    spec, blocks = WINDOWS[window]
    layout = er.window_layout(spec)
    return {
        "window": asdict(spec) | {"start": spec.start.isoformat(), "end": spec.end.isoformat()},
        "blocks": list(blocks),
        "layout": asdict(layout),
        "streams": list(er.needed_streams(spec, layout)),
        "expected_groups": er.expected_groups(spec, layout),
        "real_periods": list(er.real_periods(spec, layout)),
    }


def build_config(spec: er.WindowSpec, sources: er.SourceFiles, run_dir: Path, target_draws: int, timeout: float) -> RunnerConfig:
    disk_needed = 30 * 10**9 + 10 * 10**9 + target_draws * ESTIMATED_OUTPUT_BYTES_PER_DRAW
    gate = machine_state.MachineGate(
        min_available_bytes=int(2.5 * GIB),
        min_free_disk_bytes=disk_needed,
        disk_path=str(run_dir.parent),
        duplicate_patterns=("run_step_5_b3_randomization.py run", "run_step_5_b2_filtering.py run",
                            "run_step_5_blockwise_extraction.py", "run_step_3_checkpointed_randomization.py run"),
        exclude_pid=os.getpid(),
    )
    return RunnerConfig(
        derivative_path=sources.primary[0],  # informational for this engine; the engine identity is authoritative
        window_start=spec.start,
        window_end=spec.end,
        master_seed=spec.master_seed,
        per_draw_hard_timeout_seconds=timeout,
        rss_review_bytes=4 * GIB,
        rss_hard_stop_bytes=6 * GIB,
        preflight=lambda: machine_state.check(gate),
        pressure_reader=machine_state.pressure_level,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    show = commands.add_parser("describe", help="print the fixed window design; reads no data")
    show.add_argument("--window", choices=sorted(WINDOWS), required=True)
    run = commands.add_parser("run", help="start or resume an empirical run (requires approval)")
    run.add_argument("--window", choices=sorted(WINDOWS), required=True)
    run.add_argument("--run-dir", type=_run_directory, required=True)
    run.add_argument("--target-draws", type=int, required=True)
    run.add_argument("--max-new-draws", type=int, default=None)
    run.add_argument("--per-draw-hard-timeout-seconds", type=float, default=1800.0)
    run.add_argument("--pilot", action="store_true", help="performance pilot: run directory must be under the pilot root")
    run.add_argument("--confirm-approved-empirical-run", action="store_true")
    status = commands.add_parser("status", help="read durable status files; never starts computation")
    status.add_argument("--run-dir", type=_run_directory, required=True)
    status.add_argument("--verify", action="store_true")
    arguments = parser.parse_args(argv)

    if arguments.command == "describe":
        print(json.dumps(describe(arguments.window), indent=2, default=str))
        return 0
    if arguments.command == "status":
        print(json.dumps(er.read_status(arguments.run_dir, verify=arguments.verify), indent=2, sort_keys=True, default=str))
        return 0
    if not arguments.confirm_approved_empirical_run:
        parser.error("refusing to start an empirical run without --confirm-approved-empirical-run")
    root = PILOT_ROOT if arguments.pilot else RUNS_ROOT
    if root.resolve() not in arguments.run_dir.parents:
        parser.error(f"{'pilot' if arguments.pilot else 'research'} runs must live under {root}")
    from src.checkpointed_rotation import sha256_file

    if sha256_file(B2_RUN / "B2_COMPLETE.json") != B2_COMPLETE_SHA256:
        parser.error("B2 completion record does not match the approved B2 run")
    spec, blocks = WINDOWS[arguments.window]
    if arguments.pilot:
        spec = pilot_spec(spec)
    sources = sources_for(blocks)
    arguments.run_dir.mkdir(parents=True, exist_ok=True)
    engine = er.ExpandedRotationEngine(spec, sources, projected_temp_fixed_bytes=PROJECTED_TEMP_FIXED_BYTES)
    config = build_config(spec, sources, arguments.run_dir, arguments.target_draws, arguments.per_draw_hard_timeout_seconds)
    result = er.run(engine, config, arguments.run_dir, target_draws=arguments.target_draws,
                    max_new_draws=arguments.max_new_draws)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result["state"] == "completed" else 3


if __name__ == "__main__":
    raise SystemExit(main())
