"""Launch, resume, or inspect the single-process checkpointed Step 3 rotation run.

Empirical use requires prior user approval.  This script reads only the approved
primary ``it <= 131072`` account-minute derivative; it never accesses remote
data or the request-level source.  All results, status, heartbeats, failure
reports, and crash tracebacks are written under ``--run-dir``.  Nothing that
matters is sent to stdout, so a lost terminal or execution-harness handle does
not lose results.  See ``research_notes.md`` (Step 3b) for launch instructions.

Examples (do not run without approval)::

    .venv/bin/python scripts/run_step_3_checkpointed_randomization.py status --run-dir outputs/step_3_runs/<name> --verify
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.checkpointed_rotation import RunnerConfig, read_run_status, run_checkpointed_rotation


WORKSPACE = Path(__file__).resolve().parents[1]
DERIVATIVE_PATH = WORKSPACE / "outputs" / "step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet"
EXPECTED_SHA256 = "5fe7a63403b901ad87329483390bda627212abedfc08691b7d3e323d0e746e91"
WINDOW_START = datetime(1970, 1, 29)
WINDOW_END = datetime(1970, 2, 12)
RUNS_ROOT = WORKSPACE / "outputs" / "step_3_runs"


def _run_directory(text: str) -> Path:
    path = Path(text).resolve()
    if RUNS_ROOT.resolve() not in path.parents:
        raise argparse.ArgumentTypeError(f"run directory must be inside the Git-excluded {RUNS_ROOT}")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="start or resume the empirical run (requires approval)")
    run.add_argument("--run-dir", type=_run_directory, required=True)
    run.add_argument("--target-draws", type=int, required=True)
    run.add_argument("--master-seed", type=int, required=True, help="approved master seed; no default is provided")
    run.add_argument("--per-draw-hard-timeout-seconds", type=float, default=900.0)
    run.add_argument("--run-deadline-seconds", type=float, default=None)
    run.add_argument("--max-new-draws", type=int, default=None)
    run.add_argument(
        "--confirm-approved-empirical-run",
        action="store_true",
        help="required: confirms the user approved this empirical execution",
    )

    status = commands.add_parser("status", help="read durable status files; never starts computation")
    status.add_argument("--run-dir", type=_run_directory, required=True)
    status.add_argument("--verify", action="store_true", help="re-validate every checkpoint checksum and statistic")

    arguments = parser.parse_args(argv)
    if arguments.command == "status":
        print(json.dumps(read_run_status(arguments.run_dir, verify=arguments.verify), indent=2, sort_keys=True, default=str))
        return 0

    if not arguments.confirm_approved_empirical_run:
        parser.error("refusing to start an empirical run without --confirm-approved-empirical-run")
    config = RunnerConfig(
        derivative_path=DERIVATIVE_PATH,
        expected_derivative_sha256=EXPECTED_SHA256,
        window_start=WINDOW_START,
        window_end=WINDOW_END,
        master_seed=arguments.master_seed,
        per_draw_hard_timeout_seconds=arguments.per_draw_hard_timeout_seconds,
        run_deadline_seconds=arguments.run_deadline_seconds,
    )
    result = run_checkpointed_rotation(
        config, arguments.run_dir, target_draws=arguments.target_draws, max_new_draws=arguments.max_new_draws
    )
    # Informational only: the authoritative record is RUN_COMPLETE.json / run_status.json.
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result["state"] == "completed" else 3


if __name__ == "__main__":
    raise SystemExit(main())
