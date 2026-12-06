"""Launch, resume, subdivide, or inspect the Step 5 round-2 block-wise extraction.

Real-data use requires separate user approval of B1 and of the exact blocks.
Every result, status, heartbeat, HTTP log, failure report and crash traceback is
written under ``--run-dir`` (inside the Git-excluded ``outputs/step_5_round2_extract/``);
completion never depends on stdout or a live terminal/agent session.

Examples (do not run without approval)::

    .venv/bin/python scripts/run_step_5_blockwise_extraction.py status --run-dir outputs/step_5_round2_extract/<name> --verify
    .venv/bin/python scripts/run_step_5_blockwise_extraction.py run --run-dir outputs/step_5_round2_extract/<name> \\
        --approved-blocks b1 --confirm-approved-acquisition
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.blockwise_extraction import (  # noqa: E402
    ExtractionConfig,
    load_locked_plan,
    read_run_status,
    record_subdivision,
    run_blockwise_extraction,
)

WORKSPACE = Path(__file__).resolve().parents[1]
PLAN_PATH = WORKSPACE / "plans" / "step_5_round2_42day_extract_plan.json"
LOCKED_PLAN_SHA256 = "1db5e8804751da0b9e26b6a0d07969b0dfb42ff1bfddd833e350ba4ee495a3eb"
EXPECTED_RECONCILIATION = {
    "unique_overlapping_row_groups": 727,
    "single_pass_projected_compressed_bytes": 11_063_646_933,
    "block_total_projected_compressed_bytes": 11_139_993_578,
    "boundary_reread_bytes": 76_346_645,
}
RUNS_ROOT = WORKSPACE / "outputs" / "step_5_round2_extract"


def _run_directory(text: str) -> Path:
    path = Path(text).resolve()
    if RUNS_ROOT.resolve() not in path.parents:
        raise argparse.ArgumentTypeError(f"run directory must be inside the Git-excluded {RUNS_ROOT}")
    return path


def source_locations(plan: dict) -> dict[int, str]:
    base = f"https://huggingface.co/datasets/{plan['dataset_repository']}/resolve/{plan['dataset_revision']}"
    return {item["shard"]: f"{base}/{item['path']}?download=true" for item in plan["shard_files"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="extract approved blocks (requires approval)")
    run.add_argument("--run-dir", type=_run_directory, required=True)
    run.add_argument("--approved-blocks", nargs="+", required=True, help="explicitly approved block IDs, e.g. b1 (a parent ID covers its sub-blocks)")
    run.add_argument("--confirm-approved-acquisition", action="store_true")
    status = commands.add_parser("status", help="read durable status; never starts computation")
    status.add_argument("--run-dir", type=_run_directory, required=True)
    status.add_argument("--verify", action="store_true")
    subdivide = commands.add_parser("subdivide", help="record a transparent subdivision before a block is extracted")
    subdivide.add_argument("--run-dir", type=_run_directory, required=True)
    subdivide.add_argument("--block", required=True)
    subdivide.add_argument("--boundaries", nargs="+", required=True, help="interior minute-aligned timestamps, e.g. '1970-03-24 12:00:00'")
    subdivide.add_argument("--reason", required=True)
    arguments = parser.parse_args(argv)

    plan, plan_sha = load_locked_plan(PLAN_PATH, LOCKED_PLAN_SHA256, expected_reconciliation=EXPECTED_RECONCILIATION)
    if arguments.command == "status":
        print(json.dumps(read_run_status(arguments.run_dir, plan=plan, verify=arguments.verify), indent=2, sort_keys=True, default=str))
        return 0
    if arguments.command == "subdivide":
        entries = record_subdivision(arguments.run_dir, plan, plan_sha, arguments.block, [datetime.fromisoformat(item) for item in arguments.boundaries], arguments.reason)
        print(json.dumps([{key: entry[key] for key in ("block_id", "start_inclusive", "end_exclusive", "row_group_ranges", "exact_projected_compressed_bytes", "subdivision_additional_reread_bytes_total")} for entry in entries], indent=2))
        return 0
    if not arguments.confirm_approved_acquisition:
        parser.error("refusing to access trace data without --confirm-approved-acquisition")
    config = ExtractionConfig(
        plan_path=PLAN_PATH,
        expected_plan_sha256=LOCKED_PLAN_SHA256,
        source_locations=source_locations(plan),
        remote=True,
        expected_reconciliation=EXPECTED_RECONCILIATION,
    )
    result = run_blockwise_extraction(config, arguments.run_dir, approved_blocks=arguments.approved_blocks)
    # Informational only; the authoritative record is the run directory.
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result["state"] in ("approved_blocks_completed", "dataset_complete") else 3


if __name__ == "__main__":
    raise SystemExit(main())
