"""Launch, resume, or inspect Step 5 B2 local token filtering of the round-2 blocks.

Local only: reads the six validated block sources of the completed round-2
acquisition run; never accesses the network.  Status and results are durable
files under ``--run-dir`` (inside the Git-excluded ``outputs/step_5_round2_b2/``).

    .venv/bin/python scripts/run_step_5_b2_filtering.py status --run-dir outputs/step_5_round2_b2/<name> --verify
    .venv/bin/python scripts/run_step_5_b2_filtering.py run --run-dir outputs/step_5_round2_b2/<name> --confirm-approved-b2
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import machine_state  # noqa: E402
from src.checkpointed_rotation import sha256_file  # noqa: E402
from src.round2_filtering import B2Block, B2Config, read_status, run_b2  # noqa: E402

WORKSPACE = Path(__file__).resolve().parents[1]
PLAN_PATH = WORKSPACE / "plans" / "step_5_round2_42day_extract_plan.json"
LOCKED_PLAN_SHA256 = "1db5e8804751da0b9e26b6a0d07969b0dfb42ff1bfddd833e350ba4ee495a3eb"
ACQUISITION_RUN = WORKSPACE / "outputs" / "step_5_round2_extract" / "round2_42day_20261206"
EXPECTED_OFFERED_REQUESTS = 224_919_899
RUNS_ROOT = WORKSPACE / "outputs" / "step_5_round2_b2"
CHUTE_ID = "154ad01c-a431-5744-83c8-651215124360"


def _run_directory(text: str) -> Path:
    path = Path(text).resolve()
    if RUNS_ROOT.resolve() not in path.parents:
        raise argparse.ArgumentTypeError(f"run directory must be inside the Git-excluded {RUNS_ROOT}")
    return path


def build_config(with_gate: bool) -> B2Config:
    if sha256_file(PLAN_PATH) != LOCKED_PLAN_SHA256:
        raise SystemExit("locked acquisition plan checksum mismatch")
    complete = json.loads((ACQUISITION_RUN / "DATASET_COMPLETE.json").read_text())
    if complete["plan_sha256"] != LOCKED_PLAN_SHA256 or complete["totals"]["request_count"] != EXPECTED_OFFERED_REQUESTS:
        raise SystemExit("acquisition completion record does not match the approved dataset")
    blocks = []
    for entry in complete["blocks"]:
        manifest = json.loads((ACQUISITION_RUN / "blocks" / entry["block_id"] / "manifest.json").read_text())
        if manifest["artifact"]["sha256"] != entry["source_sha256"]:
            raise SystemExit(f"{entry['block_id']}: manifest and completion record disagree")
        summary = manifest["validation"]["summary"]
        blocks.append(B2Block(
            block_id=entry["block_id"],
            start=datetime.fromisoformat(manifest["block"]["start_inclusive"]),
            end=datetime.fromisoformat(manifest["block"]["end_exclusive"]),
            source_path=ACQUISITION_RUN / "blocks" / entry["block_id"] / "source.parquet",
            source_sha256=entry["source_sha256"],
            source_rows=entry["rows"],
            source_it_valid_sum=summary["it_valid_sum"],
            source_ot_valid_sum=summary["ot_valid_sum"],
        ))
    gate = None
    if with_gate:
        def gate(block: B2Block):
            outputs_high = int(block.source_rows * 40)  # derivatives well below 40 B/request (round 1: ~13 B per offered request each)
            return machine_state.check(machine_state.MachineGate(
                min_available_bytes=int(2.5 * 2**30),
                min_free_disk_bytes=outputs_high + 30_000_000_000 + 10_000_000_000,
                disk_path=str(RUNS_ROOT),
                duplicate_patterns=("run_step_5_b2_filtering.py run", "run_step_5_blockwise_extraction.py run"),
                exclude_pid=os.getpid(),
            ))
    return B2Config(
        chute_id=CHUTE_ID,
        rehash_round=2,
        blocks=blocks,
        acquisition_plan_sha256=LOCKED_PLAN_SHA256,
        acquisition_run_identity_sha256=complete["run_identity_sha256"],
        machine_gate=gate,
        pressure_reader=machine_state.pressure_level,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--run-dir", type=_run_directory, required=True)
    run.add_argument("--blocks", nargs="+", default=None)
    run.add_argument("--confirm-approved-b2", action="store_true")
    status = commands.add_parser("status")
    status.add_argument("--run-dir", type=_run_directory, required=True)
    status.add_argument("--verify", action="store_true")
    arguments = parser.parse_args(argv)
    if arguments.command == "status":
        print(json.dumps(read_status(arguments.run_dir, build_config(False), arguments.verify), indent=2, default=str))
        return 0
    if not arguments.confirm_approved_b2:
        parser.error("refusing to run without --confirm-approved-b2")
    RUNS_ROOT.mkdir(parents=True, exist_ok=True)
    result = run_b2(build_config(True), arguments.run_dir, approved_blocks=arguments.blocks)
    print(json.dumps(result, indent=2, default=str))  # informational; durable status is in the run directory
    return 0 if result["state"] in ("b2_complete", "approved_blocks_completed") else 3


if __name__ == "__main__":
    raise SystemExit(main())
