"""Step 6 Gate C acquisition launcher (approved December 6, 2026).

Subcommands
-----------
``verify``    (local) checks both locked plans against the approved specification.
``run``       (remote; requires ``--confirm-approved-gate-c-acquisition``) executes the
              next approved blocks in the fixed order R3 b1 -> R3 b2 -> R4 b1 -> R4 b2,
              one extractor session per block; stops after R4 b1 for the recorded
              service-characterization decision.  Launch detached (``nohup caffeinate``);
              all records are durable under ``outputs/step_6_gate_c/acquisition/``.
``reconcile`` (local) re-runs the exact first-week reconciliation for one round.
``record-service-decision`` (local) records the reviewed round-4 b1 diagnostic decision.
``status``    (local) prints the driver status, per-round extractor status and next block.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from src import blockwise_extraction as bx  # noqa: E402
from src import gate_c_acquisition as gca  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("verify")
    run = sub.add_parser("run")
    run.add_argument("--confirm-approved-gate-c-acquisition", action="store_true")
    run.add_argument("--max-blocks", type=int, default=len(gca.SEQUENCE))
    rec = sub.add_parser("reconcile")
    rec.add_argument("--round", type=int, choices=(3, 4), required=True)
    dec = sub.add_parser("record-service-decision")
    dec.add_argument("--consistent", choices=("yes", "no"), required=True)
    dec.add_argument("--diagnostic", required=True)
    dec.add_argument("--rationale", required=True)
    sub.add_parser("status")
    args = parser.parse_args(argv)
    layout = gca.Layout(WORKSPACE)

    if args.command == "verify":
        out = {}
        for number in gca.APPROVED:
            plan, sha = gca.verify_candidate_plan(number, WORKSPACE)
            out[number] = {"plan_sha256": sha, "chute_id": plan["chute_id"], "rehash_round": plan["rehash_round"],
                           "window": [plan["window_start_inclusive"], plan["window_end_exclusive"]],
                           "block_hard_bytes": {b["block_id"]: gca.block_hard_bytes(plan, b["block_id"]) for b in plan["blocks"]}}
        print(json.dumps(out, indent=2))
        return 0
    if args.command == "status":
        status = {"driver": json.loads((layout.base / "driver_status.json").read_text()) if (layout.base / "driver_status.json").exists() else None,
                  "next_block": gca.next_block(layout), "combined_measured_http": gca.combined_measured_http(layout),
                  "rounds": {n: bx.read_run_status(layout.run_dir(n)) if layout.run_dir(n).exists() else None for n in gca.APPROVED}}
        print(json.dumps(status, indent=2, default=str))
        return 0
    if args.command == "reconcile":
        print(json.dumps(gca.reconcile_first_week(WORKSPACE, args.round, layout), indent=2))
        return 0
    if args.command == "record-service-decision":
        path = (WORKSPACE / args.diagnostic).resolve()
        print(json.dumps(gca.record_service_decision(layout, consistent=args.consistent == "yes",
                                                     diagnostic_path=str(path.relative_to(WORKSPACE)),
                                                     diagnostic_sha256=bx.sha256_file(path), rationale=args.rationale), indent=2))
        return 0
    if not args.confirm_approved_gate_c_acquisition:
        parser.error("refusing remote access without --confirm-approved-gate-c-acquisition")
    result = gca.Runner(WORKSPACE).run(max_blocks=args.max_blocks)
    print(json.dumps(result, indent=2, default=str))
    return 0 if result["state"] in ("complete", "paused") else 3


if __name__ == "__main__":
    raise SystemExit(main())
