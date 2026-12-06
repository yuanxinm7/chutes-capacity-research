"""Step 6 Gate B: diversified-model screening of the locked round-3 and round-4 windows (CLI).

Subcommands
-----------
``build-plan``  (local only) records a size + SHA-256 snapshot of every preserved
                artifact, then writes the locked plan from the hash-verified Gate A
                metadata; prints the plan SHA-256.
``run``         (remote; requires ``--confirm-approved-gate-b``) executes or resumes:
                pinned metadata -> round-3 scan -> round-4 scan -> report.  All state
                is durable under ``outputs/step_6_gate_b/``; completion never depends
                on terminal output.  Intended to be launched detached (``nohup``).
``status``      (local only) prints the durable run status and unit markers.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from src import gate_b_execution as gx  # noqa: E402

PLAN_PATH = WORKSPACE / "plans" / "step_6_gate_b_screening_plan.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("build-plan")
    run = sub.add_parser("run")
    run.add_argument("--plan-sha256", required=True)
    run.add_argument("--confirm-approved-gate-b", action="store_true")
    sub.add_parser("status")
    args = parser.parse_args(argv)
    run_dir = WORKSPACE / gx.RUN_DIRECTORY

    if args.command == "build-plan":
        if PLAN_PATH.exists():
            raise SystemExit(f"refusing to overwrite {PLAN_PATH}")
        run_dir.mkdir(parents=True, exist_ok=True)
        snapshot_path = run_dir / "preservation_snapshot_before.json"
        if snapshot_path.exists():
            raise SystemExit(f"refusing to overwrite {snapshot_path}")
        gx.write_json(snapshot_path, gx.preservation_snapshot(WORKSPACE))
        plan = gx.build_plan(WORKSPACE, gx.sha256_file(snapshot_path))
        data = gx.canonical_json(plan)
        PLAN_PATH.write_bytes(data)
        print(json.dumps({"plan": str(PLAN_PATH), "sha256": gx.hashlib.sha256(data).hexdigest(),
                          "snapshot": str(snapshot_path), "snapshot_files": len(json.loads(snapshot_path.read_text()))}, indent=2))
        return 0

    if args.command == "status":
        status = {"run_status": None, "units": {}}
        if (run_dir / "run_status.json").exists():
            status["run_status"] = json.loads((run_dir / "run_status.json").read_text())
        for unit in ("metadata", "round_3", "round_4", "report"):
            directory = run_dir / unit
            status["units"][unit] = sorted(p.name for p in directory.glob("*.json") if p.name.isupper() or p.stem.isupper()) if directory.exists() else []
        print(json.dumps(status, indent=2))
        return 0

    if not args.confirm_approved_gate_b:
        parser.error("refusing remote access without --confirm-approved-gate-b")
    plan = gx.load_locked_plan(PLAN_PATH, args.plan_sha256, WORKSPACE)
    try:
        report = gx.run_all(plan, args.plan_sha256, run_dir)
    except gx.GateBStop as stop:
        print(json.dumps({"state": "stopped", "kind": stop.kind, "reason": str(stop)}, indent=2))
        return 3
    print(json.dumps({"state": "complete", "counts": {r: v["counts"] for r, v in report["rounds"].items()}}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
