"""Step 6 Gate A: footer-only rehash-round 3/4 boundary discovery (CLI).

Subcommands
-----------
``build-plan``  (local only) writes the locked inspection plan from hash-verified
                local Gate A/A2/A3 manifests; prints its SHA-256.
``run``         (remote; requires ``--confirm-approved-metadata-access``) executes or
                resumes the locked plan in a Git-excluded run directory.
``analyze``     (local only) derives round observations, the locked ranking windows
                and exact four-field projections from the run's durable records.

Reuses the repository constants of ``scripts/inspect_trace_footers.py`` (kept
byte-identical because its SHA-256 is embedded in earlier provenance) and the
validated reader in ``src/dataset_catalog.py``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from scripts.inspect_trace_footers import CAP, REPO, REVISION  # noqa: E402
from src import gate_a_inspection as ga  # noqa: E402

PLAN_PATH = WORKSPACE / "plans" / "step_6_gate_a_rounds34_plan.json"
RUN_DIRECTORY = "outputs/step_6_gate_a_rounds34"
ANCHOR_MANIFESTS = [
    {"path": "outputs/step_4_gate_a_footer_metadata.json",
     "sha256": "45cc8ece196d7d8e1ae5286d2308fa011c39721e39d023ad15cc07232865aff0"},
    {"path": "outputs/step_4_gate_a2_footer_metadata.json",
     "sha256": "b7b7b9e01bb423987a3f3a523eaea7c9d9265ba51ba1106cf7c976f309b37bbc"},
    {"path": "outputs/step_4_gate_a3_footer_metadata.json",
     "sha256": "7ad5a6337dc874f89ca34be5bfe638aca6215fa152183f40e617859e4a6b16a0"},
]
APPROVED_LIMITS = {
    "max_cumulative_response_body_bytes": 8_000_000,
    "max_application_requests": 65,
    "footer_review_bytes": 262_144,
    "footer_cap_bytes": CAP,
    "paths_info_max_body_bytes": 65_536,
    "max_redirect_hops_per_request": 1,
    "max_redirect_hops_total": 64,
    "allowed_request_hosts": ["huggingface.co"],
    "allowed_redirect_hosts": ["us.aws.cdn.hf.co"],
    "http_timeout_seconds": 60,
    "automatic_retries": 0,
}


def _received_bytes() -> int:
    import psutil

    return int(psutil.net_io_counters().bytes_recv)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    build = sub.add_parser("build-plan")
    build.add_argument("--output", type=Path, default=PLAN_PATH)
    run = sub.add_parser("run")
    run.add_argument("--plan", type=Path, default=PLAN_PATH)
    run.add_argument("--plan-sha256", required=True)
    run.add_argument("--confirm-approved-metadata-access", action="store_true")
    run.add_argument("--acknowledge-previous-stop", action="store_true")
    analyze = sub.add_parser("analyze")
    analyze.add_argument("--plan", type=Path, default=PLAN_PATH)
    analyze.add_argument("--plan-sha256", required=True)
    analyze.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    if args.command == "build-plan":
        if args.output.exists():
            raise SystemExit(f"refusing to overwrite {args.output}")
        plan = ga.build_plan(repository=REPO, revision=REVISION, shards=range(13, 45),
                             anchor_manifests=ANCHOR_MANIFESTS, limits=APPROVED_LIMITS,
                             target_rounds=[3, 4], run_directory=RUN_DIRECTORY)
        data = ga.canonical_json(plan)
        args.output.write_bytes(data)
        print(json.dumps({"plan": str(args.output), "sha256": ga.sha256_bytes(data),
                          "expected_transfer": plan["expected_transfer"]}, indent=2))
        return 0

    plan = ga.load_locked_plan(args.plan, args.plan_sha256)
    run_dir = WORKSPACE / plan["run_directory"]
    if args.command == "run":
        if not args.confirm_approved_metadata_access:
            parser.error("refusing remote metadata access without --confirm-approved-metadata-access")
        try:
            status = ga.run_gate_a(plan, args.plan_sha256, run_dir, received_bytes=_received_bytes,
                                   acknowledge_previous_stop=args.acknowledge_previous_stop)
        except ga.GateAStop as stop:
            print(json.dumps({"state": "stopped", "kind": stop.kind, "reason": str(stop)}, indent=2))
            return 3
        print(json.dumps(status, indent=2))
        return 0

    result = ga.analyze(plan, run_dir)
    output = args.output or (run_dir / "analysis.json")
    if output.exists():
        raise SystemExit(f"refusing to overwrite {output}")
    output.write_bytes(ga.canonical_json(result))
    print(json.dumps({"analysis": str(output), "sha256": ga.sha256_file(output)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
