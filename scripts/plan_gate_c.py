"""Step 6 Gate C planning (local only; no network access, no source reads).

Builds the proposed round-3 and round-4 14-day acquisition plans with the unchanged
blockwise extractor plan builder, verifies window containment from Gate A footer
metadata, compares the candidates from Gate B aggregates, and evaluates the Section 14
conditions.  Plans go to ``plans/`` (refusing to overwrite different bytes); the report
goes to the Git-excluded ``outputs/step_6_gate_c/``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from src import blockwise_extraction as bx  # noqa: E402
from src import gate_b_execution as gx  # noqa: E402
from src import gate_c_planning as gc  # noqa: E402

OUTPUT = WORKSPACE / "outputs" / "step_6_gate_c" / "planning_report.json"
APPROVAL_STATUS = "PROPOSED - not approved for execution; Gate C Section 14 conditions evaluated in outputs/step_6_gate_c/planning_report.json"


def plan_path(number: int) -> Path:
    return WORKSPACE / "plans" / f"step_6_gate_c_round{number}_14day_extract_plan.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tests-passed", action="store_true", help="record that the full test suite passed for this code state")
    args = parser.parse_args(argv)
    snapshot_before = gx.preservation_snapshot(WORKSPACE, exclude=("outputs/step_6_gate_c",))
    locked = gc.lock_candidates(WORKSPACE)
    groups = gc.gate_a_groups(WORKSPACE)
    screenings = {n: json.loads((WORKSPACE / f"outputs/step_6_gate_b/round_{n}/screening.json").read_text()) for n in (3, 4)}
    windows, plans, plan_hashes, estimates = {}, [], {}, {}
    for number, candidate in gc.CANDIDATES.items():
        start, end = (datetime.fromisoformat(t) for t in candidate["window"])
        windows[str(number)] = gc.verify_window(groups, number, start, end)
        rows = locked[str(number)]["seven_day_screening"]["observed_invocation_rows"]
        plan = gc.build_candidate_plan(WORKSPACE, groups, number, screenings[number]["totals"], rows, APPROVAL_STATUS)
        data = bx.canonical_json_bytes(plan)
        path = plan_path(number)
        if path.exists() and path.read_bytes() != data:
            raise SystemExit(f"{path} exists with different content; refusing to overwrite a locked plan")
        path.write_bytes(data)
        plan_hashes[str(number)] = {"path": str(path.relative_to(WORKSPACE)), "sha256": hashlib.sha256(data).hexdigest(),
                                    "reconciliation": plan["reconciliation"]}
        estimates[str(number)] = gc.acquisition_estimates(plan, rows)
        plans.append(plan)
    budget = gc.combined_budget(plans)
    snapshot_after = gx.preservation_snapshot(WORKSPACE, exclude=("outputs/step_6_gate_c",))
    preserved = gx.compare_snapshot(snapshot_before, snapshot_after)
    report = {
        "gate": "Step 6 Gate C planning",
        "network_access": "none",
        "candidates": locked,
        "service_type_evidence": gc.SERVICE_TYPE_EVIDENCE,
        "windows": windows,
        "plans": plan_hashes,
        "acquisition_estimates": estimates,
        "combined_budget": budget,
        "comparison": gc.candidate_comparison(WORKSPACE, locked),
        "section_14": gc.section_14_conditions(locked=locked, windows=windows, budget=budget,
                                               service_type=gc.SERVICE_TYPE_EVIDENCE, tests_passed=args.tests_passed,
                                               plans_locked=True),
        "preservation": preserved,
        "implementation_sha256": {name: gx.sha256_file(WORKSPACE / name) for name in
                                  ("src/gate_c_planning.py", "scripts/plan_gate_c.py", "src/blockwise_extraction.py")},
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    gx.write_json(OUTPUT, report)
    print(json.dumps({"report": str(OUTPUT.relative_to(WORKSPACE)), "sha256": gx.sha256_file(OUTPUT), "plans": plan_hashes,
                      "combined_budget": budget, "section_14": report["section_14"]}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
