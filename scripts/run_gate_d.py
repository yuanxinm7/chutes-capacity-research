"""Step 6 Gate D launcher: provenance, B2 filtering, conservation, diagnostics (local only).

Subcommands
-----------
``verify``        exact provenance checks of both Gate C candidate datasets and the
                  preservation comparison of prior artifacts; writes
                  ``outputs/step_6_gate_d/provenance.json``.
``filter``        (requires ``--confirm-approved-gate-d``) runs the unchanged B2 filtering
                  for one candidate (7-day blocks, all B2 safeguards, durable checkpoints,
                  reuse on restart).  Run R3 then R4, sequentially.
``status``        B2 status for one candidate (``--verify`` re-hashes completed blocks).
``conservation``  exact per-block and 14-day conservation report for one candidate.

Never accesses the network; never reads round-1 or round-2 request-level sources.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from src import gate_d  # noqa: E402
from src import gate_d_reports  # noqa: E402
from src import gate_d_diagnostics as gdd  # noqa: E402
from src.round2_filtering import read_status, run_b2  # noqa: E402


def _write(path: Path, value) -> None:
    if path.exists():
        raise SystemExit(f"refusing to overwrite {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")
    print(json.dumps({"output": str(path.relative_to(WORKSPACE)), "sha256": gate_d.sha256_file(path)}))


R1_FILES = {
    "offered": "outputs/step_2_deepseek_v3_0324_offered_account_minute_demand.parquet",
    "primary": "outputs/step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet",
    "sensitivity": "outputs/step_2_deepseek_v3_0324_sensitivity_cap_163840_account_minute_tokens.parquet",
}
R2_B2_RUN = "outputs/step_5_round2_b2/round2_42day_b2_20261206"
COMBINED = {m: gdd.COMBINED_MEASURE_SQL[m] for m in ("offered", "missing", "c131_requests", "c131_it", "c131_ot", "c163_it", "c163_ot")}


def cross_round() -> dict:
    """Six 14-day windows from existing validated account-minute derivatives (no request-level round-1/2 sources)."""
    from datetime import datetime

    con = gdd.connect(gate_d.gate_d_root(WORKSPACE) / "diagnostics_tmp")
    r1 = {"offered": (gdd.files([WORKSPACE / R1_FILES["offered"]]), {"offered": "offered_request_count", "missing": "jointly_missing_it_ot_requests"}),
          "primary": (gdd.files([WORKSPACE / R1_FILES["primary"]]), {"c131_requests": "request_count", "c131_it": "it_tokens_sum", "c131_ot": "ot_tokens_sum"}),
          "sensitivity": (gdd.files([WORKSPACE / R1_FILES["sensitivity"]]), {"c163_it": "it_tokens_sum", "c163_ot": "ot_tokens_sum"})}

    def comb(run: Path, blocks) -> dict:
        return {"combined": (gdd.files([run / "blocks" / b / "combined_account_minute.parquet" for b in blocks]), COMBINED)}

    r2 = WORKSPACE / R2_B2_RUN
    windows = [("R1", datetime(1970, 1, 29), datetime(1970, 2, 12), r1),
               ("R2_W1", datetime(1970, 3, 21), datetime(1970, 4, 4), comb(r2, ("b1", "b2"))),
               ("R2_W2", datetime(1970, 4, 4), datetime(1970, 4, 18), comb(r2, ("b3", "b4"))),
               ("R2_W3", datetime(1970, 4, 18), datetime(1970, 5, 2), comb(r2, ("b5", "b6"))),
               ("R3", datetime(1970, 6, 21), datetime(1970, 7, 5), comb(gate_d.filtering_run_dir(3, WORKSPACE), ("b1", "b2"))),
               ("R4", datetime(1970, 9, 20), datetime(1970, 10, 4), comb(gate_d.filtering_run_dir(4, WORKSPACE), ("b1", "b2")))]
    sources = {"R1": {k: gate_d.sha256_file(WORKSPACE / v) for k, v in R1_FILES.items()},
               "R2_B2_COMPLETE": gate_d.sha256_file(r2 / "B2_COMPLETE.json")}
    return {"windows": [gdd.cross_round_window(con, *w) for w in windows], "sources": sources,
            "notes": ["accounts are never matched across rounds; identities are used only within their own window",
                      "R1 uses the Step 2 derivatives (same eligibility and cap-exclusion definitions); R1 offered population is all valid accounts",
                      "the 42-day round-2 window is complementary and not part of this table",
                      "no alignment contrasts are computed in Gate D"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("verify")
    sub.add_parser("cross-round")
    for name in ("filter", "status", "conservation", "diagnostics"):
        p = sub.add_parser(name)
        p.add_argument("--round", type=int, choices=(3, 4), required=True)
        if name == "filter":
            p.add_argument("--confirm-approved-gate-d", action="store_true")
            p.add_argument("--blocks", nargs="+", default=None)
        if name == "status":
            p.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)
    root = gate_d.gate_d_root(WORKSPACE)

    if args.command == "verify":
        record = {f"round_{number}": gate_d.verify_provenance(number, WORKSPACE) for number in gate_d.CANDIDATES}
        record["preservation"] = gate_d.verify_preservation(WORKSPACE / "outputs/step_6_gate_c/preservation_snapshot_before_acquisition.json", WORKSPACE)
        if not record["preservation"]["unchanged"]:
            print(json.dumps(record["preservation"], indent=2))
            raise SystemExit("prior artifacts changed or missing")
        _write(root / "provenance.json", record)
        return 0
    if args.command == "cross-round":
        _write(root / "reports" / "cross_round_14day_comparison.json", cross_round())
        return 0
    run_dir = gate_d.filtering_run_dir(args.round, WORKSPACE)
    if args.command == "diagnostics":
        conservation = json.loads((root / "reports" / f"round_{args.round}_conservation.json").read_text())
        con = gdd.connect(root / "diagnostics_tmp")
        report = gdd.candidate_diagnostics(con, gate_d.build_b2_config(args.round, WORKSPACE, with_gate=False), run_dir, conservation["all_conserved"])
        _write(root / "reports" / f"round_{args.round}_diagnostics.json", report)
        return 0
    if args.command == "status":
        print(json.dumps(read_status(run_dir, gate_d.build_b2_config(args.round, WORKSPACE, with_gate=False), args.verify), indent=2, default=str))
        return 0
    if args.command == "conservation":
        report = gate_d_reports.conservation_report(gate_d.build_b2_config(args.round, WORKSPACE, with_gate=False), run_dir)
        _write(root / "reports" / f"round_{args.round}_conservation.json", report)
        return 0 if report["all_conserved"] else 3
    if not args.confirm_approved_gate_d:
        parser.error("refusing to run without --confirm-approved-gate-d")
    if args.round == 4 and not (gate_d.filtering_run_dir(3, WORKSPACE) / "B2_COMPLETE.json").exists():
        parser.error("candidates are processed sequentially: complete round 3 first")
    result = run_b2(gate_d.build_b2_config(args.round, WORKSPACE, with_gate=True), run_dir, approved_blocks=args.blocks)
    print(json.dumps(result, indent=2, default=str))
    return 0 if result["state"] in ("b2_complete", "approved_blocks_completed") else 3


if __name__ == "__main__":
    raise SystemExit(main())
