"""Independently validate a completed Step 5 B3 rotation run (research or performance pilot).

Local only.  Reads the run directory, the B2 derivative files the run used,
the B2 minute grids and the B2 diagnostics JSON; writes one JSON report
(default ``<run-dir>/independent_validation.json``) and never modifies the
run's checkpoints.  See ``src/b3_validation.py`` for what each check
establishes and which properties rest on the algorithm and synthetic tests.

    .venv/bin/python scripts/validate_step_5_b3_run.py --window w2 \\
        --run-dir outputs/step_5_round2_b3/<name> --draws 100 --reproduce-draws 0 99
    # performance pilot (pilot seeds = research seed + 1,000,000):
    .venv/bin/python scripts/validate_step_5_b3_run.py --window w2 --pilot \\
        --run-dir outputs/step_5_round2_b3_pilot/<name> --draws 2

``--reproduce-draws`` recomputes the listed draws from scratch in
``<run-dir>/validation_reproduction/`` (through the approved runner and its
resource safeguards) and requires byte-identical checkpoint files.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import shutil
import sys

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import duckdb  # noqa: E402
import numpy as np  # noqa: E402

from src import b3_validation as validation  # noqa: E402
from src import expanded_rotation as er  # noqa: E402
from src.checkpointed_rotation import STATISTICS_FILE, VECTOR_FILE, RunPaths, sha256_file  # noqa: E402

_launcher_spec = importlib.util.spec_from_file_location("b3_launcher", REPOSITORY / "scripts" / "run_step_5_b3_randomization.py")
launcher = importlib.util.module_from_spec(_launcher_spec)
_launcher_spec.loader.exec_module(launcher)

B2_DIAGNOSTICS = REPOSITORY / "outputs" / "step_5_round2_b2" / "b2_diagnostics_boundary_1200.json"
B2_WINDOW_KEY = {"w1": "w1_03-21_04-04", "w2": "w2_04-04_04-18", "w3": "w3_04-18_05-02", "full_42d": "full_42d"}


def b2_reference(con: duckdb.DuckDBPyConnection, window: str, spec: er.WindowSpec, blocks: tuple[str, ...]) -> validation.Reference:
    """Reference built from the B2 minute grids and B2 diagnostics (code independent of the B3 engine)."""
    layout = er.window_layout(spec)
    files = [launcher.B2_RUN / "blocks" / block / "minute_grid.parquet" for block in blocks]
    grid = con.execute(
        f"""SELECT c131_requests, c131_it_tokens, c131_ot_tokens, c163_requests, c163_it_tokens, c163_ot_tokens,
                   offered_requests, jointly_missing_it_ot_requests, date_diff('minute', {er._ts(spec.start)}, minute_start) AS i
            FROM read_parquet({er._files(files)})
            WHERE minute_start >= {er._ts(spec.start)} AND minute_start < {er._ts(spec.end)} ORDER BY minute_start"""
    ).fetchnumpy()
    if not np.array_equal(grid["i"], np.arange(layout.minutes)):
        raise SystemExit("B2 minute grid is incomplete for this window")
    diagnostics = json.loads(B2_DIAGNOSTICS.read_text())["windows"][B2_WINDOW_KEY[window]]
    totals = diagnostics["totals"]
    scenarios = diagnostics["scenarios"]
    return validation.Reference(
        grid={
            "primary": {"request_count": grid["c131_requests"], "it_tokens_sum": grid["c131_it_tokens"], "ot_tokens_sum": grid["c131_ot_tokens"],
                        "offered_request_count": grid["offered_requests"], "missing_token_request_count": grid["jointly_missing_it_ot_requests"]},
            "sensitivity": {"request_count": grid["c163_requests"], "it_tokens_sum": grid["c163_it_tokens"], "ot_tokens_sum": grid["c163_ot_tokens"]},
        },
        totals={
            "primary": {"request_count": totals["c131_included_requests"], "it_tokens_sum": totals["c131_included_it_tokens"],
                        "ot_tokens_sum": totals["c131_included_ot_tokens"], "offered_request_count": totals["offered_requests"],
                        "missing_token_request_count": totals["jointly_missing_it_ot_requests"]},
            "sensitivity": {"request_count": totals["c163_included_requests"], "it_tokens_sum": totals["c163_included_it_tokens"],
                            "ot_tokens_sum": totals["c163_included_ot_tokens"]},
        },
        populations={"primary": scenarios["primary_cap_131072"]["distinct_eligible_accounts"],
                     "sensitivity": scenarios["sensitivity_cap_163840"]["distinct_eligible_accounts"],
                     "offered": diagnostics["distinct_offered_valid_accounts"]},
        zero_minutes={"primary_workload": scenarios["primary_cap_131072"]["zero_workload_minutes"],
                      "offered": diagnostics["zero_offered_minutes"]},
    )


def reproduce(run_dir: Path, spec: er.WindowSpec, sources: er.SourceFiles, draws_total: int, indices: list[int]) -> dict:
    """Recompute selected draws from scratch and compare checkpoint bytes with the run."""
    target = run_dir / "validation_reproduction"
    if target.exists():
        shutil.rmtree(target)
    results = {}
    original = RunPaths(run_dir)
    for index in indices:
        directory = target / f"draw_{index:06d}"
        config = launcher.build_config(spec, sources, directory, draws_total, 1800.0)
        order = [index] + [i for i in range(draws_total) if i != index]
        outcome = er.run(er.ExpandedRotationEngine(spec, sources, projected_temp_fixed_bytes=launcher.PROJECTED_TEMP_FIXED_BYTES), config, directory, target_draws=draws_total,
                         draw_order=order, max_new_draws=1)
        mine = RunPaths(directory)
        same = {name: sha256_file(mine.draw_directory(index) / name) == sha256_file(original.draw_directory(index) / name)
                for name in (VECTOR_FILE, STATISTICS_FILE)}
        same["real_vectors"] = sha256_file(directory / er.REAL_VECTOR_FILE) == sha256_file(run_dir / er.REAL_VECTOR_FILE)
        identity_a = json.loads((directory / "run_identity.json").read_text())
        identity_b = json.loads((run_dir / "run_identity.json").read_text())
        same["account_ordering"] = identity_a["account_ordering"] == identity_b["account_ordering"]
        same["implementation"] = identity_a["implementation"] == identity_b["implementation"]
        results[str(index)] = {"state": outcome["state"], **same, "ok": all(same.values())}
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--window", required=True, choices=sorted(launcher.WINDOWS))
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--draws", required=True, type=int, help="number of completed draws expected (0..draws-1)")
    parser.add_argument("--pilot", action="store_true", help="validate a performance-pilot run (pilot seeds)")
    parser.add_argument("--reproduce-draws", type=int, nargs="*", default=[])
    parser.add_argument("--output", type=Path, default=None)
    arguments = parser.parse_args(argv)
    run_dir = arguments.run_dir.resolve()
    root = launcher.PILOT_ROOT if arguments.pilot else launcher.RUNS_ROOT
    if root.resolve() not in run_dir.parents:
        parser.error(f"{'pilot' if arguments.pilot else 'research'} runs live under {root}")
    research_spec, blocks = launcher.WINDOWS[arguments.window]
    spec = launcher.pilot_spec(research_spec) if arguments.pilot else research_spec
    sources = launcher.sources_for(blocks)
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    temp = run_dir / "validation-duckdb-temp"
    temp.mkdir(exist_ok=True)
    con.execute(f"SET temp_directory = '{temp}'")
    con.execute("SET max_temp_directory_size = '30GB'")
    try:
        reference = b2_reference(con, arguments.window, spec, blocks)
        result = validation.validate_run(run_dir, spec, sources, reference, expected_draws=arguments.draws, con=con)
    finally:
        con.close()
    if arguments.reproduce_draws:
        reproduced = reproduce(run_dir, spec, sources, arguments.draws, arguments.reproduce_draws)
        result["checks"].append({"check": "selected_draws_reproduce_byte_identically", "ok": all(item["ok"] for item in reproduced.values()),
                                 "basis": "runner_verification", "detail": reproduced})
        result["ok"] = all(item["ok"] for item in result["checks"])
        result["failed"] = [item["check"] for item in result["checks"] if not item["ok"]]
        result["n_checks"] = len(result["checks"])
    output = arguments.output or run_dir / "independent_validation.json"
    output.write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps({key: result[key] for key in ("window", "draws", "ok", "failed", "n_checks", "subset_sizes")}, default=str))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
