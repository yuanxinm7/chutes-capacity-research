"""Step 9 temporal-scale sensitivity: within-hour and within-day circular rotations for the six 14-day windows.

Reuses the checkpointed runner and its safeguards, the expanded-engine data, metric and
conservation code (through ``src/temporal_scale_rotation.py``, which leaves
``src/expanded_rotation.py`` and every recorded fingerprint unchanged), the round-1/B3 summary
conventions (``src/rotation_analysis.py``) and the unchanged prospective convergence criterion
(``src/b3_convergence.py``).  Local only; reads existing derivatives and completed run
artifacts; writes only under the Git-excluded ``outputs/step_9_temporal_scale/``.

    .venv/bin/python scripts/run_step_9_temporal_scale.py describe
    .venv/bin/python scripts/run_step_9_temporal_scale.py lock            # writes configs/step_9_temporal_scale_locked.json
    .venv/bin/python scripts/run_step_9_temporal_scale.py precheck --window r4
    .venv/bin/python scripts/run_step_9_temporal_scale.py run --window r4 --confirm-approved-empirical-run
    .venv/bin/python scripts/run_step_9_temporal_scale.py validate --window r4
    .venv/bin/python scripts/analyze_step_9_temporal_scale.py
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, replace
from datetime import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys

REPOSITORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY))

import duckdb  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from src import expanded_rotation as er  # noqa: E402
from src import gate_d  # noqa: E402
from src import machine_state  # noqa: E402
from src import temporal_scale_rotation as ts  # noqa: E402
from src.checkpointed_rotation import STATISTICS_FILE, VECTOR_FILE, RunnerConfig, RunPaths, sha256_file  # noqa: E402


def _load(name: str, file: str):
    spec = importlib.util.spec_from_file_location(name, REPOSITORY / "scripts" / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


b3 = _load("b3_launcher_step9", "run_step_5_b3_randomization.py")

ROOT = REPOSITORY / "outputs" / "step_9_temporal_scale"
LOCKED_CONFIG = REPOSITORY / "configs" / "step_9_temporal_scale_locked.json"
STEP2_RUN = REPOSITORY / "outputs" / "step_2_deepseek_v3_0324_filtered_token_scenarios_run.json"
R1_DERIVATIVES = {
    "primary": ("primary_cap_131072", REPOSITORY / "outputs" / "step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet"),
    "sensitivity": ("sensitivity_cap_163840", REPOSITORY / "outputs" / "step_2_deepseek_v3_0324_sensitivity_cap_163840_account_minute_tokens.parquet"),
    "offered": ("offered", REPOSITORY / "outputs" / "step_2_deepseek_v3_0324_offered_account_minute_demand.parquet"),
}
R1_DOCUMENTED = {"offered_request_count": 103_445_671, "missing_token_request_count": 4_618_643, "offered_accounts": 64_007}
WINDOW_ORDER = ("r1", "r2_w1", "r2_w2", "r2_w3", "r3", "r4")
DRAWS = 100
REPRODUCE = (0, 99)
EXPECTED_SEEDS = {"r1": 42, "r2_w1": 5201, "r2_w2": 5202, "r2_w3": 5203, "r3": 5301, "r4": 5401}
ESTIMATED_OUTPUT_BYTES_PER_DRAW = 10 * 10**6  # unchanged B3 planning allowance (measured ~1.5 MB)
GIB = 2**30


@dataclass(frozen=True)
class Window:
    name: str
    spec: er.WindowSpec
    saved: ts.SavedRun
    saved_kind: str  # "round1" or "expanded"


def _r2_spec(key: str, name: str) -> er.WindowSpec:
    spec, _ = b3.WINDOWS[key]
    return replace(spec, name=name, experiments=ts.DEFAULT_EXPERIMENTS)


def _gd_spec(round_number: int, name: str) -> er.WindowSpec:
    cand = gate_d.CANDIDATES[round_number]
    return er.WindowSpec(name, datetime.fromisoformat(cand.window[0]), datetime.fromisoformat(cand.window[1]), cand.seed,
                         ts.DEFAULT_EXPERIMENTS)


WINDOWS = {
    "r1": Window("r1", er.WindowSpec("r1", datetime(1970, 1, 29), datetime(1970, 2, 12), 42, ts.DEFAULT_EXPERIMENTS),
                 ts.SavedRun(REPOSITORY / "outputs/step_3_runs/full_100_seed42_20261206", "primary_tier"), "round1"),
    "r2_w1": Window("r2_w1", _r2_spec("w1", "r2_w1"), ts.SavedRun(REPOSITORY / "outputs/step_5_round2_b3/w1_research_20261206", "full"), "expanded"),
    "r2_w2": Window("r2_w2", _r2_spec("w2", "r2_w2"), ts.SavedRun(REPOSITORY / "outputs/step_5_round2_b3/w2_research_20261206", "full"), "expanded"),
    "r2_w3": Window("r2_w3", _r2_spec("w3", "r2_w3"), ts.SavedRun(REPOSITORY / "outputs/step_5_round2_b3/w3_research_20261206", "full"), "expanded"),
    "r3": Window("r3", _gd_spec(3, "r3"), ts.SavedRun(REPOSITORY / "outputs/step_6_gate_d/randomization/r3_seed5301", "full"), "expanded"),
    "r4": Window("r4", _gd_spec(4, "r4"), ts.SavedRun(REPOSITORY / "outputs/step_6_gate_d/randomization/r4_seed5401", "full"), "expanded"),
}
R2_BLOCKS = {"r2_w1": ("b1", "b2"), "r2_w2": ("b3", "b4"), "r2_w3": ("b5", "b6")}
GD_ROUND = {"r3": 3, "r4": 4}


def r1_sources() -> er.SourceFiles:
    record = json.loads(STEP2_RUN.read_text())["result"]
    checksums = {item["scenario_id"]: item["artifact"]["sha256"] for item in record["scenarios"]}
    checksums["offered"] = record["offered_demand_artifact"]["sha256"]
    expected = {str(path.resolve()): checksums[key] for key, path in R1_DERIVATIVES.values()}
    return er.SourceFiles((R1_DERIVATIVES["primary"][1].resolve(),), (R1_DERIVATIVES["sensitivity"][1].resolve(),),
                          (R1_DERIVATIVES["offered"][1].resolve(),), expected)


def sources(window: str) -> er.SourceFiles:
    if window == "r1":
        return r1_sources()
    if window in R2_BLOCKS:
        return b3.sources_for(R2_BLOCKS[window])
    path = gate_d.filtering_run_dir(GD_ROUND[window], REPOSITORY)
    if not (path / "B2_COMPLETE.json").exists():
        raise SystemExit(f"{window}: Gate D B2 filtering is not complete")
    return b3.sources_for(("b1", "b2"), path)


def run_dir(window: str) -> Path:
    return ROOT / "runs" / f"{window}_seed{WINDOWS[window].spec.master_seed}"


def saved_vector_path(window: str, draw: int) -> Path:
    return RunPaths(WINDOWS[window].saved.path).draw_directory(draw) / VECTOR_FILE


def saved_real_path(window: str) -> Path:
    saved = WINDOWS[window].saved.path
    return saved / "analysis_200_draws" / "real_minute_vectors.parquet" if window == "r1" else saved / er.REAL_VECTOR_FILE


SAVED_COMMON_FIELDS = {"round1": ("request_count", "it_tokens_sum", "ot_tokens_sum"),
                       "expanded": ("request_count", "it_tokens_sum", "ot_tokens_sum", "offered_request_count", "missing_token_request_count")}


def connect(temp: Path) -> duckdb.DuckDBPyConnection:
    temp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET temp_directory = ?", [str(temp)])
    con.execute("SET max_temp_directory_size = '30GB'")
    return con


def build_config(spec: er.WindowSpec, srcs: er.SourceFiles, directory: Path, timeout: float = 1800.0) -> RunnerConfig:
    gate = machine_state.MachineGate(
        min_available_bytes=int(2.5 * GIB),
        min_free_disk_bytes=30 * 10**9 + 10 * 10**9 + DRAWS * ESTIMATED_OUTPUT_BYTES_PER_DRAW,
        disk_path=str(ROOT),
        duplicate_patterns=("run_step_9_temporal_scale.py run", "run_step_9_temporal_scale.py precheck",
                            "run_gate_d_randomization.py run", "run_step_5_b3_randomization.py run", "run_gate_d.py filter",
                            "run_step_5_b2_filtering.py run", "run_step_5_blockwise_extraction.py",
                            "run_step_3_checkpointed_randomization.py run", "pytest"),
        exclude_pid=os.getpid(),
    )
    return RunnerConfig(derivative_path=srcs.primary[0], window_start=spec.start, window_end=spec.end, master_seed=spec.master_seed,
                        per_draw_hard_timeout_seconds=timeout, rss_review_bytes=4 * GIB, rss_hard_stop_bytes=6 * GIB,
                        preflight=lambda: machine_state.check(gate), pressure_reader=machine_state.pressure_level)


def engine_for(window: str) -> ts.TemporalScaleEngine:
    w = WINDOWS[window]
    return ts.TemporalScaleEngine(w.spec, sources(window), w.saved, projected_temp_fixed_bytes=b3.PROJECTED_TEMP_FIXED_BYTES)


# ---------------------------------------------------------------------------
# Locked configuration
# ---------------------------------------------------------------------------


def locked_configuration() -> dict:
    windows = {}
    for name in WINDOW_ORDER:
        w = WINDOWS[name]
        identity = json.loads((w.saved.path / "run_identity.json").read_text())
        seed = identity["seed_configuration"]["master_seed"]
        if seed != w.spec.master_seed or seed != EXPECTED_SEEDS[name]:
            raise SystemExit(f"{name}: seed {w.spec.master_seed} does not match saved run seed {seed}")
        windows[name] = {
            "start_inclusive": w.spec.start.isoformat(), "end_exclusive": w.spec.end.isoformat(), "master_seed": seed,
            "regime_partition": None if w.spec.regime is None else [w.spec.regime.transition_start.isoformat(),
                                                                    w.spec.regime.transition_end.isoformat()],
            "saved_run": str(w.saved.path.relative_to(REPOSITORY)), "saved_run_identity_sha256": sha256_file(w.saved.path / "run_identity.json"),
            "saved_run_complete_sha256": sha256_file(w.saved.path / "RUN_COMPLETE.json"),
            "saved_account_order_sha256": identity["account_ordering"]["sha256"],
            "saved_account_order_count": identity["account_ordering"].get("count"),
            "account_order_scope": w.saved.order_scope, "saved_vector_fields": list(SAVED_COMMON_FIELDS[w.saved_kind]),
            "run_dir": str(run_dir(name).relative_to(REPOSITORY)),
        }
    return {
        "step": "Step 9 temporal-scale sensitivity (approved December 6, 2026)",
        "windows": windows, "window_order": list(WINDOW_ORDER), "draws_per_window": DRAWS, "draw_indices": [0, DRAWS - 1],
        "experiments": {name: {"transform": e.transform, "role": e.role, "periods": list(e.periods), "offsets": ts.OFFSET_DISTRIBUTIONS[name]}
                        for name, e in ts.EXPERIMENTS.items()},
        "rng": ts.RNG_DESCRIPTION,
        "p99": er.P99_DEFINITION, "convergence": "src/b3_convergence.py unchanged (stability 1% of real 75->100; MCSE <= 0.2% of real)",
        "gating_contrasts": ["within_hour_circular - within_day_circular (coupled, in-run)",
                             "within_day_circular - saved random_minute (coupled via the within_day stream; saved draws 0-99)"],
        "reproduce_draws": list(REPRODUCE),
        "duckdb": {"threads": 1, "memory_limit": "2GB", "max_temp_directory_size": "30GB"},
        "implementation": {"temporal_scale_rotation_sha256": sha256_file(REPOSITORY / "src/temporal_scale_rotation.py"),
                           "launcher_sha256": sha256_file(Path(__file__)),
                           "engine_fingerprint_sha256": ts.implementation_fingerprint(),
                           "expanded_rotation_fingerprint_sha256": er.implementation_fingerprint()},
    }


def check_lock() -> dict:
    if not LOCKED_CONFIG.exists():
        raise SystemExit("no locked configuration; run `lock` first")
    locked = json.loads(LOCKED_CONFIG.read_text())
    current = locked_configuration()
    if locked != current:
        raise SystemExit("current code or saved artifacts differ from the locked Step 9 configuration")
    return locked


# ---------------------------------------------------------------------------
# Pre-execution compatibility check (replica vs saved random-minute; real vs saved real)
# ---------------------------------------------------------------------------


def _frame_full(path: Path, experiment: str) -> dict:
    table = pq.read_table(path).to_pandas()
    part = table[(table.experiment == experiment) & (table.period == "full")].sort_values("minute_start")
    return {c: part[c].to_numpy() for c in part.columns} | {"rows": len(part)}


def compare_fields(new: dict, saved: dict, fields) -> dict:
    out = {}
    for field in fields:
        a = np.asarray(new[field], dtype=np.float64)
        b = np.asarray(saved[field], dtype=np.float64)
        out[field] = bool(len(a) == len(b) and np.array_equal(a, b))
    return out


def precheck(window: str) -> dict:
    w = WINDOWS[window]
    engine = engine_for(window)
    out_dir = ROOT / "prechecks"
    out_dir.mkdir(parents=True, exist_ok=True)
    con = connect(ROOT / "precheck-duckdb-temp" / window)
    try:
        identity = engine.build_identity(con)
        fields = SAVED_COMMON_FIELDS[w.saved_kind]
        real_new = {c: np.asarray(v) for c, v in zip(("request_count", "it_tokens_sum", "ot_tokens_sum"),
                                                     (engine.real["primary"].request_count, engine.real["primary"].it_tokens,
                                                      engine.real["primary"].ot_tokens))}
        real_new |= {"offered_request_count": np.asarray(engine.real["primary"].offered_request_count),
                     "missing_token_request_count": np.asarray(engine.real["primary"].missing_token_request_count)}
        real_saved = _frame_full(saved_real_path(window), "real")
        result = {"window": window, "identity_account_order": identity["account_ordering"]["sha256"],
                  "saved_run_reference": identity["saved_run_reference"], "fields_compared": list(fields),
                  "fields_new_only": [f for f in SAVED_COMMON_FIELDS["expanded"] if f not in fields],
                  "real_vector_vs_saved": compare_fields(real_new, real_saved, fields), "draws": {}}
        if window == "r1":
            totals = identity["derivative_summaries"]["offered"]
            result["r1_companion_conservation"] = {
                "offered_request_count": totals["offered_request_count"], "missing_token_request_count": totals["missing_token_request_count"],
                "offered_accounts": totals["distinct_accounts"], "documented": R1_DOCUMENTED,
                "ok": (totals["offered_request_count"], totals["missing_token_request_count"], totals["distinct_accounts"])
                == (R1_DOCUMENTED["offered_request_count"], R1_DOCUMENTED["missing_token_request_count"], R1_DOCUMENTED["offered_accounts"])}
        for draw in REPRODUCE:
            records = engine.compute_records(con, draw)
            replica = next(v for e, p, v, _ in records if e == "random_minute_replica" and p == "full")
            new = {"request_count": replica.request_count, "it_tokens_sum": replica.it_tokens, "ot_tokens_sum": replica.ot_tokens,
                   "offered_request_count": replica.offered_request_count, "missing_token_request_count": replica.missing_token_request_count}
            saved = _frame_full(saved_vector_path(window, draw), "random_minute")
            result["draws"][str(draw)] = compare_fields(new, saved, fields)
    finally:
        con.close()
    checks = list(result["real_vector_vs_saved"].values()) + [v for d in result["draws"].values() for v in d.values()]
    if window == "r1":
        checks.append(result["r1_companion_conservation"]["ok"])
    result["ok"] = all(checks)
    result["engine_fingerprint_sha256"] = identity["implementation"]["fingerprint_sha256"]
    path = out_dir / f"{window}.json"
    path.write_text(json.dumps(result, indent=2, default=str))
    return result


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("describe")
    sub.add_parser("lock")
    for name in ("precheck", "run", "status", "validate"):
        p = sub.add_parser(name)
        p.add_argument("--window", choices=WINDOW_ORDER, required=True)
        if name == "run":
            p.add_argument("--confirm-approved-empirical-run", action="store_true")
            p.add_argument("--max-new-draws", type=int, default=None)
        if name == "status":
            p.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)

    if args.command == "describe":
        print(json.dumps(locked_configuration(), indent=2, default=str))
        return 0
    if args.command == "lock":
        config = locked_configuration()
        LOCKED_CONFIG.parent.mkdir(parents=True, exist_ok=True)
        if LOCKED_CONFIG.exists() and json.loads(LOCKED_CONFIG.read_text()) != config:
            raise SystemExit("a different locked configuration already exists; refusing to overwrite")
        LOCKED_CONFIG.write_text(json.dumps(config, indent=2, sort_keys=True) + "\n")
        print(json.dumps({"locked": str(LOCKED_CONFIG.relative_to(REPOSITORY)), "sha256": sha256_file(LOCKED_CONFIG)}))
        return 0
    if args.command == "precheck":
        check_lock()
        result = precheck(args.window)
        print(json.dumps({k: result[k] for k in ("window", "ok", "real_vector_vs_saved", "draws")}, default=str))
        return 0 if result["ok"] else 1
    if args.command == "status":
        print(json.dumps(ts.read_status(run_dir(args.window), verify=args.verify), indent=2, sort_keys=True, default=str))
        return 0
    if args.command == "validate":
        from src import temporal_scale_validation as tv

        check_lock()
        directory = run_dir(args.window)
        con = connect(directory / "validation-duckdb-temp")
        try:
            result = tv.validate_run(directory, WINDOWS[args.window], sources(args.window), con=con,
                                     saved_vector_path=lambda d: saved_vector_path(args.window, d),
                                     saved_real_path=saved_real_path(args.window),
                                     saved_fields=SAVED_COMMON_FIELDS[WINDOWS[args.window].saved_kind], draws=DRAWS)
        finally:
            con.close()
        reproduced = reproduce(args.window, list(REPRODUCE))
        result["checks"].append({"check": "selected_draws_reproduce_byte_identically", "ok": all(i["ok"] for i in reproduced.values()),
                                 "basis": "runner_verification", "detail": reproduced})
        result["ok"] = all(i["ok"] for i in result["checks"])
        result["failed"] = [i["check"] for i in result["checks"] if not i["ok"]]
        (directory / "independent_validation.json").write_text(json.dumps(result, indent=2, default=str))
        print(json.dumps({k: result[k] for k in ("window", "ok", "failed", "n_checks")}, default=str))
        return 0 if result["ok"] else 1

    # run
    if not args.confirm_approved_empirical_run:
        parser.error("refusing to start an empirical run without --confirm-approved-empirical-run")
    locked = check_lock()
    position = WINDOW_ORDER.index(args.window)
    for earlier in WINDOW_ORDER[:position]:
        if not (run_dir(earlier) / "RUN_COMPLETE.json").exists():
            parser.error(f"windows run sequentially: complete {earlier} first")
    pre = ROOT / "prechecks" / f"{args.window}.json"
    if not pre.exists():
        parser.error("run the pre-execution compatibility check first")
    pre_result = json.loads(pre.read_text())
    if not pre_result["ok"] or pre_result["engine_fingerprint_sha256"] != locked["implementation"]["engine_fingerprint_sha256"]:
        parser.error("the pre-execution compatibility check did not pass for the locked implementation; stop for review")
    directory = run_dir(args.window)
    directory.mkdir(parents=True, exist_ok=True)
    engine = engine_for(args.window)
    result = ts.run(engine, build_config(engine.spec, engine.sources, directory), directory, target_draws=DRAWS,
                    max_new_draws=args.max_new_draws)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result["state"] == "completed" else 3


def reproduce(window: str, indices: list[int]) -> dict:
    """Recompute selected draws from scratch in a separate directory and compare checkpoint bytes."""
    directory = run_dir(window)
    target = directory / "validation_reproduction"
    if target.exists():
        shutil.rmtree(target)
    results = {}
    original = RunPaths(directory)
    for index in indices:
        sub = target / f"draw_{index:06d}"
        engine = engine_for(window)
        order = [index] + [i for i in range(DRAWS) if i != index]
        outcome = ts.run(engine, build_config(engine.spec, engine.sources, sub), sub, target_draws=DRAWS, draw_order=order, max_new_draws=1)
        mine = RunPaths(sub)
        same = {name: sha256_file(mine.draw_directory(index) / name) == sha256_file(original.draw_directory(index) / name)
                for name in (VECTOR_FILE, STATISTICS_FILE)}
        same["real_vectors"] = sha256_file(sub / ts.REAL_VECTOR_FILE) == sha256_file(directory / ts.REAL_VECTOR_FILE)
        a = json.loads((sub / "run_identity.json").read_text())
        b = json.loads((directory / "run_identity.json").read_text())
        same["account_ordering"] = a["account_ordering"] == b["account_ordering"]
        same["implementation"] = a["implementation"] == b["implementation"]
        results[str(index)] = {"state": outcome["state"], **same, "ok": all(same.values())}
    return results


if __name__ == "__main__":
    raise SystemExit(main())
