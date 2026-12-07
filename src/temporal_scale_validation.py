"""Independent post-run validation of a Step 9 temporal-scale rotation run.

It reads only the run directory, the derivative files the run used, and the saved
(previously completed) run of the same window.  It does not call the engine's rotation,
offset or account-order code: offsets are regenerated with ``hashlib`` and
``random.Random`` directly, account order and the real minute grid come from separate
SQL, and the selected-draw rotations use differently written index arithmetic.

Bases:

* ``identity``: run identity versus the locked window specification and the saved run;
* ``runner_verification``: checkpoint checksums and recomputed statistics (runner code);
* ``independent_reference``: saved vectors versus a separately computed real minute grid
  (its hourly, daily and window totals);
* ``saved_run_compatibility``: real vectors and the random-minute replica versus the
  vectors saved by the previously completed run (different engine for R1);
* ``independent_rotation``: selected draws recomputed by independent SQL;
* ``independent_statistics``: p99, maximum and totals recomputed with numpy;
* ``algorithm_and_synthetic_tests``: per-account properties that aggregate vectors cannot
  establish (each mapping is a per-account bijection within hours / days).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import random
from typing import Any, Callable, Sequence

import duckdb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from src.checkpointed_rotation import STATISTICS_FILE, VECTOR_FILE, RunPaths, sha256_file

COLUMNS = ("request_count", "it_tokens_sum", "ot_tokens_sum", "offered_request_count", "missing_token_request_count")
PREFIX = {"request_count": "request_count", "it_tokens_sum": "input_tokens", "ot_tokens_sum": "output_tokens",
          "offered_request_count": "offered_request_count", "missing_token_request_count": "missing_token_request_count"}
ALGORITHMIC = (
    "per-account conservation within every clock hour (within-hour) and every day (within-day): each mapping is a per-account "
    "bijection of minutes inside its half-open block",
    "the joint account-minute row (all five measures) moves with one index",
    "offsets depend only on (master seed, draw, stream, account position)",
)


def p99(values: np.ndarray) -> float:
    n = len(values)
    return float(np.sort(np.asarray(values, dtype=np.float64))[-(-99 * n // 100) - 1])


def seed(master: int, draw: int, label: str) -> int:
    return int.from_bytes(hashlib.sha256(f"{master}|{draw}|{label}".encode("utf-8")).digest()[:16], "big")


def offsets(order: Sequence[str], master: int, draw: int, days: int) -> dict[str, np.ndarray]:
    within = random.Random(seed(master, draw, "within_day"))
    whole = random.Random(seed(master, draw, "whole_day"))
    o = np.array([within.randrange(1440) for _ in order], dtype=np.int64)
    w = np.array([whole.randrange(days) * 1440 for _ in order], dtype=np.int64)
    return {"within_day": o, "within_hour": o % 60, "whole_day": w}


class Check:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def add(self, name: str, ok: bool, basis: str, detail: Any = None) -> None:
        self.items.append({"check": name, "ok": bool(ok), "basis": basis, "detail": detail})


def _window_sql(spec) -> tuple[str, str]:
    start = f"TIMESTAMP '{spec.start.strftime('%Y-%m-%d %H:%M:%S')}'"
    end = f"TIMESTAMP '{spec.end.strftime('%Y-%m-%d %H:%M:%S')}'"
    return start, f"minute_start >= {start} AND minute_start < {end}"


def _files(paths) -> str:
    return "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths) + "]"


def account_order(con: duckdb.DuckDBPyConnection, spec, srcs) -> tuple[list[str], dict[str, Any]]:
    _, where = _window_sql(spec)

    def accounts(files) -> list[str]:
        return [r[0] for r in con.execute(f"SELECT DISTINCT user_id FROM read_parquet({_files(files)}) WHERE {where}").fetchall()]

    primary, sensitivity, offered = sorted(accounts(srcs.primary)), sorted(accounts(srcs.sensitivity)), sorted(accounts(srcs.offered))
    p, s = set(primary), set(sensitivity)
    tiers = [primary, [a for a in sensitivity if a not in p], [a for a in offered if a not in s]]
    order = tiers[0] + tiers[1] + tiers[2]
    digest = lambda items: hashlib.sha256("\n".join(items).encode("utf-8")).hexdigest()  # noqa: E731
    return order, {"sha256": digest(order), "primary_sha256": digest(tiers[0]), "tier_counts": [len(t) for t in tiers],
                   "nested": p <= s <= set(offered)}


def reference_grid(con: duckdb.DuckDBPyConnection, spec, srcs, n: int) -> dict[str, np.ndarray]:
    start, where = _window_sql(spec)
    grid = {c: np.zeros(n) for c in COLUMNS}
    tok = con.execute(f"""SELECT epoch(minute_start - {start}) // 60 AS i, sum(request_count), sum(it_tokens_sum), sum(ot_tokens_sum)
                          FROM read_parquet({_files(srcs.primary)}) WHERE {where} GROUP BY 1""").fetchnumpy()
    off = con.execute(f"""SELECT epoch(minute_start - {start}) // 60 AS i, sum(offered_request_count), sum(jointly_missing_it_ot_requests)
                          FROM read_parquet({_files(srcs.offered)}) WHERE {where} GROUP BY 1""").fetchnumpy()
    ti, oi = list(tok), list(off)
    for k, c in enumerate(COLUMNS[:3]):
        grid[c][tok[ti[0]].astype(np.int64)] = tok[ti[k + 1]].astype(np.float64)
    for k, c in enumerate(COLUMNS[3:]):
        grid[c][off[oi[0]].astype(np.int64)] = off[oi[k + 1]].astype(np.float64)
    return grid


def independent_rotation(con: duckdb.DuckDBPyConnection, spec, srcs, order: Sequence[str], offs: dict[str, np.ndarray], n: int,
                         transform: str) -> dict[str, np.ndarray]:
    start, where = _window_sql(spec)
    con.register("v_offsets", pd.DataFrame({"user_id": list(order), "o": offs["within_day"], "b": offs["within_hour"], "w": offs["whole_day"]}))
    m = f"(epoch(s.minute_start - {start}) // 60)"
    target = {"within_hour": f"{m} - ({m} % 60) + (({m} % 60) + v.b) % 60",
              "within_day": f"{m} - ({m} % 1440) + (({m} % 1440) + v.o) % 1440",
              "random_minute": f"({m} + v.w + v.o) % {n}"}[transform]
    out = {c: np.zeros(n) for c in COLUMNS}
    try:
        for files, cols, names in ((srcs.primary, ("request_count", "it_tokens_sum", "ot_tokens_sum"), COLUMNS[:3]),
                                   (srcs.offered, ("offered_request_count", "jointly_missing_it_ot_requests"), COLUMNS[3:])):
            select = ", ".join(f"sum(s.{c})::DOUBLE" for c in cols)
            res = con.execute(f"""SELECT ({target})::BIGINT AS t, {select} FROM read_parquet({_files(files)}) s
                                  JOIN v_offsets v USING (user_id) WHERE {where} GROUP BY 1""").fetchnumpy()
            keys = list(res)
            idx = res[keys[0]].astype(np.int64)
            for k, name in enumerate(names):
                out[name][idx] = res[keys[k + 1]].astype(np.float64)
    finally:
        con.unregister("v_offsets")
    return out


def _groups(path: Path) -> dict[tuple[str, str], pd.DataFrame]:
    table = pq.read_table(path).to_pandas()
    return {key: part.sort_values("minute_start") for key, part in table.groupby(["experiment", "period"], sort=False)}


def validate_run(run_dir: Path, window, srcs, *, con: duckdb.DuckDBPyConnection, saved_vector_path: Callable[[int], Path],
                 saved_real_path: Path, saved_fields: Sequence[str], draws: int, rotate_draws: Sequence[int] = (0, 99)) -> dict[str, Any]:
    from src import temporal_scale_rotation as ts  # only for the run-status verifier (runner code) and constants

    spec = window.spec
    check = Check()
    identity = json.loads((run_dir / "run_identity.json").read_text())
    saved_identity = json.loads((window.saved.path / "run_identity.json").read_text())
    n = identity["window"]["minutes"]
    days = identity["window"]["days"]

    check.add("window_seed_experiments", identity["window"]["start_inclusive"] == spec.start.isoformat()
              and identity["window"]["end_exclusive"] == spec.end.isoformat() and n == 20160
              and identity["seed_configuration"]["master_seed"] == spec.master_seed
              == saved_identity["seed_configuration"]["master_seed"]
              and [e["name"] for e in identity["methodology"]["experiments"]] == list(spec.experiments), "identity",
              {"master_seed": spec.master_seed, "minutes": n})
    check.add("saved_run_identity_unchanged", identity["saved_run_reference"]["run_identity_sha256"]
              == sha256_file(window.saved.path / "run_identity.json"), "identity")
    expected = {str(Path(k).resolve()): v for k, v in srcs.expected_sha256.items()}
    check.add("source_checksums_match_expected", all(e["expected_sha256_verified"] and e["sha256"] == expected.get(e["path"])
                                                     for kind in identity["sources"].values() for e in kind), "runner_verification",
              {kind: len(entries) for kind, entries in identity["sources"].items()})
    status = ts.read_status(run_dir, verify=True)
    check.add("checkpoints_verified", status["run_complete_verified"] and status["verified_valid_draws"] == list(range(draws))
              and not status["verified_rejected_draws"], "runner_verification", {"valid": len(status["verified_valid_draws"])})

    order, ordering = account_order(con, spec, srcs)
    saved_sha = saved_identity["account_ordering"]["sha256"]
    matches_saved = (ordering["primary_sha256"] == saved_sha) if window.saved.order_scope == "primary_tier" else (ordering["sha256"] == saved_sha)
    check.add("account_order_independent_equals_identity", ordering["sha256"] == identity["account_ordering"]["sha256"] and ordering["nested"],
              "identity", ordering)
    check.add("account_order_matches_saved_run", matches_saved, "saved_run_compatibility",
              {"scope": window.saved.order_scope, "saved_sha256": saved_sha})

    grid = reference_grid(con, spec, srcs, n)
    real = _groups(run_dir / ts.REAL_VECTOR_FILE)[("real", "full")]
    check.add("real_vector_equals_independent_grid", all(np.array_equal(real[c].to_numpy(np.float64), grid[c]) for c in COLUMNS),
              "independent_reference")
    saved_real = _groups(saved_real_path)[("real", "full")]
    check.add("real_vector_equals_saved_run_real_vector", all(np.array_equal(real[c].to_numpy(np.float64), saved_real[c].to_numpy(np.float64))
                                                             for c in saved_fields), "saved_run_compatibility", list(saved_fields))
    hourly = {c: grid[c].reshape(-1, 60).sum(axis=1) for c in COLUMNS}
    daily = {c: grid[c].reshape(-1, 1440).sum(axis=1) for c in COLUMNS}
    check.add("identity_invariant_reference_equals_independent", all(
        list(map(float, hourly[c])) == identity["invariant_reference"]["hourly"][c]
        and list(map(float, daily[c])) == identity["invariant_reference"]["daily"][c] for c in COLUMNS), "independent_reference")
    totals = {c: float(grid[c].sum()) for c in COLUMNS}
    summaries = identity["derivative_summaries"]
    check.add("reference_totals_equal_identity_summaries",
              (totals["request_count"], totals["it_tokens_sum"], totals["ot_tokens_sum"]) == (
                  summaries["primary"]["request_count"], summaries["primary"]["input_tokens"], summaries["primary"]["output_tokens"])
              and (totals["offered_request_count"], totals["missing_token_request_count"]) == (
                  summaries["offered"]["offered_request_count"], summaries["offered"]["missing_token_request_count"]), "independent_reference", totals)

    # offsets: independent regeneration, engine equality, coupling and pooled marginal counts
    engine_order = order  # identical by the check above
    o_counts, b_counts = np.zeros(1440, dtype=np.int64), np.zeros(60, dtype=np.int64)
    engine_equal = True
    for draw in range(draws):
        offs = offsets(engine_order, spec.master_seed, draw, days)
        if offs["within_day"].min() < 0 or offs["within_day"].max() >= 1440:
            raise AssertionError("within_day offset outside 0..1439")
        o_counts += np.bincount(offs["within_day"], minlength=1440)
        b_counts += np.bincount(offs["within_hour"], minlength=60)
        if draw in rotate_draws:
            engine = ts.make_offsets(engine_order, master_seed=spec.master_seed, draw_index=draw, spec=spec, layout=ts.window_layout(spec))
            engine_equal &= all(np.array_equal(np.asarray(engine[k]), offs[k]) for k in ("within_day", "within_hour", "whole_day"))
    total = o_counts.sum()

    def uniformity(counts: np.ndarray) -> dict[str, Any]:
        k = len(counts)
        expected = total / k
        chi2 = float(((counts - expected) ** 2 / expected).sum())
        z = (chi2 - (k - 1)) / np.sqrt(2 * (k - 1))
        assessed = expected >= 50  # the chi-square bound is applied only with adequate expected counts per value
        return {"values": k, "min_count": int(counts.min()), "max_count": int(counts.max()), "expected_count": expected,
                "chi2": chi2, "df": k - 1, "z": float(z), "bound_assessed": bool(assessed), "within_bound": bool(not assessed or abs(z) < 6)}

    marginals = {"within_day": uniformity(o_counts), "within_hour": uniformity(b_counts)}
    check.add("offsets_independently_regenerated_equal_engine", engine_equal, "independent_rotation", list(rotate_draws))
    check.add("offset_marginals_pooled", len(o_counts) == 1440 and len(b_counts) == 60 and all(m["within_bound"] for m in marginals.values()),
              "independent_rotation", {"draws": draws, "accounts": len(order), "range": "within_day 0..1439, within_hour 0..59 (by construction of bincount length)",
                                       **marginals})

    # per-draw checks
    failures: dict[str, list[int]] = {}

    def record(name: str, draw: int, ok: bool) -> None:
        failures.setdefault(name, [])
        if not ok:
            failures[name].append(draw)

    transforms = {e["name"]: e["transform"] for e in identity["methodology"]["experiments"]}
    expected_groups = [tuple(g) for g in identity["methodology"]["expected_groups"]]
    paths = RunPaths(run_dir)
    for draw in range(draws):
        groups = _groups(paths.draw_directory(draw) / VECTOR_FILE)
        stats = pq.read_table(paths.draw_directory(draw) / STATISTICS_FILE).to_pandas().set_index(["experiment", "period"])
        record("group_coverage", draw, list(groups) == expected_groups and list(stats.index) == expected_groups)
        record("draw_index_column", draw, all((g["draw_index"] == draw).all() for g in groups.values()))
        grid_ok = stats_ok = totals_ok = nonneg_ok = hour_ok = day_ok = week_ok = True
        start = np.datetime64(spec.start)
        for (experiment, period), g in groups.items():
            first = {"full": 0, "first_half": 0, "second_half": n // 2}[period]
            last = {"full": n, "first_half": n // 2, "second_half": n}[period]
            minutes = (g["minute_start"].to_numpy() - start).astype("timedelta64[m]").astype(np.int64)
            grid_ok &= bool(np.array_equal(minutes, np.arange(first, last)))
            row = stats.loc[(experiment, period)]
            for c in COLUMNS:
                values = g[c].to_numpy(np.float64)
                nonneg_ok &= bool((values >= 0).all())
                stats_ok &= (float(values.sum()) == float(row[f"{PREFIX[c]}_total"]) and p99(values) == float(row[f"{PREFIX[c]}_p99"])
                             and float(values.max()) == float(row[f"{PREFIX[c]}_max"]))
                totals_ok &= float(values.sum()) == float(grid[c][first:last].sum())
                if period == "full" and transforms[experiment] == "within_hour":
                    hour_ok &= bool(np.array_equal(values.reshape(-1, 60).sum(axis=1), hourly[c]))
                if period == "full" and transforms[experiment] in ("within_hour", "within_day"):
                    day_ok &= bool(np.array_equal(values.reshape(-1, 1440).sum(axis=1), daily[c]))
            if period != "full":
                full = groups[(experiment, "full")]
                week_ok &= all(np.array_equal(g[c].to_numpy(np.float64), full[c].to_numpy(np.float64)[first:last]) for c in COLUMNS)
        record("minute_grids_complete", draw, grid_ok)
        record("independent_p99_max_totals", draw, stats_ok)
        record("period_totals_equal_reference", draw, totals_ok)
        record("nonnegative_values", draw, nonneg_ok)
        record("within_hour_hourly_totals_equal_reference", draw, hour_ok)
        record("daily_totals_equal_reference", draw, day_ok)
        record("weekly_vectors_are_exact_slices", draw, week_ok)
        saved = _groups(saved_vector_path(draw))[("random_minute", "full")]
        replica = groups[("random_minute_replica", "full")]
        record("replica_equals_saved_random_minute", draw, all(
            np.array_equal(replica[c].to_numpy(np.float64), saved[c].to_numpy(np.float64)) for c in saved_fields))
    basis = {"replica_equals_saved_random_minute": "saved_run_compatibility", "independent_p99_max_totals": "independent_statistics",
             "group_coverage": "runner_verification", "draw_index_column": "runner_verification"}
    for name, failed in failures.items():
        check.add(f"all_draws:{name}", not failed, basis.get(name, "independent_reference"), {"draws_checked": draws, "failed_draws": failed})

    # independent rotations of selected draws
    rotated = {}
    for draw in rotate_draws:
        offs = offsets(engine_order, spec.master_seed, draw, days)
        groups = _groups(paths.draw_directory(draw) / VECTOR_FILE)
        ok = {}
        for experiment, transform in transforms.items():
            mine = independent_rotation(con, spec, srcs, engine_order, offs, n, transform)
            saved = groups[(experiment, "full")]
            ok[experiment] = all(np.array_equal(mine[c], saved[c].to_numpy(np.float64)) for c in COLUMNS)
        rotated[str(draw)] = ok
    check.add("selected_draws_independent_rotation_equal", all(all(v.values()) for v in rotated.values()), "independent_rotation", rotated)
    check.add("algorithmic_properties_not_directly_verified", True, "algorithm_and_synthetic_tests", list(ALGORITHMIC))
    return {"window": window.name, "master_seed": spec.master_seed, "run_dir": str(run_dir), "draws": draws,
            "saved_fields_compared": list(saved_fields), "ok": all(i["ok"] for i in check.items),
            "failed": [i["check"] for i in check.items if not i["ok"]], "n_checks": len(check.items), "checks": check.items}
