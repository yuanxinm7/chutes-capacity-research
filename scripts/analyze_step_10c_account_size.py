"""Step 10C part 2: account-size representativeness by deterministic replay of existing whole-day draws 0-99.

Definitions are locked in research_notes.md (commit 89018b7).  Reads only existing primary account-minute
derivatives (plus sensitivity/offered derivatives' user ids, to rebuild the tiered account order), the saved run
identities, and the saved whole-day draw vectors (for exact validation).  No new random numbers are drawn.

Usage: .venv/bin/python scripts/analyze_step_10c_account_size.py [WINDOW ...]   (default: R4 first, then the rest)
Outputs (Git-excluded): outputs/step_10c_account_size/<window>.json, subgroups.csv, tables.md
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import sys
import time

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import account_size as asz  # noqa: E402
from src import b3_convergence as conv  # noqa: E402
from src import joint_capacity as jc  # noqa: E402
from src import machine_state  # noqa: E402
from src.rotation_analysis import order_statistic_quantile  # noqa: E402

OUT = ROOT / "outputs" / "step_10c_account_size"
RUNS = {
    "R1": ROOT / "outputs/step_3_runs/full_100_seed42_20261206",
    "R2_W1": ROOT / "outputs/step_5_round2_b3/w1_research_20261206",
    "R2_W2": ROOT / "outputs/step_5_round2_b3/w2_research_20261206",
    "R2_W3": ROOT / "outputs/step_5_round2_b3/w3_research_20261206",
    "R3": ROOT / "outputs/step_6_gate_d/randomization/r3_seed5301",
    "R4": ROOT / "outputs/step_6_gate_d/randomization/r4_seed5401",
}
DRAWS, N, BATCH = 100, asz.MINUTES, 4_000_000
RSS_REVIEW, RSS_STOP = 4 * 2**30, 6 * 2**30
COLS = ["user_id", "minute_start", "it_tokens_sum", "ot_tokens_sum"]


def gate() -> None:
    state, failed = machine_state.check(machine_state.MachineGate(
        min_available_bytes=int(2.5 * 2**30), min_free_disk_bytes=10 * 10**9, disk_path=str(ROOT),
        duplicate_patterns=["analyze_step_10c_account_size"], require_ac_power=True))
    if failed:
        raise SystemExit(f"machine gate failed: {failed} {state}")


def rss_check(where: str) -> int:
    rss = psutil.Process().memory_info().rss
    if rss >= RSS_STOP:
        raise SystemExit(f"RSS hard stop at {where}: {rss / 2**30:.2f} GiB")
    if rss >= RSS_REVIEW:
        print(f"RSS review threshold at {where}: {rss / 2**30:.2f} GiB", flush=True)
    return rss


def digest(items) -> str:
    return hashlib.sha256("\n".join(items).encode("utf-8")).hexdigest()


def spec(window: str) -> dict:
    ident = json.loads((RUNS[window] / "run_identity.json").read_text())
    if window == "R1":
        w = ident["window"]
        return {"identity": ident, "seed": ident["seed_configuration"]["master_seed"], "primary": [Path(ident["input_derivative"]["path"])],
                "start": datetime.fromisoformat(w["start_inclusive"]), "end": datetime.fromisoformat(w["end_exclusive"]), "expanded": False}
    w = ident["window"]
    return {"identity": ident, "seed": ident["seed_configuration"]["master_seed"],
            "primary": [Path(s["path"]) for s in ident["sources"]["primary"]],
            "sensitivity": [Path(s["path"]) for s in ident["sources"]["sensitivity"]],
            "offered": [Path(s["path"]) for s in ident["sources"]["offered"]],
            "start": datetime.fromisoformat(w["start_inclusive"]), "end": datetime.fromisoformat(w["end_exclusive"]), "expanded": True}


def window_filter(table: pa.Table, start: datetime, end: datetime) -> pa.Table:
    ts = table.column("minute_start")
    return table.filter(pc.and_(pc.greater_equal(ts, pa.scalar(start, pa.timestamp("us"))), pc.less(ts, pa.scalar(end, pa.timestamp("us")))))


def distinct_users(files, start, end, windowed: bool) -> list[str]:
    users: set[str] = set()
    for f in files:
        for b in pq.ParquetFile(f).iter_batches(columns=["user_id", "minute_start"], batch_size=BATCH):
            t = pa.Table.from_batches([b])
            if windowed:
                t = window_filter(t, start, end)
            users.update(pc.unique(t.column("user_id")).to_pylist())
    return sorted(users)


def account_order(sp: dict) -> tuple[list[str], int, dict]:
    ident = sp["identity"]
    if not sp["expanded"]:
        order = distinct_users(sp["primary"], sp["start"], sp["end"], windowed=False)
        ok = digest(order) == ident["account_ordering"]["sha256"] and len(order) == ident["account_ordering"]["count"]
        return order, len(order), {"order_sha256_match": ok, "primary_tier": len(order)}
    prim = distinct_users(sp["primary"], sp["start"], sp["end"], True)
    sens = distinct_users(sp["sensitivity"], sp["start"], sp["end"], True)
    offr = distinct_users(sp["offered"], sp["start"], sp["end"], True)
    ps, ss = set(prim), set(sens)
    tiers = (prim, [a for a in sens if a not in ps], [a for a in offr if a not in ss])
    order = tiers[0] + tiers[1] + tiers[2]
    o = ident["account_ordering"]
    ok = (digest(order) == o["sha256"] and digest(tiers[0]) == o["tier_sha256"]["primary"]
          and len(tiers[0]) == o["tier_counts"]["primary"] and len(order) == o["count"])
    return order, len(prim), {"order_sha256_match": ok, "primary_tier": len(prim), "order_count": len(order)}


def batches(sp: dict, index: pd.Index):
    start_us = int((sp["start"] - datetime(1970, 1, 1)).total_seconds() * 1_000_000)
    for f in sp["primary"]:
        for b in pq.ParquetFile(f).iter_batches(columns=COLS, batch_size=BATCH):
            t = window_filter(pa.Table.from_batches([b]), sp["start"], sp["end"])
            if t.num_rows == 0:
                continue
            codes = index.get_indexer(t.column("user_id").to_pandas())
            if (codes < 0).any():
                raise RuntimeError("derivative account missing from the run's account order")
            us = t.column("minute_start").cast(pa.int64()).to_numpy()
            minute = ((us - start_us) // 60_000_000).astype(np.int64)
            if minute.min() < 0 or minute.max() >= N:
                raise RuntimeError("minute outside window")
            yield (codes.astype(np.int64), minute, t.column("it_tokens_sum").to_numpy(zero_copy_only=False).astype(np.float64),
                   t.column("ot_tokens_sum").to_numpy(zero_copy_only=False).astype(np.float64))


def saved_whole_day(window: str) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    run = RUNS[window]
    real = pq.read_table(run / ("analysis_200_draws/real_minute_vectors.parquet" if window == "R1" else "real_vectors.parquet"),
                         columns=["experiment", "period", "minute_start", "it_tokens_sum", "ot_tokens_sum"]).to_pandas()
    real = real[(real.experiment == "real") & (real.period == "full")].sort_values("minute_start")
    di, do = np.zeros((DRAWS, N)), np.zeros((DRAWS, N))
    for d in range(DRAWS):
        t = pq.read_table(run / "draws" / f"draw_{d:06d}" / "vectors.parquet", columns=["experiment", "period", "minute_start", "it_tokens_sum", "ot_tokens_sum"],
                          filters=[("experiment", "=", "whole_day"), ("period", "=", "full")]).to_pandas().sort_values("minute_start")
        di[d], do[d] = t.it_tokens_sum.to_numpy(), t.ot_tokens_sum.to_numpy()
    return real.it_tokens_sum.to_numpy(), real.ot_tokens_sum.to_numpy(), di, do


def run_window(window: str) -> dict:
    t0 = time.monotonic()
    sp = spec(window)
    order, n_primary, order_check = account_order(sp)
    if not order_check["order_sha256_match"]:
        raise SystemExit(f"{window}: reconstructed account order does not match the run identity: {order_check}")
    index = pd.Index(order)
    A = len(order)
    # pass A: per-account sums (group-independent)
    sum_i, sum_o, sum_w, sum_w2, sum_i2 = (np.zeros(A) for _ in range(5))
    active = np.zeros(A)
    daily = np.zeros(A * asz.DAYS)
    rows = 0
    for acct, minute, it, ot in batches(sp, index):
        w = it + 10.0 * ot
        rows += acct.size
        sum_i += np.bincount(acct, it, A); sum_o += np.bincount(acct, ot, A)
        sum_w += np.bincount(acct, w, A); sum_w2 += np.bincount(acct, w * w, A); sum_i2 += np.bincount(acct, it * it, A)
        active += np.bincount(acct, (w > 0).astype(np.float64), A)
        daily += np.bincount(acct * asz.DAYS + minute // asz.DAY_MINUTES, w, A * asz.DAYS)
    t_a = time.monotonic() - t0
    eligible = np.arange(n_primary)  # tier 0 = primary accounts (first n_primary in the order)
    present = np.zeros(A, bool)
    present[:n_primary] = True
    if np.any(sum_w[n_primary:] != 0) or np.any(sum_i[n_primary:] != 0):
        raise RuntimeError("non-primary-tier accounts carry primary workload")
    ident = sp["identity"]
    ref = ident["derivative_summary"] if window == "R1" else ident["derivative_summaries"]["primary"]
    recon = {"eligible_accounts": n_primary, "identity_accounts": int(ref["distinct_accounts"]), "rows": rows,
             "identity_rows": int(ref["account_minute_rows"]), "input_total": float(sum_i.sum()), "identity_input": float(ref["input_tokens"]),
             "output_total": float(sum_o.sum()), "identity_output": float(ref["output_tokens"])}
    recon["ok"] = (recon["eligible_accounts"] == recon["identity_accounts"] and rows == recon["identity_rows"]
                   and recon["input_total"] == recon["identity_input"] and recon["output_total"] == recon["identity_output"])
    if not recon["ok"]:
        raise SystemExit(f"{window}: reconciliation failed {recon}")
    large_ids = set(asz.size_split([order[i] for i in eligible], sum_i[:n_primary].tolist()))
    is_large = np.zeros(A, bool)
    is_large[index.get_indexer(list(large_ids))] = True
    # pass B: real and replayed subgroup vectors
    offsets = np.stack([asz.whole_day_offsets(order, sp["seed"], d) for d in range(DRAWS)])
    real = {g: {m: np.zeros(N) for m in ("i", "o")} for g in ("L", "S")}
    rot = {g: {m: np.zeros((DRAWS, N)) for m in ("i", "o")} for g in ("L", "S")}
    for acct, minute, it, ot in batches(sp, index):
        srt = np.argsort(~is_large[acct], kind="stable")
        acct, minute, it, ot = acct[srt], minute[srt], it[srt], ot[srt]
        k = int(is_large[acct].sum())
        for g, sl in (("L", slice(0, k)), ("S", slice(k, None))):
            real[g]["i"] += np.bincount(minute[sl], it[sl], N); real[g]["o"] += np.bincount(minute[sl], ot[sl], N)
        for d in range(DRAWS):
            idx = (minute + offsets[d][acct]) % N
            for g, sl in (("L", slice(0, k)), ("S", slice(k, None))):
                rot[g]["i"][d] += np.bincount(idx[sl], it[sl], N); rot[g]["o"][d] += np.bincount(idx[sl], ot[sl], N)
        rss_check(window)
    t_b = time.monotonic() - t0 - t_a
    # validation against saved vectors
    ri, ro, di, do = saved_whole_day(window)
    val = {"real_I_exact": bool(np.array_equal(real["L"]["i"] + real["S"]["i"], ri)), "real_O_exact": bool(np.array_equal(real["L"]["o"] + real["S"]["o"], ro)),
           "draw_I_exact": int(sum(np.array_equal(rot["L"]["i"][d] + rot["S"]["i"][d], di[d]) for d in range(DRAWS))),
           "draw_O_exact": int(sum(np.array_equal(rot["L"]["o"][d] + rot["S"]["o"][d], do[d]) for d in range(DRAWS))),
           "subgroup_totals_conserved": bool(all(np.all(rot[g][m].sum(1) == real[g][m].sum()) for g in "LS" for m in "io"))}
    val["ok"] = val["real_I_exact"] and val["real_O_exact"] and val["draw_I_exact"] == DRAWS and val["draw_O_exact"] == DRAWS and val["subgroup_totals_conserved"]
    if not val["ok"]:
        raise SystemExit(f"{window}: replay validation failed {val}")
    # metrics
    stats = asz.account_statistics(sum_w, sum_w2, active, daily.reshape(A, asz.DAYS))
    var_i = np.maximum(sum_i2 / N - (sum_i / N) ** 2, 0.0)
    out = {"window": window, "seed": sp["seed"], "order_check": order_check, "reconciliation": recon, "validation": val,
           "rows": rows, "seconds_pass_a": t_a, "seconds_pass_b": t_b, "rss_bytes": rss_check(window), "groups": {}}
    full_w = real["L"]["i"] + real["S"]["i"] + 10 * (real["L"]["o"] + real["S"]["o"])
    total_w = float(full_w.sum())
    caps = {}
    for g, members in (("large", is_large & present), ("smaller", ~is_large & present), ("all", present)):
        keys = ("L",) if g == "large" else ("S",) if g == "smaller" else ("L", "S")
        rw = sum(real[k]["i"] + 10 * real[k]["o"] for k in keys)
        dw = sum(rot[k]["i"] + 10 * rot[k]["o"] for k in keys)
        c_real = jc.capacity(rw, 10)
        c_draws = np.array([jc.capacity(dw[d], 10) for d in range(DRAWS)])
        caps[g] = (c_real, c_draws)
        ev = conv.evaluate(c_draws.tolist(), c_real)
        wts = sum_w[members]
        cv = stats["daily_cv"][members]
        sy = asz.synchrony(rw, stats["var"][members], stats["sd"][members])
        out["groups"][g] = {
            "accounts": int(members.sum()), "workload_share": float(wts.sum() / total_w), **asz.concentration(wts),
            "input_largest_share": float(sum_i[members].max() / sum_i[members].sum()),
            "input_effective_accounts": float(1 / np.sum((sum_i[members] / sum_i[members].sum()) ** 2)),
            "daily_cv_median": float(np.nanmedian(cv)), "daily_cv_weighted_mean": asz.weighted_mean(cv, wts),
            "zero_workload_accounts_excluded_from_cv": int(np.isnan(cv).sum()),
            "active_fraction_median": float(np.median(stats["active_fraction"][members])),
            "active_fraction_weighted_mean": asz.weighted_mean(stats["active_fraction"][members], wts),
            **{f"sync_{k}": v for k, v in sy.items()},
            "real_capacity": c_real, "mean_randomized": float(c_draws.mean()), "sd_randomized": float(np.std(c_draws, ddof=1)),
            "mcse": conv.mcse(c_draws.tolist()), "mcse_pct_of_real": 100 * conv.mcse(c_draws.tolist()) / c_real,
            "p5": order_statistic_quantile(c_draws.tolist(), 0.05), "p95": order_statistic_quantile(c_draws.tolist(), 0.95),
            "reduction_pct_of_real": jc.reduction_pct_of_real(c_real, float(c_draws.mean())),
            "frac_draws_ge_real": float(np.mean(c_draws >= c_real)), "convergence": ev.status,
            "recommended_draws": conv.required_draws(ev)}
    # input-token synchrony of the full window (cross-check against Step 8 identities.raw)
    agg_i = real["L"]["i"] + real["S"]["i"]
    out["input_sync_all"] = asz.synchrony(agg_i, var_i[present], np.sqrt(var_i[present]))
    s8 = ROOT / "outputs/step_8_mechanisms" / f"real_{window}.json"
    if s8.exists():
        raw = json.loads(s8.read_text())["periods"]["full"]["input"]["identities"]["raw"]
        out["step8_input_raw_net_covariance_share"] = raw["net_covariance_share"]
        out["step8_input_raw_synchrony_index"] = raw["synchrony_index"]
    diffs = asz.reduction_differences(*caps["large"], *caps["smaller"])
    out["large_minus_smaller_pp"] = {"mean": float(diffs.mean()), "mcse": float(np.std(diffs, ddof=1) / 10),
                                     "p5": order_statistic_quantile(diffs.tolist(), 0.05), "p95": order_statistic_quantile(diffs.tolist(), 0.95),
                                     "draws_negative": int((diffs < 0).sum()), **asz.points_convergence(diffs)}
    # cross-check: the full-window replay reproduces Step 10B per-draw capacities
    b = pd.read_parquet(ROOT / "outputs/step_10b_joint_capacity/per_draw.parquet")
    b = b[(b.window == window) & (b.source == "saved") & (b.experiment == "whole_day") & (b.combo == "c0_r10") & (b.target == "1%") & (b.draw_index < DRAWS)].sort_values("draw_index")
    out["step10b_capacity_match"] = bool(np.array_equal(b.value.to_numpy(), caps["all"][1]))
    out["seconds_total"] = time.monotonic() - t0
    return out


def main(names: list[str]) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    gate()
    for w in names:
        r = run_window(w)
        (OUT / f"{w}.json").write_text(json.dumps(r, indent=1, default=float))
        print(f"{w}: {r['rows']:,} rows, pass A {r['seconds_pass_a']:.0f} s, pass B {r['seconds_pass_b']:.0f} s, total {r['seconds_total']:.0f} s, "
              f"RSS {r['rss_bytes']/2**30:.2f} GiB, validation {r['validation']['ok']}, 10B match {r['step10b_capacity_match']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:] or ["R4"]))
