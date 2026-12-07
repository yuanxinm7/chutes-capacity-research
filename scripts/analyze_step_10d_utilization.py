"""Step 10D: modeled demand-side capacity utilization from the saved whole-day vectors (no new draws, no rescans).

For each of the six 14-day windows, W = I + 10 O per minute (c0_r10), Q = strict 1 % capacity of that workload's
own vector (zeros included), and per workload (real, and every saved whole-day draw separately):

* offered utilization = mean(W_t) / Q
* capped utilization  = mean(min(W_t, Q)) / Q   (no carryover; no queueing or request failures simulated)

Randomized results are averaged across draws only after the per-draw ratios are computed; real - randomized is
reported in percentage points.  Ratios are scale-free under the continuous linear workload model (independent of
throughput S).  Modeled demand-side capacity utilization: NOT measured GPU utilization or verified billable utilization.
Primary basis: draws 0-99 in every window; R1 draws 0-199 reported separately.  Every Q is cross-checked against the
saved Step 10B per-draw / real values.

Outputs (Git-excluded): outputs/step_10d_utilization/{per_workload.csv, summary.csv, utilization.md, manifest.json}
"""

from __future__ import annotations

import json
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import analyze_step_10b_joint_capacity as s10b  # noqa: E402
from src import joint_capacity as jc  # noqa: E402
from src.checkpointed_rotation import sha256_file  # noqa: E402

IN = ROOT / "outputs" / "step_10b_joint_capacity"
OUT = ROOT / "outputs" / "step_10d_utilization"
WINDOWS = ("R1", "R2_W1", "R2_W2", "R2_W3", "R3", "R4")
C, R, PERMILLE, EXPERIMENT, COMBO, TARGET = 0.0, 10.0, 10, "whole_day", "c0_r10", "1%"


def workload(frame: pd.DataFrame) -> np.ndarray:
    return jc.joint_index(frame.it_tokens_sum.to_numpy(), frame.ot_tokens_sum.to_numpy(), C, R)


def main() -> int:
    s10b.gate()
    OUT.mkdir(parents=True, exist_ok=True)
    saved_q = pd.read_parquet(IN / "per_draw.parquet")
    saved_q = saved_q[(saved_q.source == "saved") & (saved_q.experiment == EXPERIMENT) & (saved_q.combo == COMBO) &
                      (saved_q.target == TARGET)].set_index(["window", "draw_index"]).value
    saved_real = pd.read_parquet(IN / "real.parquet")
    saved_real = saved_real[(saved_real.real_experiment == "real") & (saved_real.combo == COMBO) &
                            (saved_real.target == TARGET)].set_index("window").value
    wins = s10b.windows()
    rows, checks = [], {}
    for name in WINDOWS:
        w = wins[name]
        real = s10b.full_vectors(w.real)["real"]
        grid = real.minute_start.to_numpy()
        x = workload(real)
        q = jc.capacity(x, PERMILLE)
        if q != float(saved_real.loc[name]):
            raise RuntimeError(f"{name}: real Q {q} differs from Step 10B {saved_real.loc[name]}")
        rows.append({"window": name, "workload": "real", "draw_index": -1, "minutes": x.size, "q": q,
                     "mean_w": float(x.mean()), **jc.modeled_utilization(x, q)})
        verified = 0
        for d in range(w.saved_draws):
            vec, _ = s10b.verified_draw(w.saved, d)
            verified += 1
            frame = s10b.full_vectors(vec)[EXPERIMENT]
            if not np.array_equal(frame.minute_start.to_numpy(), grid):
                raise RuntimeError(f"{name} draw {d}: minute grid mismatch")
            y = workload(frame)
            qd = jc.capacity(y, PERMILLE)
            if qd != float(saved_q.loc[(name, d)]):
                raise RuntimeError(f"{name} draw {d}: Q {qd} differs from Step 10B {saved_q.loc[(name, d)]}")
            rows.append({"window": name, "workload": "whole_day", "draw_index": d, "minutes": y.size, "q": qd,
                         "mean_w": float(y.mean()), **jc.modeled_utilization(y, qd)})
        checks[name] = {"minutes": int(x.size), "vector_files_verified": verified, "q_matches_step10b": verified + 1}
        s10b.rss_check(name)
    per = pd.DataFrame(rows)
    per.to_csv(OUT / "per_workload.csv", index=False)

    summary = []
    for name in WINDOWS:
        p = per[per.window == name]
        real = p[p.workload == "real"].iloc[0]
        for basis, nd in (("draws_0_99", 100),) + ((("draws_0_199", 200),) if name == "R1" else ()):
            d = p[(p.workload == "whole_day") & (p.draw_index < nd)].sort_values("draw_index")
            assert d.draw_index.tolist() == list(range(nd))
            rec = {"window": name, "basis": basis, "draws": nd, "minutes": int(real.minutes),
                   "mean_w_real": real.mean_w, "mean_w_max_rel_dev": float((d.mean_w - real.mean_w).abs().max() / real.mean_w)}
            for metric in ("offered", "capped"):
                v = d[metric].to_numpy()
                rec[f"{metric}_real_pct"] = 100 * real[metric]
                rec[f"{metric}_randomized_pct"] = 100 * float(v.mean())
                rec[f"{metric}_randomized_mcse_pp"] = 100 * float(v.std(ddof=1) / math.sqrt(nd))
                rec[f"{metric}_randomized_min_pct"] = 100 * float(v.min())
                rec[f"{metric}_randomized_max_pct"] = 100 * float(v.max())
                rec[f"{metric}_real_minus_randomized_pp"] = 100 * (real[metric] - float(v.mean()))
                rec[f"{metric}_share_draws_above_real"] = float((v > real[metric]).mean())
            summary.append(rec)
    sm = pd.DataFrame(summary)
    sm.to_csv(OUT / "summary.csv", index=False)

    lines = ["# Step 10D modeled demand-side capacity utilization", "",
             "W = I + 10·O; Q = strict 1% capacity of each workload's own vector; all minutes incl. zeros; whole-day rotation.",
             "Modeled demand-side capacity utilization — not measured GPU utilization or verified billable utilization.",
             "Capped metric assumes no carryover and simulates no queueing or request failures. Scale-free (independent of S).", "",
             "| Window | Basis | Offered: real / mean randomized (MCSE) | Offered diff (pp) | Capped: real / mean randomized (MCSE) | Capped diff (pp) |",
             "|---|---|---|---:|---|---:|"]
    for r in sm.itertuples():
        lines.append(f"| {r.window} | {r.basis} | {r.offered_real_pct:.2f}% / {r.offered_randomized_pct:.2f}% ({r.offered_randomized_mcse_pp:.3f}) | "
                     f"{r.offered_real_minus_randomized_pp:+.2f} | {r.capped_real_pct:.2f}% / {r.capped_randomized_pct:.2f}% "
                     f"({r.capped_randomized_mcse_pp:.3f}) | {r.capped_real_minus_randomized_pp:+.2f} |")
    (OUT / "utilization.md").write_text("\n".join(lines) + "\n")
    (OUT / "manifest.json").write_text(json.dumps({
        "inputs_sha256": {p.name: sha256_file(p) for p in (IN / "per_draw.parquet", IN / "real.parquet")},
        "implementation_sha256": {p: sha256_file(ROOT / p) for p in ("src/joint_capacity.py", "scripts/analyze_step_10d_utilization.py")},
        "checks": checks, "outputs_sha256": {p.name: sha256_file(p) for p in sorted(OUT.glob("*.csv")) + [OUT / "utilization.md"]}}, indent=1))
    print("\n".join(lines))
    print(sm[["window", "basis", "mean_w_max_rel_dev", "offered_share_draws_above_real", "capped_share_draws_above_real"]].to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
