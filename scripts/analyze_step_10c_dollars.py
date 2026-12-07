"""Step 10C part 1: illustrative replica and dollar economics from the saved Step 10B capacities (no new draws).

Reads outputs/step_10b_joint_capacity/{per_draw,real}.parquet (exact per-workload Q values) and applies the
locked Step 10C assumptions: W = I + 10 O (c0_r10), 1 % strict exceedance, whole-day rotation, draws 0-99 in
every window (R1 draws 0-199 reported separately), S in {3000, 6000, 12000} weighted units/s per 8-GPU replica,
annual rental-price equivalents from the published CoreWeave H200 on-demand price with illustrative 0/30/60 %
discounts.  Conditional illustration only: not costs, savings, floors or bounds.

Outputs (Git-excluded): outputs/step_10c_economics/{dollars.csv, dollars.md, manifest.json}
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import joint_capacity as jc  # noqa: E402
from src.checkpointed_rotation import sha256_file  # noqa: E402

IN = ROOT / "outputs" / "step_10b_joint_capacity"
OUT = ROOT / "outputs" / "step_10c_economics"
WINDOWS = ("R1", "R2_W1", "R2_W2", "R2_W3", "R3", "R4")
COMBO, TARGET, EXPERIMENT = "c0_r10", "1%", "whole_day"
RATES = {"heavily derated": 3000.0, "intermediate (reference)": 6000.0, "saturation-oriented": 12000.0}
HOURLY_ON_DEMAND = 65.12
PRICES = {"on-demand": round(HOURLY_ON_DEMAND * 8760, 2), "30% discount (reference)": round(HOURLY_ON_DEMAND * 8760 * 0.7, 2),
          "60% discount": round(HOURLY_ON_DEMAND * 8760 * 0.4, 2)}
assert PRICES == {"on-demand": 570451.20, "30% discount (reference)": 399315.84, "60% discount": 228180.48}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    pd_ = pd.read_parquet(IN / "per_draw.parquet")
    real = pd.read_parquet(IN / "real.parquet")
    outcomes = pd.read_csv(IN / "outcomes.csv")
    rows = []
    for window in WINDOWS:
        q_real = float(real[(real.window == window) & (real.real_experiment == "real") & (real.combo == COMBO) & (real.target == TARGET)].value.iloc[0])
        draws_all = pd_[(pd_.window == window) & (pd_.source == "saved") & (pd_.experiment == EXPERIMENT) &
                        (pd_.combo == COMBO) & (pd_.target == TARGET)].sort_values("draw_index")
        for basis, nd in (("draws_0_99", 100),) + ((("draws_0_199", 200),) if window == "R1" else ()):
            d = draws_all[draws_all.draw_index < nd]
            assert d.draw_index.tolist() == list(range(nd)), (window, basis)
            o = outcomes[(outcomes.window == window) & (outcomes.basis == basis) & (outcomes.experiment == EXPERIMENT) &
                         (outcomes.combo == COMBO) & (outcomes.target == TARGET)].iloc[0]
            assert abs(o.real - q_real) == 0 and abs(o.mean_randomized - d.value.mean()) < 1e-6 * q_real
            for rate_name, s in RATES.items():
                for price_name, k in PRICES.items():
                    rows.append({"window": window, "basis": basis, "rate_scenario": rate_name, "price_scenario": price_name,
                                 "q_real": q_real, "q_mean_randomized": float(d.value.mean()),
                                 "reduction_pct_of_real": float(o.reduction_pct_of_real), "q_mcse_pct_of_real": float(o.mcse_pct_of_real),
                                 "step10b_precision_status": o.status,
                                 **jc.replica_contrast(q_real, d.value.tolist(), s, k)})
    df = pd.DataFrame(rows)
    df.to_csv(OUT / "dollars.csv", index=False)

    def money(x):
        return f"{'−' if x < 0 else ''}${abs(x):,.0f}"

    lines = ["# Step 10C illustrative replica and dollar tables", "",
             "W = I + 10·O; < 1% of minutes exceeding; whole-day rotation; draws 0–99. Conditional illustration only.", "",
             "## Reference: S = 6,000 weighted units/s per 8×H200 replica; κ = $399,315.84 per replica-year (illustrative 30% discount on $65.12/h on-demand)", "",
             "| Window | Reduction % of real Q (MCSE) | Real replicas: continuous / integer | Mean randomized: continuous / integer (MCSE) | Incremental continuous | Incremental integer (GPUs) | Incremental annual rental-price equivalent (integer; continuous) |",
             "|---|---:|---|---|---:|---:|---|"]
    ref = df[(df.basis == "draws_0_99") & (df.rate_scenario == "intermediate (reference)") & (df.price_scenario == "30% discount (reference)")]
    for r in ref.itertuples():
        flag = "" if r.step10b_precision_status == "met" else " †"
        lines.append(f"| {r.window} | {r.reduction_pct_of_real:.2f} ({r.q_mcse_pct_of_real:.3f}){flag} | {r.real_continuous:.2f} / {r.real_integer} | "
                     f"{r.mean_randomized_continuous:.2f} / {r.mean_randomized_integer:.2f} ({r.mcse_randomized_integer:.2f}) | "
                     f"{r.incremental_continuous:+.2f} | {r.incremental_integer:+.2f} ({r.incremental_gpus_integer:+.1f}) | "
                     f"{money(r.incremental_annual_dollars_integer)}; {money(r.incremental_annual_dollars_continuous)} |")
    lines += ["", "## Sensitivity: incremental annual rental-price equivalent (integer basis), all rate × price scenarios", "",
              "| Window | S (units/s) | Real / mean randomized integer replicas | Incremental integer | Incremental continuous | On-demand $570,451.20 | 30% $399,315.84 | 60% $228,180.48 |",
              "|---|---:|---|---:|---:|---:|---:|---:|"]
    base = df[df.basis == "draws_0_99"]
    for window in WINDOWS:
        for rate_name, s in RATES.items():
            part = base[(base.window == window) & (base.rate_scenario == rate_name)].set_index("price_scenario")
            r0 = part.iloc[0]
            lines.append(f"| {window} | {s:,.0f} | {r0.real_integer} / {r0.mean_randomized_integer:.2f} | {r0.incremental_integer:+.2f} | "
                         f"{r0.incremental_continuous:+.2f} | " + " | ".join(money(part.loc[p].incremental_annual_dollars_integer) for p in PRICES) + " |")
    lines += ["", "## R1 original 200-draw basis (reference scenario)", ""]
    for r in df[(df.basis == "draws_0_199") & (df.rate_scenario == "intermediate (reference)") & (df.price_scenario == "30% discount (reference)")].itertuples():
        lines.append(f"R1 200 draws: real {r.real_integer}, mean randomized {r.mean_randomized_integer:.3f} integer replicas; incremental "
                     f"{r.incremental_integer:+.3f} integer / {r.incremental_continuous:+.3f} continuous; {money(r.incremental_annual_dollars_integer)} per year.")
    (OUT / "dollars.md").write_text("\n".join(lines) + "\n")
    (OUT / "manifest.json").write_text(json.dumps({"inputs_sha256": {p.name: sha256_file(p) for p in (IN / "per_draw.parquet", IN / "real.parquet", IN / "outcomes.csv")},
                                                   "implementation_sha256": {p: sha256_file(ROOT / p) for p in ("src/joint_capacity.py", "scripts/analyze_step_10c_dollars.py")},
                                                   "rates": RATES, "prices": PRICES}, indent=1))
    print((OUT / "dollars.md").read_text())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
