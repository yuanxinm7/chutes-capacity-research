# Technical appendix: The Capacity Cost of Overlapping Inference Demand

*Full technical source document for the main memo (`research_memo.md`), December 6, 2026. Prepared for review; not
for distribution. This is the complete earlier draft memo, with the interpretation corrections of the final
editorial review applied; empirical results are unchanged. All quantities are descriptive and conditional on the
stated counterfactuals and modeling assumptions. Section references (§) are to this appendix. Full provenance:
`research_notes.md` (Steps 1–10D), `assumptions.md`, `related_work.md`.*

---

## 1. Executive summary

The original question asked how much additional GPU capacity is associated with accounts' demand coinciding,
relative to randomized traffic, and what that capacity costs. This memo answers it in **relative workload units**:
the capacity a fixed fleet would need so that fewer than 1% of minutes exceed it. It gives **no calibrated** absolute
GPU, dollar or MW estimate, because none of the reviewed public benchmarks establishes latency-qualified
throughput that would credibly convert workload into GPUs (Decision C, §9). It does give illustrative replica and rental-price scenarios under stated,
uncalibrated throughput and price assumptions (§8); these are conditional illustrations, not estimates.

**Principal findings**

1. **The alignment contrast varies widely across windows and is not a universal premium.** Under whole-day
   rotation of each account's demand, the 1% joint-workload capacity of the real traffic exceeds the mean randomized
   capacity by different amounts in each window (reduction relative to real, across six illustrative weightings):

   | Window | Reduction |
   |---|---|
   | R1 | 18.5–19.3% |
   | R2 W1 | 5.1–7.0% |
   | R4 | 5.9–6.1% |
   | R3 | 2.0–3.2% |
   | R2 W3 | −3.2 to −1.0% |
   | R2 W2 | −3.8 to −2.4% |

   In the two few-account windows (R2 W2 and W3) randomization *raises* required capacity.
2. **Under the tested counterfactuals, longer-timescale structure is associated with larger contrasts than the
   alignment disrupted by within-hour rotation.** Preserving each account's hourly totals removes almost all of the
   contrast (within-hour rotation: −1.8% to +1.2% across all windows and weightings; −0.6% to +0.6% at W = I + 10·O).
   This does not show that sub-hourly alignment can generally be ignored in capacity models.
   Preserving daily totals leaves R1 only 4.0–6.0%, against 18.5–19.3% for whole-day rotation. In R3 and R4, by
   contrast, the larger within-day effects (6.4–8.4% and 11.3–12.4%) are consistent with a shared time-of-day rhythm.
3. **In the observed 42-day round-2 period, the long-window contrast is dominated by nonstationarity.** Over that
   period, unrestricted whole-day rotation
   gives 25.4–28.8%. Rotation confined to demand regimes gives about 10%, and within-week rotation about 8%.
   Randomization that mixes high- and low-demand weeks inflates the apparent alignment effect.
4. **Account diversity alone does not explain the magnitude.** The most diversified window (R4, about 386 effective
   input accounts) has about a third of R1's contrast (R1 has about 65).
5. **Joint analysis broadly confirms the marginal results.** Combining input and output tokens minute by minute
   (rather than using separate input or output p99s) leaves the main signs and orderings unchanged across all six
   illustrative cache/output weightings, with documented exceptions: two near-zero within-hour cells change sign, R2 W1
   and R4 swap order (near-tie) at the highest weights, and random-minute exceeds whole-day except at one R2 W3 point
   (§7). Joint contrasts are usually slightly *smaller* than the input-only marginal contrast, by up to about
   3 pp.
6. **Economic translation is proportional but conditional.** Under a common hypothetical serving configuration and
   capacity-proportional linear cost, the relative modeled infrastructure-cost contrast equals the relative capacity
   contrast above. Absolute replicas, dollars and MW require a sustainable replica throughput that the evidence does
   not supply.
7. **Larger Chutes accounts show smaller alignment contrasts, but the comparison is confounded by concentration.**
   In all six windows the largest 1% of accounts have a smaller whole-day contrast than the other 99%, by 1.1 to
   41 pp. The gap meets the precision criterion with a consistent sign across draws in four windows; R2 W3 fails the
   precision criterion and R4's sign varies across draws. Large accounts are also individually steadier. However,
   the large groups amount to only 1.2–10.2 effective accounts (joint-workload-weighted), and R2 W2 and W3 are dominated by a single account. "Large on Chutes" is not a contract customer (§10).
8. **An illustrative dollar scenario, conditional on unverified throughput.** Assume 6,000 weighted units/s per
   8×H200 replica and $399,316 per replica-year. The modeled contrast then corresponds to:

   | Window | Contrast per year |
   |---|---:|
   | R1 | +$15.8M |
   | R2 W1 | +$5.9M |
   | R3 | +$0.7M |
   | R4 | +$0.8M |
   | R2 W2 | −$1.5M |
   | R2 W3 | −$0.7M |

   These are **rental-price equivalents**, not infrastructure-ownership TCO. They value each window's modeled capacity
   at 8,760 rental hours per year and do not show that the observed pattern or contrast persists for a year.
   Decision C is unchanged (§8).
9. **Modeled demand-side utilization is higher under randomization wherever capacity falls.** Rotation conserves total
   workload, so the mean is identical across workloads. With each workload sized at its own 1% capacity, modeled
   offered utilization is 72–83% for the real traffic. It is 16.8 pp lower than randomized in R1, 4.8–4.9 pp lower in
   R2 W1 and R4, and 2.4 pp lower in R3. It is 2.2 pp higher in R2 W2 and 0.8 pp higher in R2 W3. Capped
   utilization differs from offered by ≤ 0.12 pp. These are modeled demand-side ratios, not measured GPU or billable
   utilization, and not a formal upper bound on GPU utilization. Offered utilization follows from the invariant mean
   workload and each draw's capacity; capped utilization additionally depends on exceedance magnitudes. Neither is
   independent corroboration of the capacity results (§8).

**What this memo does not claim**
- A universal rush-overlap premium.
- Causal effects of account diversity.
- A causal decomposition of temporal alignment.
- Historically verified H200 deployment.
- Measured R4 encryption overhead.
- Request-level latency attainment.
- Attainable GPU savings.
- Novelty beyond what the literature review supports (§11).

---

## 2. Research question and real-traffic dataset

**Question.** Within a released production LLM-inference trace, how much higher is the capacity needed to serve the
*observed* timing of accounts' demand than the capacity needed if each account's demand were re-timed at random?
How should that difference be translated into infrastructure economics? This corresponds to Steps 1–2 of the
original research statement. Its later steps were not undertaken:
- spare sizing by startup delay;
- surprise-spike baselines;
- simulation;
- pricing;
- multi-layer contracts.

**Data.** The Chutes production trace released with Nixon et al. (2026), arXiv:2608.13573.
- **Content.** Request-level rows with an anonymized account (`user_id`, re-hashed every round of about three
  months), model service (`chute_id`), start and completion timestamps normalized to 1970, recorded input/output
  tokens, and TTFT.
- **Scope.** One model, DeepSeek-V3-0324, in six 14-day windows (20,160 minutes each):

  | Window | Round | Chute | Notes |
  |---|---:|---|---|
  | R1 | 1 | `154ad01c-…` | The original pilot |
  | R2 W1 | 2 | `154ad01c-…` | Consecutive 14-day window |
  | R2 W2 | 2 | `154ad01c-…` | Consecutive 14-day window |
  | R2 W3 | 2 | `154ad01c-…` | Consecutive 14-day window |
  | R3 | 3 | `154ad01c-…` | |
  | R4 | 4 | `0df3133d-…` | The TEE-labeled DeepSeek-V3-0324-TEE service: a different chute and a separate account space |

  The full 42-day round-2 period is kept as complementary nonstationarity evidence.
- **Invocation counts** (84 observation days: R1, the 42-day R2 period covering W1–W3, R3, R4). Offered invocations
  (all valid-account invocations, including those with missing token counts): 103,445,671 / 224,919,899 /
  26,297,193 / 13,979,858, total 368,642,621. Included in the primary recorded-token workload (both token fields
  recorded, input ≤ 131,072): 98,760,905 / 202,473,255 / 25,138,899 / 13,890,586, total 340,263,645.
- **Excluded invocations.** The remaining 28,378,976 are excluded. They include missing-token invocations and other
  ineligible records, such as inputs above the cap. Excluded invocations contribute no workload to the primary
  analysis; this does not mean that all of them lack recorded tokens.
- **Workload measure.** Recorded tokens are attributed to each request's start minute. Primary workload excludes
  inputs above 131,072 tokens; a 163,840-token sensitivity is also reported.
- **Accounts.** Accounts are platform identifiers, not firms. Identities are never matched across rounds.

**Measurement facts that bound interpretation**
- **Missing tokens.** 0.6–14.8% of offered invocations have missing token counts. Missing counts are always joint
  (input and output together) and concentrate in the busiest *offered-request* minutes. Those invocations carry no
  recorded workload, and their compute is unknown.
- **Cached tokens.** The cached-token field is null throughout, which is not the same as zero.
- **Source verification.** The 31 request-level source files were checked by size only, not cryptographically.

---

## 3. Counterfactual methodology and limitations

**Capacity statistic.** For each workload vector (the real one, and every randomized draw separately), capacity
under a target α is the smallest level C such that strictly fewer than α·n minutes exceed it:
- All minutes count, including zero-demand minutes.
- Equality with C is not an exceedance.
- This makes C the order statistic x_(n − ceil(αn) + 1). For 14 days that is x_(19959) at the 1% primary target
  (the p99), and x_(20140) / x_(19153) for the 0.1% / 5% sensitivities.

The order of operations (approved) is:
1. joint per-minute workload;
2. the order statistic;
3. independently for the real workload and each draw;
4. the mean and distribution over draws;
5. real minus mean.

Capacity is never computed from averaged vectors or combined marginal statistics. The comparison is reported as:
- **reduction** = (real − mean randomized)/real;
- **excess** = (real − mean randomized)/mean randomized.

Reduction relative to real is the primary convention. The two are expressions of the same result. For example, R1's
whole-day reduction of 18.6% at W = I + 10·O corresponds to an excess of 22.85% (saved statistic, draws 0–99).

**Counterfactuals.** Each account's own series is circularly re-timed with a random account-specific offset, drawn
independently per account and per draw; aggregate demand is then recomputed.

| Counterfactual | Re-timing | What it preserves |
|---|---|---|
| **Whole-day** (main) | One whole-day offset (0–13 days) per account; the whole 14-day series rotates circularly | Each account's full minute sequence and its clock time of day; disrupts day-to-day alignment across accounts |
| **Within-day** (main) | One minute offset (0–1,439) per account, applied repeatedly as a circular rotation inside every day | Each account's daily totals and within-day sequence (wrapped at midnight); disrupts its time-of-day alignment |
| **Within-hour** (main) | One offset (the within-day offset mod 60) per account, applied repeatedly inside every clock hour | Each account's hourly totals; the aggregate hourly series is exactly real |
| **Random-minute** (main) | One arbitrary minute offset per account (whole-day offset plus within-day minute), rotating the whole 14-day series circularly | Each account's workload distribution and circular temporal structure; disrupts alignment with clock time and with other accounts |
| Within-week (supporting) | Rotation inside each week | Each account's weekly demand |
| Top-10 fixed (supporting) | As whole-day, for all but the ten largest accounts | Those accounts' real timing |
| Regime-preserving (supporting; R2) | Rotation inside predetermined demand regimes | Demand regimes |
| 163,840-cap (supporting) | Matched sensitivity at the higher input cap | — |

**Draws.** 100 per experiment per window. R1's original experiments have 200 draws, reported separately; matched
comparisons use draws 0–99.

**Inventory.** 1,400 run-level draw iterations and 5,300 counterfactual scenario realizations. This excludes
compatibility replicas and validation reproductions, and some realizations reuse draw identities.

**Validation.**
- Every draw vector was sha256-verified against its completion record.
- Recomputed marginal p99s match the saved values exactly.
- The temporal invariants (preserved hourly and daily totals) hold exactly.

**Limitations**
- **Not feasible interventions.** The counterfactuals are synchronization-blind re-timings, not demand-management
  interventions. Their contrasts are neither bounds nor attainable savings.
- **Not a decomposition.** No additive decomposition across timescales is implied. p99 is nonlinear, and each
  transformation alters different features.
- **Arrival minutes, not GPU execution.** Sub-minute bursts, queueing and decode spill-over are invisible.
- **Arbitrary boundaries.** Clock-hour and normalized-midnight boundaries are arbitrary, and the regime boundary is
  data-derived.
- **Six observational windows** are not a representative sample of providers, models or periods.

---

## 4. Six-window empirical comparison

**Primary results, marginal input-token p99** (accepted Step 7 values; draws as above):

| Window | Real input p99 (tokens/min) | Whole-day reduction | Draws ≥ real |
|---|---:|---:|---:|
| R1 | 50.8M | 19.7% | 0/200 |
| R2 W1 | 63.3M | 7.7% | 0/100 |
| R2 W2 | 34.5M | −2.2% | 97/100 |
| R2 W3 | 29.3M | −1.6% | 86/100 |
| R3 | 15.9M | 3.4% | 0/100 |
| R4 | 10.1M | 5.9% | 0/100 |

**Output-token reductions:** 20.6%, 3.5%, −4.0%, −3.0%, 1.5% and 5.6% (same window order as the table above).

**Interpretation (descriptive).** R1's contrast is substantial but not representative. Positive contrasts recur in
R2 W1, R3 and R4, at roughly one-sixth to two-fifths of R1's size (R3 3.4%, R4 5.9% and R2 W1 7.7%, against R1's
19.7%). The concentrated windows are near zero or negative. Every
negative and near-zero result is retained.

---

## 5. Account diversity and synchronization

**Diversity**
- **Effective accounts** (inverse Herfindahl of input-token shares): R1 65, R2 W1 28, R2 W2 2.2, R2 W3 2.9, R3 86, R4
  386.
- **Concentrated windows.** Only R2 W2 and W3 (2–3 effective accounts) match their negligible or negative contrasts.
  Their dominant accounts' daily totals move in opposite directions.
- **Diverse windows.** Here the ordering by diversity does not follow the ordering by contrast.

**What R1's large contrast coincides with** (Step 8, descriptive, post hoc metrics disclosed):
- **Dominant day-scale co-movement.** 70% of aggregate minute variance is between days, against 12–14% in R3/R4.
  Daily totals covary across accounts about 10× more strongly.
- **24.7% week-over-week input growth.**
- **Stronger within-hour co-movement per account pair.**

**What it does not coincide with:** burstier accounts, broader peak participation, or a stronger daily rhythm.

**No causal claims.** No causal effect of diversity is estimated, and accounts are not independent demand sources.

---

## 6. Temporal-scale sensitivity

**1% joint capacity, reduction relative to real.** Range over the six weightings, with the c = 0, r = 10 value in
brackets:

| Window | Whole-day | Within-day | Within-hour | Random-minute |
|---|---|---|---|---|
| R1 | 18.5–19.3 [18.6] | 4.0–6.0 [4.6] | 0.2–1.2 [0.6] | 20.2–22.5 [21.1] |
| R2 W1 | 5.1–7.0 [6.4] | 1.6–1.8 [1.6] | −0.2 to 0.0 [−0.1] | 5.2–7.7 [7.0] |
| R2 W2 | −3.8 to −2.4 [−2.8] | 0.2–0.5 [0.3] | −0.1 to 0.0 [0.0] | −3.3 to −1.7 [−2.1] |
| R2 W3 | −3.2 to −1.0 [−1.0] | −3.5 to −0.9 [−1.5] | −1.8 to −0.2 [−0.6] | −3.4 to −0.4 [−0.6] |
| R3 | 2.0–3.2 [2.9] | 6.4–8.4 [7.9] | −0.2 to 0.0 [−0.1] | 8.0–10.5 [10.0] |
| R4 | 5.9–6.1 [5.9] | 11.3–12.4 [12.2] | −0.4 to −0.2 [−0.4] | 12.9–14.2 [14.0] |

**Findings**
- **The alignment disrupted by the tested within-hour rotation is a minor term in these traces.** Its contrast is at
  most about 1.2% of capacity, and negative in several windows (as low as −1.8%). This is specific to the tested
  rotation (one repeated offset per account inside each clock hour) and to minute aggregation. It does not establish
  that sub-hourly alignment can generally be ignored in capacity models; sub-minute bursts are not observed.
- **R1's contrast mostly depends on moving demand across days** (day-scale co-movement and growth).
- **In R3 and R4, the results are consistent with a shared time-of-day rhythm.** Within-day rotation exceeds whole-day
  rotation by
  about 5 and 6 pp there.
- **Paired contrasts are many times their Monte Carlo standard errors** in the converged windows. Examples
  (within-hour minus within-day, c0_r10): R1 −4.0 pp (MCSE 0.02); R4 −12.6 pp (0.03).
- **No decomposition.** These are sensitivity results, not an attribution of the alignment effect to timescales.

---

## 7. Joint-workload capacity sensitivity

**Model.** W_t = (1 − c)·I_t + r·O_t.
- **Grid.** Cached-input fraction c ∈ {0, 0.5} and relative output-token weight r ∈ {3, 10, 30}. These are
  illustrative assumptions, not measured cache fractions or benchmark-calibrated weights.
- **Effective weights.** After the common input multiplier is factored out, the effective output weights are 3, 6, 10,
  20, 30 and 60.
- **Identification.** Relative contrasts depend only on the effective weight. They therefore cannot separate caching
  from output-token intensity.

**Robustness**
- **Signs.** Across all six points, each window's sign is unchanged except two near-zero within-hour cells, which
  straddle zero.
- **Window ordering.** Unchanged, apart from a near-tie swap between R2 W1 and R4 at the highest weights.
- **Timescale ordering.** Unchanged, with one exception: random-minute exceeds whole-day everywhere except at one
  R2 W3 weighting. Near-zero results can also change sign between exceedance targets (below).
- **Spread.** The spread across weights is at most 3.4 pp at 1%, and at most 2.5 pp in the positive 14-day windows.

**Joint vs marginal.** The joint analysis does not materially change the conclusions drawn from the separate input
and output p99s. Because input and output peaks do not coincide perfectly, the joint contrast usually lies at or
below the smaller marginal contrast. Examples:
- R1 whole-day: 18.5–19.3%, against 19.7% (input) and 20.7% (output).
- R1 within-day: 4.0–6.0%, against 7.0% and 5.9%.

**Exceedance sensitivity** (whole-day reduction %, c = 0, r = 10):

| Window | 0.1% | 1% | 5% |
|---|---:|---:|---:|
| R1 | 18.9 | 18.6 | 17.3 |
| R3 | 5.7 | 2.9 | 1.2 |
| R4 | 5.9 | 5.9 | 3.7 |

Positive contrasts are generally larger at stricter targets, though R2 W1 is non-monotonic. Near-zero results can
change sign between targets.

**Precision** (unchanged prospective criterion, evaluated separately per target):

| Target | Joint outcomes meeting it |
|---|---:|
| 1% | 278 of 294 |
| 0.1% | 237 of 294 |
| 5% | 294 of 294 |

- **1% failures** occur only in R2 W3, which also failed for marginal output p99.
- **0.1% failures** occur in the round-2 windows.
- **Effect on conclusions.** None affects a stated conclusion. No additional draws were run.

---

## 8. Conditional infrastructure economics

**Definitions**
- Q: a 1%-exceedance joint capacity, in workload units per minute. Q_R is the real capacity and Q̄ the mean
  randomized capacity.
- S: the sustainable throughput, in workload units per second, of one replica of a *common hypothetical* serving
  configuration that meets the service objective. S must be measured for the same index and workload mix.
- κ: an annual capacity cost per replica. κ is an interchangeable parameter. It can be an annual **rental price**
  per replica (the illustrative scenario below uses this) or an annual **ownership cost** per replica, κ_own
  (amortized capital plus operating cost). The equations are identical for either; only the interpretation changes.

**Equations**
- **Continuous replica-equivalent capacity:** R = Q / (60·S). Units: (units/min) / ((s/min)·(units/s per replica)) =
  replicas.
- **Illustrative annual capacity-proportional cost difference:** ΔK = κ·(Q_R − Q̄) / (60·S).
- **Relative cost difference:** ΔK/K_R = (Q_R − Q̄)/Q_R, which is exactly the capacity reduction of §§4–7.

**Conditions for the relative result.** It holds only under:
- linear capacity-proportional cost;
- the same S for real and randomized workloads;
- continuous (non-integer) capacity.

Under those conditions, a 6% capacity reduction (R4 whole-day) corresponds to a 6% difference in that modeled cost
component. A −2.8% reduction (R2 W2) means randomized timing would *cost more*. No calibrated S, κ, fleet, dollar or
MW figure exists; the illustrative scenarios below use stated, uncalibrated values. The modeled contrast in physical rate terms is ΔQ/60. For example, R1 whole-day at
c = 0, r = 10 gives about 237,000 index tokens/s, which becomes replicas only after division by an unknown S.

**Five quantities kept distinct**
1. **Relative continuous workload capacity** (measured).
2. **Conditional capacity-proportional infrastructure cost** (the same ratio, under the assumptions above).
3. **Physical integer replica requirements:** N = ceil(Q/(60·S)) per workload, which can differ from the continuous
   value by up to one replica. Computed only in the illustrative scenarios below, for hypothetical S.
4. **Fixed infrastructure costs.** These do not scale with Q.
5. **Actual expenditure and energy.** These depend on the historical fleet, utilization, prices and power. None is
   observed.

**What could change absolute outcomes**
- integer rounding;
- nonlinear or stepwise costs;
- queueing and latency tails within the minute;
- unknown caching;
- hardware- and mix-dependent throughput.

**Not savings.** The counterfactual contrasts are not economically achievable savings. Randomized traffic is not a
feasible operating policy.

### Illustrative replica and dollar scenario (conditional; does not reverse Decision C)

**Inputs, by type**

| Type | Input | Value |
|---|---|---|
| Observed | Q per workload | Step 10B exact 1% statistic, W = I + 10·O, whole-day draws 0–99 |
| Benchmark measurement (proxy) | SGLang PR #5571 "H200 Benchmark" (April 20, 2025), 10,000-in / 500-out | 8,130.91 + 10 × 406.55 = 12,196 units/s |
| Hypothetical | Replica service rate S | 3,000, **6,000 (reference)** or 12,000 units/s per 8×H200 replica |
| Published price | CoreWeave HGX H200 8-GPU on demand | $65.12/h × 8,760 h = $570,451/yr (retrieved December 6, 2026) |
| Hypothetical | Commitment discount | **30% ($399,316, reference)** or 60% ($228,180), applying the advertised "up to 60%" |

- **About the benchmark.** The offered request rate was 10 req/s and the achieved request throughput 0.81 req/s, at a
  21 s median TTFT. The run is overloaded and fails S0. The gap between offered and achieved rates measures overload; it does not
  mean the uncompleted requests were rejected. Its
  model revision and precision are not stated.
- **About the rates.** None of the three rates is latency-qualified, and sustainable throughput could be lower than 3,000.

**Method.** Each real or randomized workload is sized separately:
- continuous replicas R = Q/(60·S);
- integer replicas N = ceil(Q/(60·S)).

Differences are the real value minus the mean over randomized draws. Dollars are the integer difference × κ.

**Reference scenario: S = 6,000 units/s, κ = $399,315.84 per replica-year**

| Window | Capacity reduction | Real replicas (continuous / integer) | Mean randomized (continuous / integer) | Δ replicas (continuous / integer) | Δ GPUs | Δ annual rental-price equivalent |
|---|---:|---|---|---|---:|---:|
| R1 | 18.6% | 212.4 / 213 | 172.9 / 173.4 | +39.5 / +39.6 | +317 | +$15.8M |
| R2 W1 | 6.4% | 232.7 / 233 | 217.8 / 218.3 | +14.9 / +14.7 | +118 | +$5.9M |
| R2 W2 | −2.8% | 127.8 / 128 | 131.4 / 131.8 | −3.5 / −3.8 | −31 | −$1.5M |
| R2 W3 | −1.0%‡ | 116.0 / 116 | 117.1 / 117.7 | −1.2 / −1.7 | −13 | −$0.7M |
| R3 | 2.9% | 58.5 / 59 | 56.8 / 57.2 | +1.7 / +1.8 | +15 | +$0.7M |
| R4 | 5.9% | 36.5 / 37 | 34.3 / 35.0 | +2.2 / +2.0 | +16 | +$0.8M |

- **‡ R2 W3 precision.** This cell only narrowly meets the precision criterion, and neighbouring settings do not.
- **Monte Carlo error.** The MCSE of the dollar figures is ≤ $92k.
- **R4 is resolution-limited.** Every randomized draw needs exactly 35 replicas.

**Reading.** If one eight-H200 replica provided 6,000 weighted workload units per second at an annual rental price of
$399,315.84, the observed-versus-randomized modeled capacity contrast would correspond to approximately:
- +$15.8 million per year in R1;
- +$0.7–0.8 million in R3 and R4;
- −$1.5 million in R2 W2, where randomized timing would require *more* capacity.

**Sensitivity** across the nine S × price scenarios (supporting tables in `research_notes.md`):

| Window | Range per year |
|---|---|
| R1 | $4.6M to $44.9M |
| R2 W1 | $1.7M to $17.1M |
| R3 | $0.23M to $1.6M |
| R4 | $0.23M to $2.3M |
| R2 W2 | −$0.5M to −$4.1M |
| R2 W3 | −$0.25M to −$1.6M |

**Throughput and price uncertainty pull in opposite directions.**
- Lower sustainable throughput raises replica counts and every dollar magnitude.
- Lower contracted prices shrink those magnitudes.
- Neither is established, so the net direction of error is unknown.

**What these figures are not.** They are not floors, ceilings, expected costs, confidence intervals, engineering
bounds, actual Chutes costs, achievable savings, historical fleets, or evidence of SLO attainment. No MW figure is
computed.

**Annualization.** Each annual figure values the modeled capacity implied by one 14-day observation window at
8,760 rental hours per year. It does not establish that the observed demand pattern or capacity contrast persists
throughout a year.

**Rental-price equivalents, not ownership TCO.** Every dollar figure above values replicas at a published rental
price, with or without an illustrative discount. It is what renting the modeled capacity difference would cost at that
price. It is **not** the total cost of owning the infrastructure:
- An owner's cost combines amortized hardware capital, cost of capital, power, facility, networking and operations.
  It can differ from a rental price in either direction.
- The same conversion applies with an ownership input: ΔK_own = κ_own·ΔN, or κ_own·ΔQ/(60·S) on the continuous
  basis, where ΔN is the integer replica difference in the tables above.
- **κ_own (annual ownership cost per 8×H200 replica) is an interchangeable, externally sourced economic parameter.**
  No value is used or implied here; substituting a sourced κ_own changes only the dollar scale, not the method.
- One external source of this kind of input is the SemiAnalysis AI Cloud & TCO Model
  (https://semianalysis.com/ai-cloud-tco-model/). It was supplied as a reference and not retrieved or reviewed for
  this memo.

### Modeled demand-side capacity utilization (Step 10D)

**Definitions.** W = I + 10·O per minute, an illustrative index whose output weight is not a measured resource-cost
ratio. Each workload (real or one randomized draw) has its own strict 1% capacity Q,
and every observation minute counts, including zeros.
- **Offered utilization** = mean(W_t)/Q.
- **Capped utilization** = mean(min(W_t, Q))/Q.

**Labels and assumptions**
- These are **modeled demand-side capacity utilization**. They are **not** measured GPU utilization, not verified
  billable utilization, and not a formal upper bound on GPU utilization. Offered utilization follows from the
  invariant mean workload and the per-draw Q. Capped utilization additionally depends on exceedance magnitudes. Neither
  is independent corroboration of the capacity results.
- The capped metric assumes demand above Q is not carried over to later minutes. It does not simulate queueing or
  request failures.
- Under the continuous linear workload model both ratios are independent of absolute throughput S.

**Method.** Each metric is computed separately for the real workload and for every saved whole-day draw, and the
per-draw ratios are then averaged. Only existing saved vectors are used; every Q reproduces the Step 10B value exactly.
Primary basis is draws 0–99; R1's 200-draw result differs by only 0.01 pp (offered −16.85 pp, against −16.84 pp).

| Window | Offered: real | Offered: mean randomized (MCSE) | Δ offered, real − randomized | Capped: real | Capped: mean randomized (MCSE) | Δ capped, real − randomized |
|---|---:|---:|---:|---:|---:|---:|
| R1 | 73.68% | 90.52% (0.06) | −16.84 pp | 73.67% | 90.51% (0.06) | −16.84 pp |
| R2 W1 | 71.71% | 76.62% (0.05) | −4.91 pp | 71.70% | 76.61% (0.05) | −4.91 pp |
| R2 W2 | 82.20% | 80.00% (0.09) | +2.20 pp | 82.19% | 79.99% (0.09) | +2.21 pp |
| R2 W3 | 83.14% | 82.34% (0.16) | +0.80 pp‡ | 83.02% | 82.23% (0.16) | +0.79 pp‡ |
| R3 | 79.78% | 82.14% (0.03) | −2.36 pp | 79.74% | 82.12% (0.03) | −2.37 pp |
| R4 | 75.73% | 80.51% (0.03) | −4.79 pp | 75.71% | 80.49% (0.03) | −4.79 pp |

‡ In R2 W3, 30 of 100 draws have higher utilization than the real workload and 70 have lower, on both metrics, so the
sign is not uniform across draws. In every other window all draws fall on the same side of the real workload on both
metrics (100 of 100; R1 also 200 of 200), as recorded in the saved `outputs/step_10d_utilization/per_workload.csv`.

**Reading**
- **For offered utilization, the difference comes entirely from Q.** Whole-day rotation conserves each account's total. Mean W is therefore
  identical for the real workload and every draw (checked: zero deviation). Real offered utilization divided by
  mean randomized offered utilization approximately equals 1 minus the §7 capacity reduction. It is not exact, because
  the randomized mean is taken over 1/Q per draw.
- **Capping changes almost nothing.** Fewer than 1% of minutes exceed Q, by small amounts. Offered and capped
  utilization therefore differ by 0.01–0.12 pp.
- **No latency headroom is modeled.** Capacity is sized exactly at the minute-level 1% statistic, with no latency headroom
  and no sub-minute burstiness. The model does not establish how these levels relate to achieved hardware
  utilization in a real fleet. The levels should be read only as a comparison between real and randomized workloads under the same model.

---

## 9. Throughput-calibration evidence and Decision C

**Observed service (API-side, Step 10A).** The trace's latency is API-side, under unknown historical hardware and
configuration.
- **TTFT p95:** R1 10.5 s; R3 4.4 s.
- **TPOT-proxy p50:** R1 32 ms; R3 20 ms.
- **R1 vs R3.** R3 is faster in every prompt-length cell.
- **R4** (TTFT p95 6.3 s, TPOT proxy 60 ms) is reported separately. Its timestamps may follow a different measurement
  regime (inferred from API code history, unverified), and no encryption overhead is inferred.

**Interpretation limits**
- **Missing TTFT** means no recorded first-token measurement, not necessarily no delivered token.
- **Busy minutes and selection.** The finding that the busiest minutes show no worse recorded latency is conditional
  on measurement availability and may reflect selection. The share of streaming invocations without a recorded TTFT
  is not higher in the busiest input-ranked minutes; for example, R1 3.3% (high) vs 5.9% (ordinary) vs 10.1% (low).
- **R1 and R3 configurations.** They share a chute identifier but are not verified identical configurations.
- **Joint attainment.** Observed joint attainment of the service objective cannot be computed from the saved
  marginal histograms.

**Hypothetical service objective S0.** S0 is a modeling requirement, not a historical SLA. Per streaming request:
- TTFT ≤ 2.0 s + L_in/8,000 s;
- TPOT ≤ 50 ms;
- both met jointly for ≥ 95% of requests.

**Benchmark evidence.** Ten primary sources were reviewed. None reports joint, latency-qualified sustained throughput
for this model on H200 with trace-like request lengths:
- The H200 sources are median-only, fail the TPOT bound, or report burst saturation.
- The one latency-qualified sustained-rate result is on B200 with a reasoning workload.

**Decision C.** The evidence is insufficient for credible absolute fleet sizing. Any GPU count would stack
extrapolations across:
- model revision;
- hardware;
- workload mix;
- percentile;
- joint attainment;
- offered rate;
- cache state.

Such a count would look precise without being credible. Calibrated absolute GPU, dollar and MW estimates are
therefore withheld. The replica and rental-price figures in §8 are conditional illustrations under stated
hypothetical throughput, not calibrated estimates; no MW figure is computed.

---

## 10. Account-size representativeness and contractual capacity risk

**Question.** Chutes serves many small pay-per-use accounts. Do its larger accounts behave differently?

**Method.** Within each window:
- "Large" accounts are the top 1% of eligible accounts by recorded input tokens (rule fixed before any result was
  seen). The remaining 99% are "smaller".
- Both groups are re-timed with the *same* saved whole-day offsets, replayed deterministically.
- The two subgroup vectors reproduce every saved aggregate draw exactly.

| Window | Large: share of workload / effective accounts (W-weighted)¹ | Large reduction | Smaller reduction | Large − smaller (pp) |
|---|---|---:|---:|---:|
| R1 | 26% / 5.8 | 9.7% | 20.1% | −10.4 |
| R2 W1 | 29% / 2.2 (one account 67%) | −10.7% | 30.7% | −41.4 |
| R2 W2 | 75% / 1.2 (one account 91%) | −2.9% | 7.4% | −10.3 |
| R2 W3 | 70% / 1.4 (one account 84%) | −2.3%† | 5.5% | −7.8† |
| R3 | 28% / 6.0 | −1.2% | 6.3% | −7.5 |
| R4 | 17% / 10.2 | 3.9% | 4.9% | −1.1 (72/100 draws < 0) |

¹ Effective accounts are the inverse Herfindahl index of account shares. §5 weights accounts by their shares of recorded input tokens over the whole window; this table weights them by their shares of the joint workload W within each group. The two counts are different measures and are not directly comparable.

**Observed patterns**
- **Size contrast.** Large accounts have smaller contrasts in every window. The difference meets the precision
  criterion with all 100 draws negative in four windows (R1, R2 W1, R2 W2, R3). In R2 W3 all draws are negative but
  the precision criterion is not met (†). In R4 the difference is small and its sign varies (72 of 100 draws
  negative).
- **Steadiness.** Large accounts are individually steadier: median daily-demand CV 0.51–0.85, against 0.95–1.49.
  They are also active in more minutes.
- **Smaller accounts.** Their contrast is positive in every window. In the highly concentrated R2 W2 and W3, the
  large-account groups show negative contrasts (−2.9% and −2.3%†) and the smaller-account groups positive ones (7.4%
  and 5.5%). This is consistent with concentration playing a large role, but it does not attribute the negative
  full-window results to the dominant accounts. Capacity contrasts are not additive across groups, because the 1%
  order statistic is nonlinear.

**Why this is weak evidence about customer size.** The size split is confounded by concentration.
- **Mechanism.** One account's circular rotation leaves its own capacity unchanged. A group of a few dominant
  accounts therefore offers little alignment to break, whatever their behaviour.
- **Concentration-dominated windows.** R2 W2 and W3 (and R2 W1's large group) are concentration-dominated and carry
  little evidentiary weight.
- **Less concentrated large groups.** In R1, R3 and R4 (5.8–10.2 effective large accounts, still few) the direction
  holds, but its magnitude
  ranges from 10 pp to about 1 pp.
- **Steadiness is not low synchronization.** R1's large accounts are steadier yet strongly co-moving (net covariance
  share 0.77). They still retain a 9.7% contrast.
- **No separation of causes.** The diagnostics cannot separate steadiness, synchronization and concentration.

**External validity.**
- **Size is not contract status.** "Large on Chutes" is not an enterprise or contract customer, and the trace has no
  contractual labels.
- **What could transfer.** If contract-heavy clouds serve fewer, larger and steadier tenants, their alignment
  contrasts could be smaller than Chutes' full-window figures.
- **What cannot.** These data establish no magnitude or direction for any CoreWeave or Crusoe capacity premium, and
  no enterprise discount is derived.

**Demand patterns versus who bears the risk.** Contracts change who bears the cost of alignment, separately from how
demand is aligned:
- **CoreWeave.** Committed contracts were 96% of its 2024 revenue. They reserve capacity "typically two to five years,
  on a take-or-pay basis", and on-demand access serves "burst workloads" (S-1/A, March 11, 2025).
- **Crusoe.** Reservations are offered for "discounted pricing", and "usage exceeding your reserved quantity ... is
  billed as on-demand" (Reservations overview).
- **Who absorbs idle capacity.** Under such contracts, idle reserved capacity largely falls on the customer, and burst
  demand is priced separately. A pooled pay-per-use API absorbs peak-driven capacity itself.
- **Consequence.** Identical alignment patterns can therefore imply different economic exposure for a pooled
  inference API and for a contract-heavy reserved GPU cloud.

---

## 11. Limitations and the minimum evidence for absolute estimates

**Limitations**
- **Scope.** One model; six windows; arrival-attributed recorded tokens.
- **Unmeasured workload.** Missing-token invocations and caching are unmeasured.
- **Unverified semantics and normalization.** These include the timestamp origin and the regime mapping.
- **Accounts.** Accounts are not firms, and identities cannot be linked across rounds.
- **Counterfactuals.** They are descriptive. The regime boundary and several Step 8 metrics are post hoc
  (disclosed).
- **Unconverged estimates.** R2 W3 and the 0.1% tail estimates are not fully converged.
- **Unresolved variance-check deviation (R2 W3).** This is an implementation check comparing analytic with
  empirical draw variances (`outputs/step_9_temporal_scale/analysis/variance_check.csv`; `research_notes.md`,
  "Step 9B documentation and consistency audit", §3).
  - **Random-minute.** W3's deviation is negative in all five measures: z = −2.23 (input), −2.98 (output), −3.08
    (requests), −3.35 (offered) and −2.10 (missing). All five measures are moved by the same 100 permutation sets, so
    this is one correlated draw-set fluctuation.
  - **Within-day.** W3's within-day deviation is confined to input (z = +3.16).
  - **No error found.** The review found no definitional, normalization, scenario-matching or arithmetic error.
  - **Status.** Unresolved, and not investigated further, because that would require additional draws. No impact on
    the principal p99 conclusions has been demonstrated, but the deviation remains unresolved.
- **Account-size check.** It is descriptive, confounded by concentration, and does not identify contract customers.
- **Dollar illustration.** It rests on hypothetical throughput and discounts and does not reverse Decision C. Its
  figures are rental-price equivalents; ownership cost per replica (κ_own) is an unfilled parameter.
- **Modeled utilization.** It is a demand-side ratio from minute aggregates, not measured GPU or billable utilization.
  The capped metric ignores carryover, queueing and failures.
- **Pending questions.** Questions to the dataset authors (timestamp and TTFT semantics, failed attempts, historical
  hardware) are recorded but were not sent.

**Relation to the literature** (`related_work.md`). Correlated inference demand and pooling value have been modeled
before:
- analytically, by Kingsley;
- on aggregate Azure service streams, by Cerbrec;
- on synthetic tenants, by Nodus.

The defensible contribution is narrower: an empirical, observed-account, real-versus-re-timed comparison on a
production trace, with explicit timescale sensitivities and with conditional economics only. It is not the first
study of correlated inference demand, and literature coverage is not exhaustive.

**Minimum evidence for absolute GPU, dollar and MW estimates.** A controlled benchmark of the following design
(described only; not commissioned or run):
- one 8×H200 node serving DeepSeek-V3-0324 in FP8 on a pinned engine;
- open-loop Poisson arrivals with (prompt, output) lengths resampled jointly from the trace, and cold-cache prompts;
- a ladder of offered rates, each held at steady state for 15–30 minutes, with per-request TTFT and TPOT recorded.

**Result it would supply.** The highest rate at which ≥ 95% of requests jointly meet S0, with no backlog growth and
no errors. That rate, expressed per index unit, is S.

**Scope of the calibration.** Such a benchmark would calibrate S for that specific hypothetical serving configuration
(hardware, engine, precision, cold-cache prompts) and the resampled workload mix. It would not necessarily represent
all observed traffic patterns, such as warm-cache reuse or sub-minute burst structure, or the historical Chutes
serving configurations.

**What S would enable.** With S, Q/(60·S) gives continuous and integer replica requirements. With separately
sourced κ and power per replica, it gives conditional dollar and MW contrasts. Even then, the results would remain
conditional on the hypothetical configuration rather than the historical Chutes fleet.

**References.** Principal trace paper: Nixon, William; Durbin, Jon; Standhartinger, Florian; Gunawi, Haryadi S.; and Yang, Juncheng. (2026). *A Year in LLM Serving: Workload Evolution, Caching and Load-Balancing*. arXiv:2608.13573. https://arxiv.org/abs/2608.13573
Full citations for all other public sources are listed in the main memo (`research_memo.md`, References) and
in `related_work.md`.
