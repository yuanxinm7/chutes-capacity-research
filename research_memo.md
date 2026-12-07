# Cross-account demand alignment and inference capacity: evidence from the Chutes production trace

*Draft research memo, December 6, 2026. Prepared for review; not for distribution. All quantities are
descriptive and conditional on the stated counterfactuals and modeling assumptions. Full provenance:
`research_notes.md` (Steps 1–10B), `assumptions.md`, `related_work.md`.*

---

## 1. Executive summary

The original question asked how much additional GPU capacity is associated with accounts' demand coinciding,
relative to randomized traffic, and what that capacity costs. This memo answers it in **relative workload units**:
the capacity a fixed fleet would need so that fewer than 1% of minutes exceed it. It does **not** give an absolute
GPU, dollar or MW figure, because no latency-qualified throughput measurement exists that would credibly convert
workload into GPUs (Decision C, §9).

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
2. **Most of the alignment that matters lies at the day scale or across days, not within the hour.** Preserving each
   account's hourly totals removes almost all of the contrast (within-hour rotation: −0.6% to +1.2% in every window).
   Preserving daily totals leaves R1 only 4.0–6.0%, against 18.5–19.3% for whole-day rotation. In R3 and R4, by
   contrast, the larger effects come from breaking a shared time-of-day rhythm (within-day 6.4–8.4% and 11.3–12.4%).
3. **Long windows are dominated by nonstationarity.** Over the 42-day round-2 period, unrestricted whole-day rotation
   gives 25.4–28.8%. Rotation confined to demand regimes gives about 10%, and within-week rotation about 8%.
   Randomization that mixes high- and low-demand weeks inflates the apparent alignment effect.
4. **Account diversity alone does not explain the magnitude.** The most diversified window (R4, about 386 effective
   input accounts) has about a third of R1's contrast (R1 has about 65).
5. **Joint analysis confirms the marginal results.** Combining input and output tokens minute by minute (rather than
   using separate input or output p99s) changes no sign or ordering, across all six illustrative cache/output
   weightings. Joint contrasts are usually slightly *smaller* than the input-only marginal contrast, by up to about
   3 pp.
6. **Economic translation is proportional but conditional.** Under a common hypothetical serving configuration and
   capacity-proportional linear cost, the relative modeled infrastructure-cost contrast equals the relative capacity
   contrast above. Absolute replicas, dollars and MW require a sustainable replica throughput that the evidence does
   not supply.

**What this memo does not claim**
- A universal rush-overlap premium.
- Causal effects of account diversity.
- A causal decomposition of temporal alignment.
- Historically verified H200 deployment.
- Measured R4 encryption overhead.
- Request-level latency attainment.
- Attainable GPU savings.
- Novelty beyond what the literature review supports (§10).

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

**Data.** The Chutes / Harvard MadSys trace from *A Year in LLM Serving* (arXiv 2608.13573).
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

**Counterfactuals.** Each account's own series is circularly re-timed with a random offset; aggregate demand is then
recomputed.

| Counterfactual | Re-timing | What it preserves |
|---|---|---|
| **Whole-day** (main) | Offsets are whole days | Each account's within-day order |
| **Within-day** (main) | Rotation inside each day | Each account's daily totals |
| **Within-hour** (main) | Rotation inside each clock hour | Each account's hourly totals; the aggregate hourly series is exactly real |
| **Random-minute** (main) | Arbitrary minute offsets | Little of each account's minute structure, including the shared time-of-day profile |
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
R2 W1, R3 and R4, at a quarter to a third of R1's size. The concentrated windows are near zero or negative. Every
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
- **Sub-hourly cross-account phase alignment is a minor term.** It is at most about 1.2% of capacity, and negative in
  several windows. A capacity model that preserves each workload's real hourly profile is not materially misstated
  by ignoring it in these traces.
- **R1's contrast mostly depends on moving demand across days** (day-scale co-movement and growth).
- **In R3 and R4, the shared time-of-day rhythm matters more.** Within-day rotation exceeds whole-day rotation by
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
- **Signs.** Across all six points, each window's sign is unchanged except two near-zero within-hour cells.
- **Window ordering.** Unchanged, apart from a near-tie swap between R2 W1 and R4 at the highest weights.
- **Timescale ordering.** Unchanged.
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
- κ: an unspecified annual capacity cost per replica.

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
component. A −2.8% reduction (R2 W2) means randomized timing would *cost more*. No numerical S, κ, fleet, dollar or
MW figure is assigned. The modeled contrast in physical rate terms is ΔQ/60. For example, R1 whole-day at
c = 0, r = 10 gives about 237,000 index tokens/s, which becomes replicas only after division by an unknown S.

**Five quantities kept distinct**
1. **Relative continuous workload capacity** (measured).
2. **Conditional capacity-proportional infrastructure cost** (the same ratio, under the assumptions above).
3. **Physical integer replica requirements:** N = ceil(Q/(60·S)) per workload, which can differ from the continuous
   value by up to one replica. Not computed.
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

Such a count would look precise without being credible. Absolute GPU, dollar and MW estimates are therefore
withheld.

---

## 10. Limitations and the minimum evidence for absolute estimates

**Limitations**
- **Scope.** One model; six windows; arrival-attributed recorded tokens.
- **Unmeasured workload.** Missing-token invocations and caching are unmeasured.
- **Unverified semantics and normalization.** These include the timestamp origin and the regime mapping.
- **Accounts.** Accounts are not firms, and identities cannot be linked across rounds.
- **Counterfactuals.** They are descriptive. The regime boundary and several Step 8 metrics are post hoc
  (disclosed).
- **Unconverged estimates.** R2 W3 and the 0.1% tail estimates are not fully converged.
- **Unresolved.** An unresolved, correlated R2 W3 variance-check deviation remains.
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

**What S would enable.** With S, Q/(60·S) gives continuous and integer replica requirements. With separately
sourced κ and power per replica, it gives conditional dollar and MW contrasts. Even then, the results would remain
conditional on the hypothetical configuration rather than the historical Chutes fleet.
