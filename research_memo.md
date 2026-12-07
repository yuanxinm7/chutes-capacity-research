# The Capacity Cost of Overlapping Inference Demand

### Evidence from 368M offered invocations across 84 observation days

**Key takeaway:** Overlapping customer demand is associated with approximately 23% higher modeled capacity requirements relative to randomized demand in our original observation window, but the effect varies substantially across workloads. Infrastructure planners should measure this contrast rather than assume a universal premium.

*Draft for mentor review, December 6, 2026. Not for distribution. Full sensitivity tables, validation, latency and
benchmark evidence, and derivations are in the technical appendix, `research_memo_technical.md` ("Appendix").*

**Scope.**
- **One model family.** DeepSeek-V3-0324, under two Chutes chute identifiers: the standard service (five windows) and
  a TEE-labeled service (window R4).
- **What 368,642,621 counts.** It counts *offered* invocations, including those with missing token counts.
- **What the analysis uses.** The eligible recorded-token subset: 340,263,645 invocations with both token counts
  recorded and input ≤ 131,072 tokens.
- **Excluded invocations.** The remaining 28,378,976 are excluded. They include missing-token invocations and other
  ineligible records, such as inputs above the 131,072-token cap. Excluded invocations contribute no workload to the
  primary analysis; this does not mean that all of them lack recorded tokens. The compute of missing-token
  invocations is unknown.

---

## 1. Executive summary

**Question.** When accounts on a shared inference API demand capacity at the same time, how much more capacity does
the pool need than if each account's demand were timed independently? And what does that imply economically?

**Approach.** In six 14-day windows of a public production trace, the capacity needed for the real traffic is
compared with the mean capacity needed when each account's demand is randomly re-timed.
- **Capacity** is the level exceeded in fewer than 1% of minutes.
- **Workload** is the illustrative index W = I + 10·O per minute (input tokens plus ten times output tokens). The
  output weight is an assumption, not a measured resource-cost ratio.

**Findings** (W = I + 10·O)
1. **Demand-alignment contrasts vary substantially.** Under whole-day re-timing, randomized traffic needs 18.6% less
   capacity than real traffic in R1. Equivalently, R1's observed capacity exceeds the mean randomized capacity by
   about 23% (saved statistic 22.85%). These are two expressions of the same result, using different denominators;
   reductions relative to real capacity are the convention throughout. Elsewhere the figures are 6.4% (R2 W1), 5.9% (R4) and 2.9% (R3). In the two
   most concentrated windows, randomization needs *more*: −2.8% (R2 W2) and −1.0% (R2 W3).
2. **Longer-timescale structure is associated with larger contrasts than the tested within-hour alignment.**
   Re-timing that preserves hourly totals changes capacity by −0.6% to +0.6%. Within-day and whole-day re-timing
   change it by up to 12.2% and 18.6%.
3. **Larger Chutes accounts show smaller contrasts and greater individual steadiness.** But the top-1% groups
   comprise only 1.2–10.2 effective accounts (joint-workload-weighted), and their contract status is unknown.
4. **Alignment changes modeled utilization and conditional economics.**
   - **Utilization.** With each workload sized at its own capacity, real traffic's modeled demand-side utilization
     is 72–83%. In R1, randomized traffic's is 16.8 pp higher.
   - **Dollars.** Assume 6,000 W-units/s per hypothetical 8×H200 replica and $399,315.84 per replica-year. R1's
     contrast then corresponds to a +$15.8M annual rental-price equivalent ($4.6–44.9M across illustrative
     scenarios). In R2 W2 it is −$1.5M.

**Decision C.** None of the reviewed public benchmarks establishes latency-qualified sustained throughput for this
model, hardware and request mix.
No calibrated GPU, dollar or MW estimate is therefore given. The replica and rental-price figures are conditional
scenarios, not estimates, bounds or confidence intervals.

---

## 2. Research question, data and counterfactual methodology

**Data.** The Chutes production trace released with Nixon et al. (2026) [1, 2].
- **Rows.** Each row is one API invocation, with an anonymized account, a start time, and recorded input and output
  tokens.
- **Accounts.** They are re-hashed each round and never linked across rounds.
- **Windows.** R1; R2 W1–W3 (consecutive, also analysed as one 42-day period); R3; and R4 (the TEE-labeled service).
- **Attribution.** Tokens are attributed to the start minute. Cached tokens are unrecorded.

**Capacity.** For the real workload and for each randomized draw separately, Q is the smallest level that fewer than
1% of the 20,160 minutes exceed, with zero minutes included.
- **Contrast** = (Q_real − mean Q_randomized)/Q_real.
- A positive contrast means the observed alignment requires more capacity.

**Counterfactuals.** Each account receives its own random offset per draw, and the aggregate is then recomputed. There
are 100 draws per window; R1's original run has 200.

| Counterfactual | Offset | Preserves | Disrupts |
|---|---|---|---|
| Whole-day | Whole days, circular over 14 days | Each account's minute sequence and clock time of day | Day-to-day alignment across accounts |
| Within-day | One minute offset, repeated inside every day | Daily totals | Time-of-day alignment |
| Within-hour | One offset, repeated inside every clock hour | Hourly totals | Within-hour alignment |
| Random-minute | One arbitrary minute offset, circular over the whole series | Each account's workload distribution and circular temporal structure | Alignment with clock time and other accounts |

These are descriptive re-timings, not feasible interventions. Their contrasts are not attainable savings or bounds.

---

## 3. Capacity contrasts and temporal structure

**Exhibit 1. Capacity reduction, randomized relative to real** (%, W = I + 10·O, 1% exceedance)

| Window | Effective accounts (input-weighted)¹ | Whole-day | Within-day | Within-hour | Random-minute |
|---|---:|---:|---:|---:|---:|
| R1 | 65 | 18.6 | 4.6 | 0.6 | 21.1 |
| R2 W1 | 28 | 6.4 | 1.6 | −0.1 | 7.0 |
| R2 W2 | 2.2 | −2.8 | 0.3 | 0.0 | −2.1 |
| R2 W3 | 2.9 | −1.0 | −1.5 | −0.6 | −0.6‡ |
| R3 | 86 | 2.9 | 7.9 | −0.1 | 10.0 |
| R4 | 386 | 5.9 | 12.2 | −0.4 | 14.0 |

‡ Fails the prospective precision criterion; R2 W3's whole-day value meets it only narrowly.

¹ Effective accounts are the inverse Herfindahl index of account shares. Exhibit 1 weights accounts by their shares of recorded input tokens over the whole window; Exhibit 2 weights them by their shares of the joint workload W within each group. The two counts are different measures and are not directly comparable.

**Reading**
- **R1 is large but not representative.** Diversity alone does not explain it: R4 has six times R1's effective
  accounts but a third of its whole-day contrast.
- **What R1 coincides with.** 70% of its minute-level variance lies between days (12–14% in R3 and R4), and its input
  demand grew 24.7% week over week.
- **R3 and R4.** Within-day exceeds whole-day re-timing, which is consistent with a shared time-of-day rhythm.
- **R2 W2 and W3.** The dominant accounts' daily totals move in opposite directions.
- **Within-hour alignment.** For the tested rotation it is a minor term in these traces: −1.8% to +1.2% across all
  weightings. This does not show that sub-hourly alignment can generally be ignored, and sub-minute bursts are
  unobserved.
- **The observed 42-day R2 period.** Whole-day re-timing gives 27.8%, but re-timing within predetermined demand
  regimes gives 9.9% and within weeks 7.9%. In that period, mixing high- and low-demand weeks inflates the apparent
  effect.
- **Robustness.** Across six illustrative weightings, W = (1 − c)·I + r·O, signs and orderings largely hold. The
  documented exceptions:
  - two near-zero within-hour cells straddle zero;
  - R2 W1 and R4 swap (a near-tie) at the highest weights;
  - random-minute falls below whole-day at one R2 W3 weighting;
  - near-zero results can change sign between the 0.1%, 1% and 5% targets.

  Full ranges are in Appendix §§6–7.

---

## 4. Customer composition and external validity

**GT's concern.** Chutes serves many small pay-per-use accounts. Do large customers behave differently, and do the
results apply to enterprise clouds?

**Method.** The top 1% of each window's accounts by recorded input form the "large" group. Both groups are re-timed
with the same saved whole-day offsets.

**Exhibit 2. Whole-day capacity reduction by account group** (%, W = I + 10·O)

| Window | Large group: workload share / effective accounts (W-weighted)² | Large | Smaller 99% | Gap (pp) |
|---|---|---:|---:|---:|
| R1 | 26% / 5.8 | 9.7 | 20.1 | −10.4 |
| R2 W1 | 29% / 2.2 | −10.7 | 30.7 | −41.4 |
| R2 W2 | 75% / 1.2 | −2.9 | 7.4 | −10.3 |
| R2 W3 | 70% / 1.4 | −2.3† | 5.5 | −7.8† |
| R3 | 28% / 6.0 | −1.2 | 6.3 | −7.5 |
| R4 | 17% / 10.2 | 3.9 | 4.9 | −1.1 |

† Fails the precision criterion.

² W-weighted, within the large group; not comparable with Exhibit 1's input-weighted counts (see the note to Exhibit 1).

**Three distinctions**
1. **Observed within Chutes.** Large accounts have smaller contrasts in all six windows.
   - **Resolved in four windows.** The gap meets the precision criterion with every draw negative in R1, R2 W1,
     R2 W2 and R3.
   - **R2 W3** fails the precision criterion.
   - **R4's gap is small and sign-variable** (72 of 100 draws negative).
   - **Steadiness.** Large accounts are individually steadier: median daily-demand coefficient of variation 0.51–0.85,
     against 0.95–1.49.
2. **Causal roles unidentified.**
   - **Concentration.** Rotating one account leaves its own capacity unchanged, so a few dominant accounts have little
     alignment to break.
   - **R2 W2 and W3.** In these highly concentrated windows the large groups show negative contrasts and the smaller
     groups positive ones. This is consistent with concentration playing a large role, but it does not establish
     attribution: capacity contrasts are not additive across groups.
   - **The least concentrated large groups are still small.** R1, R3 and R4 have 5.8–10.2 effective accounts.
   - **Steadiness is not low synchronization.** R1's large accounts are steadier yet co-move strongly. Steadiness,
     concentration and synchronization cannot be separated.
3. **Transferability unverified.** "Large on Chutes" is not a verified enterprise or contract customer, and the trace
   has no contract labels. No enterprise-cloud premium or discount is estimated.

**Commercial model.** Contracts shift who bears capacity risk, independently of how demand aligns.
- **CoreWeave.** Committed contracts were 96% of its 2024 revenue. They reserve capacity for typically two to five
  years on a take-or-pay basis, with on-demand access for bursts [5].
- **Crusoe.** It discounts reservations and bills usage above them on demand [6].
- **Who bears idle and peak capacity.** Under such terms the customer largely bears idle reserved capacity. A pooled
  pay-per-use API absorbs alignment-driven peaks itself.

---

## 5. Utilization and conditional infrastructure economics

**Exhibit 3. Modeled demand-side capacity utilization** (each workload sized at its own 1% capacity)

| Window | Offered: real / randomized | Δ offered (pp) | Δ capped (pp) |
|---|---|---:|---:|
| R1 | 73.7% / 90.5% | −16.8 | −16.8 |
| R2 W1 | 71.7% / 76.6% | −4.9 | −4.9 |
| R2 W2 | 82.2% / 80.0% | +2.2 | +2.2 |
| R2 W3 | 83.1% / 82.3% | +0.8 | +0.8 |
| R3 | 79.8% / 82.1% | −2.4 | −2.4 |
| R4 | 75.7% / 80.5% | −4.8 | −4.8 |

**How to read Exhibit 3**
- **Definitions.** Offered utilization = mean(W)/Q. Capped utilization = mean(min(W, Q))/Q, which assumes no
  carryover and simulates no queueing or failures.
- **Why they differ.** Re-timing conserves total workload, so mean W is identical across workloads. Offered
  utilization therefore follows from that invariant mean and each draw's capacity requirement Q. Capped utilization
  additionally depends on how far the exceeding minutes rise above Q. Neither is independent corroboration of
  Exhibit 1.
- **What they are not.** These are not measured GPU or billable utilization, nor a formal upper bound on GPU
  utilization.
- **No latency headroom is modeled.** The levels include no latency headroom and no sub-minute bursts.

**Exhibit 4. Illustrative replicas and annual rental-price equivalents**

Reference scenario: S = 6,000 W-units/s per hypothetical 8×H200 replica; κ = $399,315.84 per replica-year. κ is
CoreWeave's $65.12/h on-demand price [4] × 8,760 h, less an illustrative 30% discount.

| Window | Replicas: real / mean randomized | Δ replicas | Reference $/yr | Scenario range $/yr |
|---|---|---:|---:|---:|
| R1 | 213 / 173.4 | +39.6 | +$15.8M | $4.6M to $44.9M |
| R2 W1 | 233 / 218.3 | +14.7 | +$5.9M | $1.7M to $17.1M |
| R2 W2 | 128 / 131.8 | −3.8 | −$1.5M | −$0.5M to −$4.1M |
| R2 W3 | 116 / 117.7 | −1.7 | −$0.7M | −$0.25M to −$1.6M |
| R3 | 59 / 57.2 | +1.8 | +$0.7M | $0.23M to $1.6M |
| R4 | 37 / 35.0 | +2.0 | +$0.8M | $0.23M to $2.3M |

**How Exhibit 4 is built**
- **Replicas and dollars.** Replicas are N = ceil(Q/(60·S)) per workload, and the annual difference is ΔK = κ·ΔN.
- **Ranges.** They span S ∈ {3,000, 6,000, 12,000} and κ at list price or at a 30% or 60% discount. They are
  conditional scenarios, not statistical uncertainty intervals, calibrated estimates or engineering bounds.
- **No calibrated throughput.** The only H200 benchmark proxy [3] was overloaded: offered 10 req/s, achieved
  0.81 req/s.
- **Annualization.** Each figure values one 14-day window's modeled capacity at 8,760 rental hours per year. It does
  not show that the pattern persists for a year.

**Four quantities kept distinct**
1. **Conditional capacity requirements.** Replicas under a hypothetical S.
2. **Rental-price equivalents.** What renting that difference would cost.
3. **Ownership TCO.** The same formula with an annual ownership cost per replica, κ_own. This is an interchangeable,
   externally sourced economic parameter, for example from the SemiAnalysis AI Cloud & TCO Model [11]. No value is
   used here.
4. **Actual costs.** Chutes' historical fleet, prices and utilization are unobserved.

---

## 6. Limitations and implications for application

**Limitations**
- **Scope.** One model family, one platform and six windows; not a representative sample.
- **Workload measurement.** Arrival-minute recorded tokens only. Missing-token invocations (0.6–14.8% of offered, by
  window) and caching are unmeasured, and the output weight is illustrative.
- **Accounts** are not firms.
- **Precision.** R2 W3 and the round-2 0.1% tail estimates are not fully converged.
- **Source files** were checked by size, not cryptographically.
- **Prior work.**
  - Correlated demand and pooling value have been modeled analytically [7], on aggregate Azure service streams [8],
    on synthetic tenants [9], and in overprovisioning taxonomies [10].
  - The contribution here is narrower: an observed-account, real-versus-re-timed comparison on a production trace.

**Implications**
- **Measure, don't assume.** The contrast ranges from −2.8% to 18.6%, so a pooled API should measure it for its own
  workload rather than assume a fixed premium.
- **Choose counterfactuals with care.** Demand growth, co-movement and regime changes affect the contrast, and they
  should inform which counterfactual is used.
- **Contract-heavy clouds.** There the question is who bears capacity risk, which these data cannot size.
- **What calibration requires.** Converting contrasts into GPUs or dollars requires a measured, latency-qualified
  replica throughput. Appendix §11 describes the required benchmark.

This analysis provides a demand-side input to inference infrastructure economics: how much modeled capacity is required to accommodate the temporal distribution of real customer workloads, rather than just their aggregate volume. Combined with independently measured serving throughput and infrastructure ownership costs, the framework can translate workload-specific alignment contrasts into conditional fleet requirements and economics. The central finding is that this adjustment should be measured for the workload being served, rather than assumed to be a universal inference-capacity premium.

---

## References

1. Nixon, William; Durbin, Jon; Standhartinger, Florian; Gunawi, Haryadi S.; and Yang, Juncheng. (2026). *A Year in LLM Serving: Workload Evolution, Caching and Load-Balancing*. arXiv:2608.13573.
   https://arxiv.org/abs/2608.13573
2. harvardMadsys. *chutes_metadata* dataset, Hugging Face. https://huggingface.co/datasets/harvardMadsys/chutes_metadata
   (verified December 4, 2026); companion repository https://github.com/HarvardMadSys/chutes_workload (commit `dad9a64`).
3. BBuf. "enable DeepSeek V3 shared_experts_fusion in sm90", SGLang pull request #5571, April 20, 2025 ("H200
   Benchmark"). https://github.com/sgl-project/sglang/pull/5571 (accessed December 6, 2026).
4. CoreWeave. Pricing, HGX H200 8-GPU on-demand. https://coreweave.com/pricing (retrieved December 6, 2026; undated).
5. CoreWeave, Inc. Amendment No. 1 to Form S-1, Registration No. 333-285512, filed March 11, 2025.
   https://www.sec.gov/Archives/edgar/data/1769628/000119312525052207/d899798ds1a.htm
6. Crusoe. "Reservations overview". https://docs.crusoe.ai/usage-billing/reservations/overview/index.html (accessed
   December 6, 2026).
7. S. Kingsley. *Stranded Compute in AI Inference Workloads: Recovering Value Through Demand Aggregation*.
   arXiv:2611.31654, November 23, 2026. https://arxiv.org/abs/2611.31654
8. Cerbrec. *Sizing Multi-Site Capacity on Example Public Inference Traces*; companion *Sizing Multi-Site Capacity
   with Loss-of-Load Probability*, October 2026.
   https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity-on-public-inference-traces ;
   https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity
9. Nodus Research. *Elastic GPU Pools for Multi-Tenant LLM Fleets*, November 2026.
   https://research.nodus-compute.ai/elastic-gpu-pool
10. Byagowi, Elbakoury and Schmidtke. *GPU Overprovisioning in AI Infrastructure*, OCP white paper v0.9.0, November 23,
    2026. https://www.opencompute.org/wp-content/uploads/2026/12/GPU-Overprovisioning-in-AI-Infrastructure-OCP-White-Paper-v0.9.0-FINAL.pdf
11. SemiAnalysis. AI Cloud & TCO Model. https://semianalysis.com/ai-cloud-tco-model/ (named as a source of
    ownership-cost inputs; not retrieved or reviewed).
