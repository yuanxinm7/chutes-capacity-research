# Related work: shared inference demand, capacity, and failures

_Incremental consolidation, December 4, 2026. This file indexes and updates the
project's prior review; it does not replace the original materials in
[`reference/`](reference/)._

## Scope and terminology

The proposed empirical contribution is deliberately narrow: within a released
production inference trace, measure timing alignment among observed anonymized
accounts for one model, compare the observed timing with a predeclared
account-level re-timing counterfactual, and only later translate a validated
workload measure into capacity under explicit serving assumptions. An account is
not assumed to be an independent company. This is distinct from (a) pooling
models or synthetic tenants, (b) sizing one aggregate service stream, (c)
facility/power oversubscription, and (d) allocating failure spares.

"Existing" below means the source was already reviewed in the project
documents; it is not a claim of publication priority. "Existing — new finding"
means a newly verified detail from a previously reviewed source. "New" means it
was absent from the existing documents before this update.

## Existing literature already covered

| Status | Study / source | What the existing review establishes | Relevance to the proposed contribution |
|---|---|---|---|
| Existing | Chutes / Harvard MadSys, _A Year in LLM Serving_ | Released request-level production trace with anonymized `user_id`; the paper shows visual synchronization of users but does not size a counterfactual reserve or price it. | Principal measurement source; it supports neither a causal interpretation of account coordination nor hardware capacity by itself. |
| Existing | Microsoft researchers, SageServe | Multi-model shared serving and autoscaling using Office 365 traffic, reviewed in the original statement. | Related systems baseline, but not a measurement of separately observed accounts' alignment. |
| Existing | Snowflake spare-pool / forecasting work; Nasiriani et al. peak-cost allocation | Existing statement identifies ordinary-cloud pooled capacity and peak-cost allocation. | Useful conceptual and pricing precedents, not GPU inference account-alignment measurements. |
| Existing | Zhu, _Spot Markets for AI Inference_ | Existing statement describes a measured daily pattern plus simulated swings. | Relevant market design, but not observed per-account histories. |
| Existing | FaaScale, Valve, Alibaba ASI, ACDC, and the systems/scheduling work catalogued in `reference/chutes-project.md` and `reference/spike-problem-evidence.md` | These sources document burstiness, warm headroom, scheduling, utilization, flexible/backfill work, or real cluster reserves. | They substantiate the mechanism and operational stakes. They do not isolate the incremental reserve/cost caused by observed cross-account timing alignment. |
| Existing | Wang et al., _BurstGPT_ | Public Azure-backed GPT workload trace with timestamps, request/response lengths, service type, model type, and limited conversation/session information; it is not a persistent account-level panel suitable for the proposed account analysis. | A useful workload/failure comparison trace, not a substitute for Chutes' account-level measurement. |
| Existing | Sam Kingsley, _Stranded Compute in AI Inference Workloads: Recovering Value Through Demand Aggregation_ | Already reviewed on November 29 in `reference/chutes-project.md` and `reference/datasets.md`. It models one reference deployment, decomposes loss, and calculates a pooling value under assumed correlation scenarios. | The closest conceptual prior work. It is an analytical sensitivity model, not an estimate from observed account-level production demand or a real-versus-re-timed comparison. |

### Existing — new finding: BurstGPT's failure treatment

BurstGPT explicitly includes failed requests in the trace, defines them by zero
response tokens, and publishes companion files with those failures removed. Its
paper associates observed failure-rate variation with burstiness and memory
bottlenecks; its data repository labels the retained failure rows as response
tokens equal to zero. This is a useful **future comparison design**: where a
trace has an explicit outcome label, retain it and compare it rather than
silently dropping it. It does **not** identify the meaning of Chutes' null
`it`/`ot`, establish that Chutes missing-token records failed, or justify a
filtering rule for this study.

Primary sources: [paper](https://arxiv.org/abs/2401.17644),
[paper HTML, data/failure description](https://arxiv.org/html/2401.17644), and
[official repository](https://github.com/HPMLL/BurstGPT).

### Existing — consolidated verification: Kingsley

The primary paper confirms the existing summary's core figures: a reference
deployment model, 40.4 percentage points of lost SLO-qualified goodput, and a
modeled eight-tenant, rho=0.3 pooling scenario that recovers 7.3 points and is
valued at approximately $0.75M/year/MW. It should be described as a solo,
November 23, 2026 arXiv preprint and an analytical model. It is close prior work
because it directly frames burst reserve as diversifiable demand risk; it does
not report observed per-account inference histories, estimate their empirical
correlation, or implement the proposed observed-versus-re-timed counterfactual.

Primary source: [Kingsley, arXiv:2611.31654](https://arxiv.org/abs/2611.31654).

## Newly verified work

| Status | Study | Data, unit, and result | Overlap and boundary |
|---|---|---|---|
| New | Nodus Research, _Elastic GPU Pools for Multi-Tenant LLM Fleets_ (Nov. 2026) | A research prototype evaluates 32 **synthetic** tenants with paired Poisson/bursty replay on one eight-GPU node. Its principal comparison is one dedicated GPU per tenant versus a pooled layout; it reports fewer GPUs and SLO-qualified-token cost metrics. | Directly relevant pooling/capacity systems work, but the tenants are synthetic and traffic is replayed. It neither observes independent production accounts nor estimates their natural alignment/correlation. Its dedicated-per-tenant baseline is also not the proposed shared-service counterfactual. |
| New | Cerbrec, _Sizing Multi-Site Capacity with Loss-of-Load Probability_ and _Sizing Multi-Site Capacity on Example Public Inference Traces_ (Oct. 2026) | The companion paper applies a loss-of-load model to 54M requests from BurstGPT and Azure public traces, converted into aggregate minute demand. It removes BurstGPT failures, applies an input-plus-weighted-output workload proxy, and reports that two aggregate Azure streams have correlation 0.32; combining those two streams saves 10–11% of peak capacity relative to sizing them separately. | This is the strongest newly found overlap and narrows any broad novelty claim. It does quantify a capacity consequence of timing co-movement in real public inference traces. However, its unit is a small number of **aggregate services** (not observed accounts), its target is multi-site facility availability, and it does not estimate account-level demand alignment or compare the observed Chutes account panel with independently re-timed accounts. |
| New | Byagowi, Elbakoury, and Schmidtke, _GPU Overprovisioning in AI Infrastructure_, OCP white paper v0.9.0 (Nov. 23, 2026) | Taxonomy and analytical/synthetic models for spare capacity, logical oversubscription, and power provisioning; includes 153 H100 proxy-workload measurements plus trace-driven single-node power Monte Carlo. Synchronization fractions are imposed sensitivity cases, not measured fleet demand correlation. | Important methodological warning: correlation and non-fungibility matter, and claims should retain workload/SLO/power boundaries. It is not a production multi-account inference-demand study and does not measure economic or capacity consequences of observed cross-account alignment. |

Primary sources: [Nodus report](https://research.nodus-compute.ai/elastic-gpu-pool),
[Cerbrec public-trace paper](https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity-on-public-inference-traces),
[Cerbrec companion](https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity), and
[OCP white paper PDF](https://www.opencompute.org/wp-content/uploads/2026/12/GPU-Overprovisioning-in-AI-Infrastructure-OCP-White-Paper-v0.9.0-FINAL.pdf).

### New — SemiAnalysis contract and supply commentary (reviewed December 5, 2026)

SemiAnalysis, “No Red Flags: Jensen Is Back, But Things Have Changed”
(December 4, 2026) is a **New** source relative to the previously reviewed
SemiAnalysis pieces in `reference/chutes-project.md`. Only its free section was
reviewed. It is industry commentary drawing partly on SemiAnalysis's proprietary
models and deal tracking, not a reproducible empirical study of provider
workloads or contracts.

The article states that first-party Z.ai and MiniMax API traffic can be routed to
American inference providers, and characterizes the arrangement as providers
paying the model company a 20–30% licensing/royalty fee to host weights and
receive a base load of request traffic. This is evidence that the provider and
model company can share commercial value/risk differently from a pure
pay-per-use endpoint. It is **not** evidence of a guaranteed minimum load: the
article says “receive,” discloses neither base-load size nor contract terms, and
says nothing about demand spikes or reserve GPUs. Treat the arrangement as an
unverified commercial characterization, not an input to the project’s cost
allocation model.

The same article explicitly presents a DeepSeek revenue-per-chip comparison as
assuming 60% utilization. This is an additional example of the flat,
unmeasured utilization assumptions already catalogued in the existing review;
it does not measure demand headroom. It also reports that its proprietary AI
Cloud & TCO Model tracks 400+ neoclouds and 900+ neolabs and attributes more
than $12.58B of tracked AI-cloud business delays/cancellations to the new
guidance. Those counts and the dollar figure are SemiAnalysis claims from
proprietary tracking, not independently auditable evidence in the article.

The free section describes the BIS IFR and discusses prospective RASA and MATCH
policy changes. It contains no local-moratorium discussion and does not itself
establish that installed compute will become more valuable. The possible claim
that a tighter supply environment makes idle reserve more expensive is **our
interpretation**, not SemiAnalysis's measured result, and is not adopted as a
research assumption or methodological change. The source neither challenges
nor establishes the project’s account-alignment contribution; its relevance is
limited to context on utilization assumptions and contractual allocation of
idle-capacity risk.

Citation and URL: Jordan Nanos, Dylan Patel, Simi Sherman, et al., “No Red
Flags: Jensen Is Back, But Things Have Changed,” SemiAnalysis, December 4,
2026; [free section reviewed December 5, 2026](https://newsletter.semianalysis.com/p/no-red-flags-jensen-is-back-but-things).

## Positioning and threats to originality

The defensible claim is **not** “the first work to study correlated inference
demand” or “the first capacity analysis on public inference traces.” Cerbrec
already demonstrates a capacity effect for two aggregate Azure service streams;
Kingsley models the same economic intuition; Nodus demonstrates pooled serving
on synthetic tenants; and the OCP paper formalizes correlation-sensitive
provisioning under stated assumptions.

Subject to the open token-accounting and missingness issues, the remaining
potential contribution is an empirical one: observed anonymized account-level
timing from a long production inference trace, a transparent synchronization-
blind real-versus-account-re-timed comparison, and capacity implications only
under separately stated workload, SLO, hardware, and startup assumptions. It
must not imply that the accounts are firms, that correlation is causal, that
recorded tokens equal physical GPU work, or that a one-model/pilot-window result
generalizes to providers or fleets.

No source above establishes the economic and capacity consequences of **observed
cross-account demand alignment using real production inference traffic**. The
closest challenge is Cerbrec's real-trace aggregate-service comparison; it
should be cited prominently, not omitted. This conclusion is limited to the
sources reviewed here and does not establish exhaustive literature coverage.

## Open telemetry hypothesis (not a finding or a method change)

The selected Chutes pilot has missing input/output token measurements that are
concentrated in some busy normalized minutes. One operational hypothesis is that
some could represent unmet demand at capacity limits. It remains unproven:
Chutes has no released failure/status label, and observed `completed_at`/`ttft`
patterns are not definitive success or GPU-work evidence. BurstGPT's explicit
zero-response-token failure records provide a possible future way to study
analogous patterns in a trace with labels; they do not transfer labels or
semantics to Chutes. No cleaning, exclusion, imputation, or capacity calculation
follows from this hypothesis.

## Historical DeepSeek-V3-0324 context evidence (reviewed December 5, 2026)

These are operational/model-documentation sources rather than related-work on
demand alignment. They are recorded here to preserve the evidence trail for
the predeclared token-length sensitivity analysis; none establishes the
historical configuration of the selected Chutes deployment.

| Status | Source | Verified finding and limitation | Relevance |
|---|---|---|---|
| Existing — new finding | DeepSeek, “DeepSeek-V3 model update” (Mar. 25, 2025) | The official release says the V3-0324 open-weight version has a 128K context length, while the web/App/API offering has 64K. This adds a primary-source release statement to the already documented 128K reference. It is a product/weight statement, not evidence of a particular Chutes deployment’s engine limit, request validation, or input-only ceiling. | Supports retaining the conservative 131,072-token input sensitivity as a provisional, documented reference—not as a verified historical Chutes cap. |
| Existing | DeepSeek-V3-0324 `config.json` | The official checkpoint config sets `max_position_embeddings` to 163,840. This was already recorded in project documentation; review confirms it without changing the existing interpretation. A model-position setting is not a serving policy and represents total sequence capacity rather than an input-only limit. | Retain 163,840 as the important sensitivity case. |
| New | Roo Code issue #3963 (May 25, 2025) | A user reported a 163,840-token error using a self-hosted LiteLLM proxy configured to Chutes. The issue itself shows the user manually set `max_input_tokens`, `max_output_tokens`, and `max_tokens` to 163,840 using OpenRouter information; the failure was resolved after reducing `max_tokens` to 8,192. Thus it does **not** establish that Chutes or its model engine enforced 163,840. | Weak, configuration-confounded corroboration that 163,840 circulated in the ecosystem; no threshold change follows. |
| New | Jon Durbin, “Deploying an LLM” deployment guide (active Apr. 2025) | The Chutes deployment examples expose vLLM `max_model_len` and SGLang `--context-length`; the guide explicitly says an operator may set these lower to avoid large-context resource cost. It is a generic guide, not evidence for this chute, model, or trace period. | Demonstrates that serving limits can be deployment-configurable, strengthening the limitation that model documentation cannot identify this pilot’s historical limit. |

Primary sources: [DeepSeek release announcement](https://www.deepseek.com/news/v3-0324/),
[official checkpoint config](https://huggingface.co/deepseek-ai/DeepSeek-V3-0324/blob/main/config.json),
[Roo Code issue #3963](https://github.com/RooCodeInc/Roo-Code/issues/3963), and
[Chutes deployment guide](https://gist.github.com/jondurbin/68ae6a44a1e089ad5feec0b234a2f5c1).
The historical enforcement question remains outstanding for future consolidated
correspondence with William Nixon. These sources do not threaten the project’s
novelty claim and do not justify an unapproved methodology change.

## Step 10A serving-benchmark evidence (reviewed December 6, 2026; New)

Reviewed only to decide on throughput calibration; there was no originality or positioning change. Full fields and classifications are in `research_notes.md`, Step 10A §4.

| Source | URL | Methodology | Finding | Limitation | Relevance |
|---|---|---|---|---|---|
| MLPerf Inference `loadgen/mlperf.conf` (read Dec 6, 2026) | https://github.com/mlcommons/inference/blob/master/loadgen/mlperf.conf | Benchmark rules | DeepSeek-R1 Server: TTFT 2,000 ms and TPOT 80 ms at p99; Interactive 1,500 / 15 ms | Reasoning workload; marginal p99 | Informs the S0 TTFT intercept and the S+ TPOT |
| SGLang PR #2738 / Verda blog (Jan 2025) | https://github.com/sgl-project/sglang/pull/2738 | 8×H200 FP8, random 1k/1k, 1–8 req/s | Median TPOT 144–676 ms | Medians only; old engine | Class D |
| ionstream H200 report (Mar 2025) | https://www.ionstream.ai/nvidia-h200-deepseek-v3-benchmark-report/ | 8×H200, random 1k/1k | Median TPOT 229–511 ms | Medians only | Class D |
| GPUStack H200 performance lab (undated) | https://docs.gpustack.ai/2.0/performance-lab/deepseek-r1/h200/ | Burst saturation, R1-0528 | ~16k total tok/s per node; mean TPOT 108–802 ms | No offered rate; overload | Class C |
| vLLM large-scale serving blog (Dec 17, 2025) | https://vllm.ai/blog/2025-12-17-large-scale-serving | Wide-EP multi-node H200 | "2.2k tokens/s per H200 GPU" | No latency | Class D |
| InferenceX R1-on-H200 (unofficial mirror) | https://inferencex.semianalysis.com/run/deepseek-r1-on-h200 | Fixed 8k/1k, concurrency sweep | 1,196 tok/s/GPU at 50 tok/s/user | Unverified; no TTFT; replica size unknown | Class B, rejected |
| MLCommons DeepSeek-R1 article (Sep 9, 2025) and NVIDIA performance page | https://mlcommons.org/2025/09/deepseek-inference-5-1/ ; https://developer.nvidia.com/deep-learning-performance-training-inference/ai-inference | MLPerf Server on 8×B200 | 56,121 tok/s Server at MLPerf limits | B200; reasoning mix; not re-verified against the MLCommons tables | Class B, rejected |
| TRT-LLM perf overview; SGLang `deepseek_v3` README | (as cited in research notes) | Docs | No DeepSeek results / deployment guidance | — | Class D; hardware feasibility only |

**Novelty implication:** none. The evidence gap (no public joint-SLO, trace-shaped, H200 goodput) supports Decision C. It is not a claim of originality.
