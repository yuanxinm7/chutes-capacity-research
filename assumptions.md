# Assumptions register

| Item | Status / value | Source or validation |
|---|---|---|
| Request timestamps, tokens, IDs | Data fields; not yet inspected | Chutes schema and trace |
| User ID | Account, not necessarily independent company | Confirm rehash metadata |
| Window | Candidate normalized interval `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`, within rehash round 1 by footer statistics | Earliest day-aligned 14-day interval with 28 preceding normalized days in the same mapped round; candidate only until later request-level validation. Normalized timestamps do not identify original dates or weekdays. |
| Model | Most distinct active accounts in window | Data-driven; pending |
| Minute buckets | Incoming work assigned to request start | Approved approximation; not actual execution timing |
| Input/output/cache | Retain separately | Benchmark-compatible workload conversion pending; output-only exploratory analysis first |
| Capacity | Fixed ready-to-serve replicas | Simplifying assumption |
| Exceedance target | Strictly below 1%; sensitivity 0.1%, 5% | Research choice; 201 of 20,160 minutes maximum |
| Shift | Independent within weekday/weekend day-block permutations per account | Approved; preserve totals and time-of-day profiles within each group; cross-midnight bursts and trends may change |
| Calendar / weekday labels | Blocked: released timestamps preserve relative timing but not original dates | Dataset README, verified December 3, 2026. Do not label normalized days as weekdays or weekends without a released mapping. Seven-day-offset swaps are a candidate alternative only; not approved. |
| Ranking identifiers | A valid chute or account ID is non-null and non-blank after trimming whitespace; identifiers are otherwise retained exactly | Local Step 1.4 synthetic test, December 4, 2026. Null/blank chute requests remain separately counted; invalid account requests remain counted for each valid chute. |
| Ranking tie-break | Distinct valid accounts descending, then valid-account request count descending, then `chute_id` ascending | Deterministic reporting rule; not a model-eligibility or synchronization criterion. |
| Model metadata join | Join only unique non-null `chute_id` metadata keys; report duplicates, null metadata keys, and unmatched trace IDs instead of multiplying or dropping ranking rows | Local Step 1.4 synthetic test, December 4, 2026. |
| Remote preliminary-read budget | Proposed only: 5 MiB of actual HTTP response-body bytes for shard 1 row group 95's four projected column chunks plus footer; requires an allowlisted range reader before execution | Footer metadata, December 4, 2026. DuckDB filtering/logging does not itself enforce this cap. |
| DuckDB remote diagnostic | Completed once for the pilot-overlapping portion of shard 1 row group 95 with extra metadata-derived timestamp bounds; it is a diagnostic subset, not a change to the candidate 14-day pilot window | HTTP log, December 4, 2026. Full pilot bounds and `rehash_round = 1` remained predicates. |
| Remote transfer measurement | The DuckDB diagnostic's 3,108,134-byte range total is a sum of eight response `Content-Length` headers, not independently measured process/socket bytes | HTTP logs, December 4, 2026. The 2,189,167,910-byte `HEAD` header is whole-file metadata, not a body-transfer count. |
| Full-ranking input and reproducibility | Use repository revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, shards 1 and 2, four trace columns, normalized `[1970-01-29, 1970-02-12)` window, and rehash round 1 | Step 1.4c manifest and profile, December 4, 2026. This does not establish real calendar dates or weekdays. |
| Full-ranking output | Complete exact ranking is retained in excluded processed artifacts; ranking is an input to later eligibility review, not a model-selection decision | Step 1.4c, December 4, 2026. The metadata match status must remain visible; unmatched IDs are not discarded. |
| Pilot model eligibility | `deepseek-ai/DeepSeek-V3-0324` at chute `154ad01c-a431-5744-83c8-651215124360` is verified as a text-generating LLM and is the proposed pilot model, pending explicit final approval | [Official model card](https://huggingface.co/deepseek-ai/DeepSeek-V3-0324), Step 1.4d, December 4, 2026. Proposed solely because it is highest by the predetermined exact distinct-valid-active-account rule. |
| Model modality verification | Matched models use primary developer/model-card documentation; unmatched or unverifiable chute IDs are labeled unknown, not inferred from names or traffic | Step 1.4d, December 4, 2026. |
| Model identity | Keep each chute ID separate, including different checkpoints, post-training variants, and derivative/merged models; do not merge their demand | Step 1.4d, December 4, 2026. DeepSeek V3 and V3-0324 share a base model but differ in post-training; R1T-Chimera and MAI-DS-R1-FP8 are documented derivatives. |
| Hardware metadata interpretation | `supported_gpus` is source compatibility metadata, not evidence of actual serving hardware or GPU count per replica | Step 1.4d, December 4, 2026. For the proposed chute, original value is `['h200']`. |
| Random trials | 100 initially | Check convergence; record seed later |
| GPU type, GPUs per replica, sustainable throughput | Pending | Match model, workload, hardware and latency target; use InferenceX, NVIDIA or other matching benchmarks |
| Cost per GPU-hour | Pending | Document provider cost vs rental-price proxy |
| Watts per GPU | Pending | Hardware specifications; GPU-only power capacity, not actual consumption |
| Annualization | 8,760 hours | Continuous year-round capacity scenario, not measured annual cost |

Use replica-level sustainable capacity and round up to whole replicas. Compare real capacity minus mean shifted capacity. Annual dollars = difference × cost/GPU-hour × 8,760. GPU-only MW = difference × watts/GPU ÷ 1,000,000. Facility power, if estimated later, must include explicit server overhead and PUE assumptions.
