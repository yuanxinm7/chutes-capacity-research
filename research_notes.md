# Research progress

## Setup
- Git 2.53.0 initialized locally; branch renamed main.
- Python 3.12.16 installed alongside existing Python; `.venv` created and activated.
- All nine research packages imported successfully; exact versions saved to requirements.txt.
- Project folder: ~/Documents/chutes-capacity-research.
- No Chutes data downloaded and no analysis functions written yet.

## Approved decisions
- Select model by distinct active account count, not a predetermined model.
- Shuffle whole-day blocks separately among weekdays and weekends from the start. Do not shuffle individual minutes. Preserve zero days and each account's weekday/weekend time-of-day totals. Verify actual weekday mapping from anonymized timestamps before labeling weekdays.
- Keep code, assumptions and notes separate; one function and test at a time.
- Avoid public sharing of original reference notes until reviewed.

## Hand test (future)
Three accounts, ten minutes. Each has 100 tokens/min except for a two-minute burst of 400 tokens/min. All burst at minutes 3–4 in real traffic; move B to minutes 5–6 and C to 7–8 in the illustrative shifted scenario. Each account totals 1,600 tokens; overall 4,800. At 100 tokens/min/GPU and one GPU per replica, real capacity = 12 GPUs; shifted = 6. Strictly below 1% exceedance requires covering all ten minutes. At illustrative $2/GPU-hour and 700 W/GPU, difference = $105,120/year and 0.0042 MW. This tests capacity arithmetic, not the weekday/weekend permutation itself; test that separately with complete days.

## Next
Finish organizing files and first Git commit, then inspect Chutes metadata and partitions before selecting a window or downloading request data.

## Step 1.1 — Hugging Face repository file listing (December 2, 2026)
- Added and unit-tested `list_dataset_files`, a metadata-only helper that calls Hugging Face's `list_repo_files` endpoint for a dataset repository. It does not download or open dataset files.
- The live metadata query for `harvardMadsys/chutes_metadata` returned 48 paths: `.gitattributes`, `README.md`, `data/chute_models.parquet`, and 45 trace files named `data/trace/train-00000-of-00045.parquet` through `data/trace/train-00044-of-00045.parquet`.
- This confirms that the repository exposes one separately named model-metadata Parquet file and 45 separately named trace Parquet files. Filename metadata alone does not establish the files' sizes, schemas, time coverage, rehash-round boundaries, or whether shard order has temporal meaning.
- No Chutes request data was downloaded or inspected. The next task must inspect available metadata/schema information before choosing a window or requesting any trace-file content.

## Step 1.2 — Remote Parquet footer inspection (December 3, 2026)
- The dataset README was read through a 3,683-byte HTTP range request. It documents 6,122,413,756 request rows in 45 Parquet shards ordered by `started_at`, plus a separate 4,558-row `chute_models` table. It documents that timestamps preserve relative timing but not original dates.
- The `chute_models.parquet` footer was read with a 65,536-byte range request. Its metadata reports 4,558 rows and one row group. Its schema is `chute_id` (string), `name` (string), `invocation_count` (int64), `current_estimated_price` (float64), and `supported_gpus` (string). It contains no timestamp, calendar, or rehash-round fields.
- Added and unit-tested `read_remote_parquet_metadata`, which reads a Parquet trailer and footer through validated HTTP byte ranges. It rejects ignored/invalid ranges before reading their bodies, enforces a 1 MiB footer cap, validates footer size against file size, and parses the footer in memory with PyArrow. It never requests a Parquet row group or writes trace data locally.
- Hugging Face reports `data/trace/train-00000-of-00045.parquet` as 2,155,997,857 stored bytes. One function call transferred 223,308 response-body bytes: the 8-byte trailer plus a 223,300-byte footer. A reporting-only PyArrow accessor error required one identical metadata-only retry, so trace-footer response bodies totaled 446,616 bytes for this step; no request records were downloaded.
- The inspected trace footer reports 136,200,192 rows in 136 row groups, written by `parquet-cpp-arrow version 24.0.0`. All 12 columns use ZSTD compression: `invocation_id` (int64), `function_name` (string), `chute_id` (string), `user_id` (string), `rehash_round` (int32), `instance_id` (string), `started_at` and `completed_at` (timestamp[us]), and `it`, `ot`, `ct`, `ttft` (float32).
- Every row group has min/max metadata for `started_at` and `rehash_round`. Aggregating those footer statistics gives `started_at` from `1970-01-01 00:00:00` through `1970-01-19 15:00:27.178136`, and `rehash_round` min/max of 1/1. These are Parquet statistics, not independently read request records; they do not establish data quality, values within the range, or distinct values for arbitrary columns.
- Calendar blocker: the released documentation says original dates are removed. The original trace's calendar span and weekly patterns described in the paper do not supply a mapping to the released normalized timestamps. We therefore cannot identify actual weekdays/weekends in this release and must not implement the approved weekday/weekend permutation until this is resolved. A possible seven-day-offset day-block swap is recorded only as a candidate for later evaluation, not an approved methodology change.

## Step 1.3 — Row-group map and candidate window selection (December 3, 2026)
- Added and unit-tested `map_shard_row_groups`. It reuses the validated remote Parquet-footer reader, maps every row group's row count, `started_at` and `rehash_round` min/max statistics, all available null counts, and all compressed-column sizes. It reports ordering, timestamp overlaps, positive apparent gaps, and missing timestamp statistics without reading request records.
- Mapping shard 0 confirmed 136 timestamp-ordered, non-overlapping row groups. All adjacent row groups have a positive apparent gap (largest 78.040 microseconds); this is only a gap between recorded request timestamps and is not evidence of missing source data. No adjacent pair lacks timestamp statistics. Every row group has rehash-round min/max 1/1.
- Shard 0 footer null-count ranges show that `invocation_id`, `function_name`, `chute_id`, `user_id`, `rehash_round`, `instance_id`, and `started_at` have zero reported nulls. `completed_at`, `it`, `ot`, and `ttft` have reported nulls; `ct` is reported null for every shard-0 row. These are footer statistics, not row-level data-quality validation.
- Metadata-only inspection of shards 1 and 2 used the same 1 MiB footer cap. Shard 1 spans normalized `1970-01-19 15:00:27.186736` through `1970-02-02 12:16:14.315299`; shard 2 spans `1970-02-02 12:16:14.315847` through `1970-02-14 11:57:47.642273`. Both have 136 timestamp-ordered, non-overlapping row groups, complete timestamp statistics, and rehash-round min/max 1/1 in every row group. The inter-shard apparent gaps are positive but tiny and do not establish missing data.
- Selection rule: choose the earliest normalized day-aligned 14-day interval that has 28 preceding normalized days available in the same rehash round, before considering model popularity or synchronization. Footer metadata supports the candidate pilot window `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`, with potential historical baseline interval `[1970-01-01 00:00:00, 1970-01-29 00:00:00)`. The candidate and baseline are fully contained in the mapped normalized extents of shards 0–2, all with round-1 min/max metadata. This reserves, but does not read or process, the preceding 28 days.
- Candidate pilot overlap: shard 1 row groups 95–135 and shard 2 row groups 0–106 (148 row groups total). The boundary row groups extend beyond the interval boundaries, so any later query must filter individual `started_at` values rather than include their whole contents unconditionally.
- Projected later model-ranking scan, if it reads only `chute_id`, `user_id`, `started_at`, and `rehash_round` from all overlapping row groups: 679,324,890 compressed bytes (about 648 MiB), before HTTP/Parquet overhead. This is a conservative full-column-chunk estimate; exact transferred bytes may differ if a query engine can prune Parquet pages. No ranking query or request record download has occurred.

## Step 1.4 — Local exact-account ranking implementation (December 4, 2026)
- Added and unit-tested `rank_models_by_distinct_accounts`. Given trace-shard paths, a model-metadata path, a half-open timestamp interval, a rehash round, and a DuckDB connection, it projects only `chute_id`, `user_id`, `started_at`, and `rehash_round` from the trace. It counts exact distinct non-null, non-blank account IDs across all supplied shards, so an account present in both shards is counted once per chute.
- For every non-null, non-blank `chute_id` in scope, the function reports total requests, valid-account requests, invalid-account requests, distinct active accounts, and the largest single valid account's request count and share. It separately reports requests with null and blank chute IDs, then verifies that valid-account, invalid-account, null-chute, and blank-chute categories reconcile exactly to all scoped requests. A chute with no valid accounts remains reported with zero distinct accounts and zero share.
- The metadata join first counts all `chute_id` values. Duplicate keys are reported and deliberately excluded from the join rather than multiplying ranking rows; unmatched trace chutes remain in the output with an explicit status. Null metadata keys are reported separately. `supported_gpus` is returned without reinterpretation.
- A local synthetic Parquet test covers cross-shard account de-duplication, inclusive start/exclusive end timestamps, exclusion of another rehash round, null and blank IDs, a chute with no valid account, deterministic tie-breaking (distinct accounts descending, valid-account requests descending, then `chute_id` ascending), unmatched metadata, duplicate metadata keys, and reconciliation. The suite passed: 9 tests in 0.41 seconds. No Chutes request record was downloaded or ranked.
- Footer-only follow-up for the proposed bounded remote test inspected shard 1, row group 95. Its footer statistics span normalized `1970-01-28 22:40:55.401015` through `1970-01-29 01:23:36.012328`, with rehash-round min/max 1/1. Its compressed chunks for the four ranking columns total 4,702,904 bytes: `chute_id` 491,387; `user_id` 1,624,114; `started_at` 2,585,288; and `rehash_round` 2,115. The validated trailer-and-footer request transferred 223,089 response-body bytes. This was metadata-only; no row-group data was read.
- Before the remote diagnostic, we documented that DuckDB's row-group filtering and HTTP logging are observational safeguards, not a hard transfer cap. The initially proposed 5 MiB custom range-reader budget was later superseded by explicit approval for the bounded DuckDB diagnostic recorded below. DuckDB header logging, `Content-Length`, and profiling metrics remain secondary diagnostics rather than exact socket-byte accounting.

## Step 1.4a — DuckDB remote diagnostic for shard 1, row group 95 (December 4, 2026)
- Per approval, installed DuckDB 2.0.1's official `httpfs` extension and ran one child-process diagnostic only. The installed local extension artifact is 18 MiB; its network download was not instrumented, so that artifact size is reported separately and is not counted as trace transfer.
- The query used one thread, DuckDB `memory_limit='2GB'`, a dedicated `/private/tmp` directory, disabled the HTTP metadata cache, enabled HTTP logging/profiling, and was run through a parent process that would terminate it after 30 seconds. It completed normally: 5.304 seconds inside the query and 6.041 seconds wall-clock in the child supervisor. The child peak RSS was 177,045,504 bytes (about 169 MiB); the observed dedicated temporary-directory peak was 651 bytes (the small local empty metadata fixture), with no observed DuckDB spill file.
- DuckDB 2.0.1 has no physical `file_row_group_number` selector. The diagnostic retained the approved full pilot predicates (`started_at >= 1970-01-29 00:00:00`, `< 1970-02-12 00:00:00`, and `rehash_round = 1`) and added an in-window source bound ending immediately after row group 95's footer maximum (`1970-01-29 01:23:36.012329`). This metadata-derived bound is compatible with the mapped timestamp ordering/non-overlap and limits the diagnostic to the pilot-overlapping portion of that row group; it does not alter the selected pilot window for future analysis.
- HTTP logging recorded one `HEAD` response (200; its 2,189,167,910-byte `Content-Length` describes the whole shard and is not a download count) and eight range `GET` responses, all 206. The eight response `Content-Length` values sum to 3,108,134 bytes. This is a header-based estimate, not an independently measured socket byte count; no reliable per-process macOS network counter was available without adding tooling. The ranges were: `2188902400-2189167909`, `2187014144-2187018239`, `2188554240-2188562431`, `1513975808-1513979903`, `1514192896-1514528767`, `1517441024-1517756415`, `1518755840-1520033791`, and `1515196416-1516093439`.
- The 3.11 MB range-response estimate is below the 4,702,904-byte full four-column-chunk estimate and dramatically below the full shard size. Together with the explicit four-column SQL projection and the 536,863 returned scoped requests (out of row group 95's 1,001,472 rows), this is evidence consistent with column projection, timestamp/statistics pruning, and page-level pruning. It is not a proof of a physical one-row-group scan: the profiling artifact was overwritten when the script subsequently queried `duckdb_logs()`, so this run has no trustworthy DuckDB row-group-count metric. No automatic retry was made.
- The diagnostic subset produced 91 valid chute IDs and 536,863 requests. All had valid, non-blank chute and account IDs; invalid-account, null-chute, and blank-chute counts were zero, so reported categories reconcile. It ranked only the subset and used an empty local model-metadata fixture to avoid downloading model-metadata contents; consequently all 91 IDs are deliberately reported as unmatched and no model was selected.
- Conclusion: DuckDB/httpfs is provisionally suitable for a controlled full-ranking scan because the diagnostic was fast, stayed well under the timeout and memory cap, and fetched a small set of ranges. It does not provide a hard transfer ceiling, and the missing scan-profile metric must be fixed in any subsequent instrumentation. The approved full scan, model-metadata join, and model selection remain unperformed.

## Step 1.4c — Full exact model ranking (December 4, 2026)
- Ran the approved full scan exactly once against dataset repository revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`. It used only trace shards 1 and 2, projected `chute_id`, `user_id`, `started_at`, and `rehash_round`, and applied the approved normalized half-open window `[1970-01-29 00:00:00, 1970-02-12 00:00:00)` plus `rehash_round = 1`. It did not read historical traffic or perform token-demand aggregation.
- DuckDB 2.0.1 used one thread, a 2 GB memory limit, a 30 GB temporary-directory cap, and a parent-enforced 30-minute timeout. The query completed normally in 95.759 seconds (99.411 seconds supervisor wall time). The child peak RSS was 472,825,856 bytes; the parent observed a 228,176-byte temporary-directory peak, and the DuckDB profile reports zero temporary-directory usage and zero bytes spilled.
- The profile was copied before any subsequent SQL logging query. It reports 679,609,603 engine bytes scanned, 150 row groups scanned out of 274 considered, 147,691,089 rows scanned, 928,539,633 bytes peak buffer memory, and 69.731 CPU seconds. These are DuckDB metrics, not socket-byte measurements.
- HTTP logs recorded two trace `HEAD` 200 responses and 560 trace range `GET` 206 responses. The response `Content-Length` values for trace ranges sum to 869,928,050 bytes (about 830 MiB); this is a header-based estimate, not measured process/socket transfer. It is about 28% above the 679,324,890-byte compressed-column estimate but below the predeclared 1 GiB warning threshold. The model-metadata fetch recorded one `HEAD` 200 and one range `GET` 206, with a 199,541-byte range-response header total. No unexpected non-range trace `GET`, failed range status, or automatic retry was observed.
- The complete 4,558-row `chute_models.parquet` metadata table was fetched once into the task temporary directory and joined locally. Metadata contains no duplicate non-null `chute_id` keys and no null keys. Of 141 ranked chute IDs, 30 matched metadata and 111 remained explicitly unmatched; no join multiplication occurred.
- Exact ranking output covers 147,681,973 requests and 141 valid chute IDs. All requests had non-null, non-blank chute and account IDs by the applied definition: valid-account requests 147,681,973; invalid-account requests 0; null-chute requests 0; blank-chute requests 0. These categories reconcile exactly to the total. The top-ranked chute is `154ad01c-a431-5744-83c8-651215124360` (`deepseek-ai/DeepSeek-V3-0324`) with 64,007 exact distinct active accounts, 103,445,671 valid-account requests, and a 9.016% largest-account request share. This is a ranking finding only; modality verification and model selection remain deferred to Step 1.4d.
- Saved and read-verified reusable artifacts (excluded from Git): `outputs/step_1_4c_model_ranking.parquet` (complete ranking), `outputs/step_1_4c_model_ranking_run.json` (provenance, quality, metadata, HTTP, and resource metrics), and `outputs/step_1_4c_model_ranking_profile.json` (complete DuckDB ranking profile). The manifest records SHA-256 hashes for the Parquet and profile artifacts.

## Step 1.4d — Model eligibility verification and proposed pilot selection (December 4, 2026)
- Used only the saved Step 1.4c ranking artifact and manifest; no trace shard was rescanned or downloaded. The preserved input remains repository revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, normalized interval `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`, and `rehash_round = 1`.
- Primary model documentation identifies the matched top-ten entries as follows: `deepseek-ai/DeepSeek-V3-0324`, `deepseek-ai/DeepSeek-R1`, `tngtech/DeepSeek-R1T-Chimera`, `Qwen/Qwen3-235B-A22B`, `deepseek-ai/DeepSeek-V3`, and `microsoft/MAI-DS-R1-FP8` are text-generating language models; `Qwen/Qwen2.5-VL-32B-Instruct` is a multimodal vision-language model. The three unmatched top-ten chute IDs have no saved metadata name and are classified as unknown rather than inferred from traffic or identifiers. Sources: [DeepSeek-V3-0324](https://huggingface.co/deepseek-ai/DeepSeek-V3-0324), [DeepSeek-R1](https://huggingface.co/deepseek-ai/DeepSeek-R1), [R1T-Chimera](https://huggingface.co/tngtech/DeepSeek-R1T-Chimera), [Qwen3](https://huggingface.co/Qwen/Qwen3-235B-A22B), [DeepSeek-V3](https://huggingface.co/deepseek-ai/DeepSeek-V3), [MAI-DS-R1-FP8](https://huggingface.co/microsoft/MAI-DS-R1-FP8), and [Qwen2.5-VL](https://huggingface.co/Qwen/Qwen2.5-VL-32B-Instruct).
- The highest-ranked chute, `154ad01c-a431-5744-83c8-651215124360` (`deepseek-ai/DeepSeek-V3-0324`), satisfies the approved text-generating-LLM eligibility condition. It has 64,007 distinct valid active accounts, 103,445,671 total (and valid-account) requests, a 9,326,798-request largest account, a 9.016% largest-account share, and original `supported_gpus` metadata value `['h200']`.
- DeepSeek-V3-0324 accounts for 103,445,671 / 147,681,973 = 70.046% of all pilot-window requests. Its 64,007 distinct active accounts are 5.290 times the second-ranked chute's 12,100 (an absolute difference of 51,907). These quantities report the predetermined distinct-account ranking and descriptive concentration only; neither synchronization outcomes nor concentration was used to choose the candidate.
- Model metadata matches account for 138,481,725 pilot-window requests (93.770%); unmatched chute IDs account for 9,200,248 (6.230%). There are 30 matched and 111 unmatched ranked chute IDs. This is a metadata-coverage limitation; unmatched IDs were retained and no attempt was made to resolve all of them in this step.
- Related entries remain separate units of analysis. No two matched ranking rows have the same exact model name. DeepSeek states that V3-0324 and the separately ranked `deepseek-ai/DeepSeek-V3` use the same base model but differ in post-training; the latter is therefore not merged with V3-0324. `tngtech/DeepSeek-R1T-Chimera` is documented as a merge of DeepSeek-R1 and DeepSeek-V3-0324, and `microsoft/MAI-DS-R1-FP8` is a Microsoft post-trained DeepSeek-R1 variant; both remain distinct chute/model configurations. Sources: [DeepSeek V3-0324 update](https://www.deepseek.com/news/v3-0324/), [R1T-Chimera card](https://huggingface.co/tngtech/DeepSeek-R1T-Chimera), and [MAI-DS-R1-FP8 card](https://huggingface.co/microsoft/MAI-DS-R1-FP8).
- Proposed, pending explicit final approval: use DeepSeek-V3-0324 for the pilot because it is the highest-ranked chute under the precommitted exact distinct-valid-active-account rule and is verified eligible as a text-generating LLM. This is not yet a final model-selection decision.
- `supported_gpus` is preserved as source metadata only. For DeepSeek-V3-0324, `['h200']` identifies a supported GPU type; it does not show which GPU actually served these requests or how many GPUs a replica requires. Throughput and capacity interpretation remain out of scope until Step 2.

## Step 2 — Local account-minute token aggregation implementation (December 4, 2026)
- The pilot model is now fixed as `deepseek-ai/DeepSeek-V3-0324`, chute `154ad01c-a431-5744-83c8-651215124360`, at dataset revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, normalized `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`, and rehash round 1. Expected validation targets remain 103,445,671 requests and 64,007 distinct valid accounts.
- Added and locally unit-tested `aggregate_selected_model_account_minutes`. It materializes only the selected model's seven required columns (`chute_id`, `user_id`, `started_at`, `rehash_round`, `it`, `ot`, `ct`) into a DuckDB temporary relation, then writes a sparse ZSTD Parquet account-minute table. Each request is assigned to its normalized `started_at` minute; this is an arriving-work proxy, not a measurement of GPU execution in that minute.
- The output retains model ID, user ID, rehash round, minute, request count, and separate input/output/cached token sums. It also retains known, missing, negative, non-finite, non-integer, and zero counts for every token field. It never constructs a dense account-by-minute grid or silently changes recorded values. A cached-token sum is null when all cached-token values in that account-minute are null; missing cached tokens are never interpreted as zero.
- Dataset documentation defines `it` as input tokens, `ot` as output tokens, and `ct` as cached-prefix tokens. It says `ct` is available for approximately the last ten weeks of the trace and null earlier, but does not state whether `ct` is included in `it`; this relationship remains unknown and the fields remain separate. Source: [dataset card](https://huggingface.co/datasets/harvardMadsys/chutes_metadata).
- The function audits non-null values separately from valid values. A valid value is non-null, finite, non-negative, and integer-valued. Negative and non-integer category counts may overlap; non-finite values are excluded from the non-integer comparison. No rounding, clipping, imputation, or exclusion is applied. It also reports the maximum finite individual request value for each field and its normalized account-minute as a descriptive diagnostic only.
- Token conservation compares each field's source valid-account sum with the sum of its account-minute aggregates in double precision, with tolerance `max(1e-9, abs(source_sum) * 1e-12)`. Requests lacking a valid account are explicitly counted and their token sums reported separately. A conservation comparison is marked not meaningful, rather than forced, when valid-account values include NaN or infinity.
- The synthetic test includes two shards, same-minute multi-request aggregation, an absent minute, inclusive-start/exclusive-end checks, other chute and round exclusion, null/blank user IDs, null/negative/non-finite/non-integer/zero values, all-null cached tokens, and extrema. It passes with the suite: 10 tests in 0.75 seconds. The hand-checked fixture yields nine scoped requests, seven valid-account requests, two invalid-account requests, three distinct valid accounts, and five sparse account-minute rows; output-token conservation reconciles while input and cached-token comparisons correctly report non-finite limitations.
- Before any remote request-data scan, the existing safe footer reader re-read only the footers of shards 1 and 2 (each still subject to the 1 MiB footer cap) and summed the seven approved columns over the 148 mapped pilot-overlapping row groups. The exact compressed-column projection is 1,185,571,209 bytes (about 1.104 GiB): shard 1 row groups 95–135, 328,970,218 bytes; shard 2 row groups 0–106, 856,600,991 bytes. By column: `chute_id` 59,741,449; `user_id` 241,944,084; `started_at` 377,326,337; `rehash_round` 313,020; `it` 284,856,499; `ot` 221,107,436; `ct` 282,384 bytes.
- Applying the Step 1.4c observed HTTP-range/header factor of 1.2806 gives a planning estimate of about 1,518,215,607 bytes (1.414 GiB), plus negligible footer metadata. The future child-process scan will use an observational unexpected-transfer warning at 1.75 GiB (1,879,048,192 bytes), not a hard network cap. No Step 2 request records, historical traffic, benchmarks, capacity calculations, or randomization have been run.

### Step 2a refinement — request-size diagnostics (December 4, 2026)
- Added two descriptive fields to every sparse account-minute row: the maximum valid single-request input tokens and maximum valid single-request output tokens. A valid token measurement is non-null, finite, non-negative, and integer-valued; each maximum remains null when its account-minute has no valid measurements. No request is removed or altered.
- Added overall p50, p99, and p99.9 for valid individual input-token and output-token measurements to the function result for later run-manifest recording. They use DuckDB `approx_quantile`, so they are approximate rather than exact. They are calculated from the existing temporary selected-request relation, after its single future remote scan, and do not cause another remote scan.
- Rationale: a global maximum alone cannot explain whether an account-minute demand spike reflects many smaller requests or one unusually large request. Per-account-minute maxima and global request-size percentiles expose that distinction without retaining or rescanning raw request data. They are diagnostics only, not outlier thresholds, workload adjustments, or model-selection criteria.
- Alternatives considered: exact percentiles would require additional global ordering/work for no methodological benefit at this diagnostic stage; they were not chosen. Omitting per-minute maxima would keep the artifact slightly smaller but would lose the request-size context needed to interpret spikes. Percentiles remain pooled across the selected model/window and therefore do not describe each account or minute separately, nor do they measure GPU cost.
- Trade-offs and limits: approximate percentiles use bounded aggregate state and add no material memory or temporary-disk demand; they do add one local pass over the staged temporary relation and therefore some execution time, but no network transfer. The two per-row maxima add two double-precision values (16 uncompressed bytes) per sparse account-minute row, so final artifact growth depends on the observed sparse-row count and will be measured during the remote run. The existing 2 GB memory and 30 GB temporary-disk limits remain appropriate, subject to that run's observed metrics.
- The extended synthetic fixture verifies the new maxima, including null when no valid measurement exists in an account-minute, and verifies non-null approximate percentile outputs, their method label, and percentile ordering. The local suite passed: 10 tests in 0.67 seconds.

### Step 2a mutation test — cached-token null preservation (December 4, 2026)
- Before mutation, the Git worktree was clean and the full local suite passed: 10 tests in 0.65 seconds. The aggregation SQL was then temporarily mutated, without changing any test assertion, to apply `COALESCE(sum(ct), 0.0)` so that an all-null cached-token aggregate would incorrectly become zero.
- The unchanged suite correctly failed: `test_aggregate_selected_model_account_minutes_preserves_sparse_tokens_and_audits` at `tests/test_dataset_catalog.py:487`, where the fixture asserts `account_c_two["ct_tokens_sum"] is None`; the mutated result was `0.0`. Result: 1 failed, 9 passed in 0.69 seconds.
- The mutation was removed without commit. The source and test files then matched the prior committed implementation, the full suite passed again (10 tests in 0.72 seconds), and the worktree was clean before this documentation entry. This confirms the existing synthetic test detects this cached-token missingness regression.

### Step 2b recovery and local validation (December 4, 2026)

- The one approved remote aggregation attempt completed DuckDB's staged scan and wrote a temporary Parquet aggregation, but its child process deadlocked while handing its diagnostic payload to the parent. The runner joined the child before draining its multiprocessing queue. No production Step 2 artifact or manifest was published, and no retry was made.
- Before termination, the two remaining non-scratch files were copied without alteration to the Git-excluded recovery directory `recovery/step_2b_attempt_20261204/`: `account_minute_tokens.parquet` (582,690,307 bytes; SHA-256 `298d95796c77df32617e0a536f2b34de7638a99c7741504bed6c1ef10ed52169`) and `stage_profile.json` (7,359 bytes; SHA-256 `e79fb8db74af12de81a2244e42d56db60109fdd6904d14d8cb7729aae6c1aa97`). Original temporary files remain in `/private/tmp/chutes-step-2-1796380274/`. The recovery copies and originals matched by size and SHA-256 before termination; the recovery copies were rechecked after termination.
- No staged request-level Parquet, DuckDB database, HTTP log, or diagnostic payload was persisted. DuckDB spill files had already been cleaned. Therefore raw-to-aggregate token conservation, individual-request percentiles, the full source token audit, and HTTP-response diagnostics cannot be reconstructed from the preserved files alone.
- A local DuckDB validation forced a value-level read of all 28 Parquet columns and 51,224,265 sparse rows. The recovered schema exactly matches the approved account-minute output: identifier/time/request-count fields; separate `it`, `ot`, `ct` sums; per-minute input/output request maxima; and known/missing/negative/non-finite/non-integer/zero counters for each token field. It has 417 row groups and 20,153 observed normalized minutes.
- Independent comparisons against prior real-data results: recovered request-count sum is 103,445,671 and recovered distinct valid accounts are 64,007, exactly matching the approved Step 1.4c ranking targets. The preserved profile independently records the approved two shard URLs at revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, all seven projected columns, the locked model/window/round predicates, 103,445,671 rows emitted by `READ_PARQUET`, and 1,185,571,209 projected compressed bytes scanned.
- Internal artifact checks: every row uses the selected chute ID and rehash round 1; no user IDs are null or blank; all minutes are minute-aligned and lie in `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`; account-minute keys are unique; and no request count is nonpositive. The earliest and latest observed minutes are `1970-01-29 00:00:00` and `1970-02-11 23:59:00`. The seven unobserved normalized minutes are absence of selected-model requests, not evidence of missing source data.
- Aggregate-reconstructed token findings (not an independent raw-data audit): `it` has 98,827,028 known and 4,618,643 missing values (4.465% missing), total 745,252,581,758; `ot` has the same known/missing counts and totals 40,479,237,123. Their reconstructed negative, non-finite, and non-integer counts are zero; zero counts are 2 (`it`) and 227 (`ot`). `ct` is missing for all 103,445,671 requests (100%); every one of the 51,224,265 account-minute rows has an all-missing cached-token aggregate and a null cached-token sum, with no known, negative, non-finite, non-integer, or zero cached-token value. Known-plus-missing counts reconcile to request counts for every row and field.
- From the retained per-account-minute maxima, the maximum valid input request is 27,790,548 tokens at normalized account-minute (`u1_0102722`, `1970-02-07 22:01:00`), and the maximum valid output request is 36,953 tokens at (`u1_0098097`, `1970-02-08 03:01:00`). These are recoverable aggregate diagnostics; the raw request relation is unavailable, so no individual-request percentile is reconstructed or claimed.
- The preserved stage profile establishes the original remote staging query, not the later aggregation/audit queries: 148 of 272 row groups were scanned, DuckDB IO reports 1,370,283,122 bytes read in 970 operations, scan time 112.788 seconds (107.719 CPU seconds), profile peak buffer memory 2,005,958,159 bytes, and profile peak temporary directory size 4,501,340,160 bytes. Its 2,005,958,159-byte peak is slightly above the nominal 2,000,000,000-byte setting. These are DuckDB profile metrics, not independent socket-transfer measurements.
- Artifact-integrity audit: `outputs/` contains only the prior Step 1.4c ranking Parquet/profile/manifest; `data/raw/` and `data/processed/` are empty. The existing tests create synthetic Parquet fixtures only through pytest `tmp_path`; the runner's `--local-preflight` creates fixtures and temporary artifacts under a fresh `/private/tmp/chutes-step-2-*` directory and removes them after successful validation. No synthetic fixture was found in `outputs/`, `data/raw/`, or `data/processed/`. The recovery directory is explicitly excluded from Git.

### Step 2b recovery — descriptive large-request and token-missingness investigation (December 4, 2026)

- This is a read-only, synchronization-blind analysis of the recovered account-minute aggregate only. It does not access trace shards, alter token values, or establish individual-request anomaly counts: a row whose per-minute maximum exceeds a threshold contains at least one such valid input measurement, but can contain more than one.
- Primary documentation is internally non-identical: the V3-0324 card says it has the same structure as DeepSeek-V3, whose repository documents a 128K context length, while V3-0324's published `config.json` has `max_position_embeddings: 163840` (160K). Neither is evidence of the historical Chutes serving configuration, request validation, tokenizer use, or enforcement; those serving details remain unknown. Sources: [V3-0324 model card](https://huggingface.co/deepseek-ai/DeepSeek-V3-0324), [DeepSeek-V3 repository](https://github.com/deepseek-ai/DeepSeek-V3), and [V3-0324 config](https://huggingface.co/deepseek-ai/DeepSeek-V3-0324/raw/main/config.json).
- Account-minute rows containing a maximum valid input request above 128,000: 29,312 rows, 299 accounts, and 14,488 normalized minutes; together their minutes contain 898,603 requests and 25,422,618,418 recorded input tokens (3.411% of recovered total input demand). Above 131,072: 28,216 rows, 287 accounts, 14,324 minutes, 760,450 requests, 23,918,039,951 tokens (3.209%). Above 256,000: 5,508 rows, 146 accounts, 4,983 minutes, 168,547 requests, 7,876,876,510 tokens (1.057%). Above 1,000,000: 158 rows, 29 accounts, 155 minutes, 1,989 requests, 530,675,782 tokens (0.0712%). Above 10,000,000: 2 rows from one account in two minutes, two requests, 55,557,364 tokens (0.00745%). These are amounts in affected *minutes*, not token amounts attributable only to the threshold-exceeding individual request.
- The twenty largest retained per-minute maxima total 107,020,601 input tokens. Their corresponding account-minutes total 112,521,838 input tokens, so those maxima account for 95.111% of recorded input demand in those minutes; 14 of the 20 equal the entire minute sum and 18 account for at least 99%. The two largest are 27,790,548 (`u1_0102722`, `1970-02-07 22:01`) and 27,766,816 (same account, `1970-02-07 22:05`), each in a one-request minute. This establishes unusual recorded values, not their cause or validity.
- Above-128K affected demand is concentrated: the three largest accounts account for 91.302% and the top ten for 95.712% of affected-minute input demand. The two leading accounts are `u1_0115119` (10,827 rows; 10.571B tokens; 3–11 February normalized) and `u1_0062728` (1,391 rows; 6.791B tokens; throughout the window). Affected-minute demand is also concentrated late in the normalized interval: 7–10 February each contribute 3.22–4.30B tokens. These dates are normalized, not actual calendar dates.
- Input and output missingness are exactly paired in the retained aggregate: each has 4,618,643 missing measurements (4.465%); no account-minute has a different input versus output missing count. There are 1,210,922 all-missing input/output account-minute rows, spanning 48,497 accounts and 20,149 of 20,153 observed minutes. The largest missing-count account, `u1_0062728`, has 523,516 missing requests (11.335% of all missing; 5.613% of its requests). Missingness is temporally concentrated: the busiest upper 1% of normalized minutes (202 minutes, cutoff 7,344.48 requests/minute) has 36.927% missingness versus 3.884% in all other minutes, and contains 14.547% of every missing measurement. Several leading missing minutes on 6 February and 11 February have 82.9–97.6% missingness; again these are normalized dates.
- `ct` remains missing for every recovered request and every account-minute aggregate in this observation window. It is retained as null and is not interpreted as zero caching.
- The Hugging Face dataset viewer displays a published-dataset `it` maximum of approximately 15.4 million, independently confirming that unusually large recorded input-token values occur in the release. It is only a displayed dataset-wide lower bound, does not independently validate this pilot's 27.8 million maximum, and provides no explanation or basis for exclusion. Source: [Chutes metadata dataset viewer](https://huggingface.co/datasets/harvardMadsys/chutes_metadata).
- No cleaning rule is adopted. The recovered aggregate cannot determine per-request frequency above a threshold, inspect request content/configuration, distinguish data-generation behavior from model/service behavior, or independently revalidate raw-to-aggregate conservation and percentiles. Any future treatment requires an explicit, separate methodology decision.

### Pre-inspection evidence review and missingness-ranking sensitivity (December 4, 2026)

- This additional review used no remote trace records. The code/documentation review used the published workload artifact at commit `dad9a641e0c8ae54b1e9704a1e9a254063b02fb1`, the paper, the dataset card, and a read-only clone of the *current* public Chutes API at commit `3b5609f42f84e29dea374382ef1fa95b0fda329c` (dated 2026-09-03). The latter is post-trace implementation evidence only and is not treated as evidence that the historical trace was generated the same way.
- **Verified for the release:** the workload repository says one trace row is one API invocation and exposes `it`, `ot`, `ct`, `ttft`, `started_at`, `completed_at`, `function_name`, and instance identifiers unchanged in its analysis view. It explicitly says the released timestamps are elapsed from trace start, not calendar dates. Its session-reconstruction query deliberately requires non-null `it`, `ot`, `user_id`, and `instance_id`, limits to four generation endpoints, and replaces missing `ct` with zero *for that simulation*. This is a downstream-analysis filter/transform, not a declaration of the meaning of nulls in the released trace. Sources: [trace-view code](https://github.com/HarvardMadSys/chutes_workload/blob/main/scripts/build_trace_view.py), [session code](https://github.com/HarvardMadSys/chutes_workload/blob/main/src/chutes_sim/sessions.py), [dataset card](https://huggingface.co/datasets/harvardMadsys/chutes_metadata).
- **Verified published-analysis filtering:** the paper-reproduction token CDF queries retain rows with `it IS NOT NULL`, `it > 0`, and `completed_at IS NOT NULL`; output/input-ratio queries additionally require positive non-null `ot`. The workload-overview token time series includes only rows with `completed_at IS NOT NULL` and then coalesces null token fields to zero. The repository therefore does filter analyses for completed/non-null/positive subsets, but this does not establish a universal trace-cleaning rule and does not explain the outliers or nulls. Sources: [token/latency reproduction](https://github.com/HarvardMadSys/chutes_workload/blob/main/paper/02_token_shape_latency/reproduce.py), [workload-overview reproduction](https://github.com/HarvardMadSys/chutes_workload/blob/main/paper/01_workload_overview/reproduce.py), [paper](https://arxiv.org/abs/2608.13573).
- **Verified current-code behavior, not historical behavior:** the current Chutes API records invocation `started_at`, `completed_at`, an `error_message`, and a metrics object. Its LLM path obtains token usage from engine-reported usage when present, otherwise estimates prompt/output token counts from a tokenizer or fallback byte/character rule. In the current streaming path it uses the last observed usage update when a client disconnects; its normal path also has sanity checks that reject implausible engine-reported counts relative to its estimate and may use estimates. The error path stores a record with an error message but without the normal metrics argument. This establishes that current code can retain failed/disconnected attempts and can use estimates, but the release does not expose `error_message` or request status and the historical code/configuration/version are unverified. Source: [current `api/chute/util.py` pinned to inspected commit](https://github.com/chutesai/chutes-api/blob/3b5609f42f84e29dea374382ef1fa95b0fda329c/api/chute/util.py).
- **What remains unknown:** neither the dataset card/paper nor the published workload code defines null `it`/`ot`, documents an explicit failure/cancellation field in the released trace, states whether an oversized recorded input was fully accepted/processed, or supplies historical API accounting code. The present evidence supports hypotheses (failed/incomplete invocation, missing telemetry, tokenizer/accounting issue, retry/stream interruption, or a real unusual request) but confirms none. It also does not establish whether `ct` is included in `it`; `ct` is entirely null in this pilot window.
- The local minute sensitivity analysis covers all 20,160 normalized minutes: the 20,153 observed minutes plus seven explicitly zero-request minutes. “Busiest 1%” is exactly `ceil(0.01 × 20,160) = 202` minutes. Every ranking uses descending volume and ascending normalized minute as its deterministic tie-breaker. The raw ranking totals 103,445,671 requests. For a request count with both `it` and `ot` recorded, the recovered aggregate cannot identify the individual-level intersection: it retains only per-account-minute fieldwise known/missing counts, even though the two missing counts happen to match in every aggregate.
- Accordingly, the record-both volume is bounded without assuming joint missingness. Per account-minute, lower bound = `max(0, known_it + known_ot − request_count)`; upper bound = `min(known_it, known_ot)`. Summed over the window, the bounds are 96,127,320 and 98,827,028 requests respectively (raw total 103,445,671). These bounds are descriptive only; neither is a cleaning rule or a claim that all non-null values jointly belong to the same requests.
- Under the conservative lower-bound ranking, only 36 of the raw top 202 minutes remain top 202; under the permissive upper-bound ranking, 58 remain. The lower- and upper-bound top sets overlap in 175 minutes. Among raw-top minutes, the lower-bound rank change has median +8,158 places (larger is worse) and maximum +20,134; the upper-bound sensitivity still has median +1,868 and maximum +20,132. This is driven strongly by two normalized bursts: 1970-02-06 13:33–13:50 and 1970-02-11 10:05–10:08, whose raw volumes are 11,424–17,518 requests/minute but whose conservative jointly-recorded lower bounds are only 18–650 in many minutes. These are normalized times, not calendar labels.
- The raw top-202 minutes contain 1,819,465 requests and 671,866 fieldwise-missing input (and equally many output) measurements: 36.927% of requests in those minutes, versus 3.884% outside them. The largest contributor is `u1_0062728` with 56,225 missing measurements (8.369% of missing measurements in the raw top set; 38.706% of that account's requests in those minutes). However, this is not principally a single-account issue: 30,230 accounts have any missing measurement in the raw top set; the top 1/5/10/20 accounts contribute 8.37% / 10.98% / 13.43% / 18.13% respectively. By normalized day, 6 February accounts for 289,871 missing measurements (81.50% of its raw-top-set requests) and 11 February for 270,786 (48.49%).
- The recovered aggregate establishes matching *aggregate* input/output missing counts, not joint missingness at request level. It can therefore provide the bounds above and exact counts for account-minutes with no missing values, but cannot calculate an exact complete-request minute ranking, test whether missing `it` and missing `ot` are the same invocation, or associate missingness with completion/endpoint/latency. A targeted request-level inspection is required before adopting any interpretation.
- Proposed next inspection (not executed): use the pinned revision and the two approved shards with a single, narrow, read-only DuckDB query that projects only `invocation_id`, `function_name`, `user_id`, `started_at`, `completed_at`, `instance_id`, `it`, `ot`, `ct`, and `ttft` (plus the fixed filter fields where required). Filter by the selected chute, round, and a predeclared small list of account-minute predicates: both 27.8M candidates; 8–10 other maxima selected deterministically from the retained top-20 list; 8 high-missing raw-top minutes spanning the two bursts; 4 ordinary missing minutes; and 8 ordinary complete-measurement minutes sampled deterministically by time. Keep all rows returned for each chosen account-minute, rather than selecting a convenient outcome. Duration (`completed_at - started_at`), `completed_at` nullness, endpoint (`function_name`), `instance_id`, and `ttft` can distinguish patterns compatible with short/failed/stream-interrupted versus long completed execution, but none is an explicit failure status in the release and none alone proves GPU work.
- Transfer estimate for that future query is necessarily provisional until approved metadata/range access identifies exact affected row groups and column chunk sizes. The existing seven-column estimate averages 8.01 MB compressed per scanned row group (1,185,571,209 bytes / 148). The inspection adds five mostly string/timestamp/float columns and targets roughly 20–30 discontiguous normalized minutes, so a practical planning envelope is **0.2–0.6 GiB**, with a 1 GiB stop-and-report threshold; predicate/page pruning could make it smaller, but SQL `LIMIT` would not guarantee that. The procedure should log HTTP ranges and profile before execution, use a single thread and bounded child process, and stop rather than retry if transfers materially exceed that envelope. This is a proposal, not authorization to access records.
- Questions for the dataset authors: (1) historical definitions and sources of `it`, `ot`, `ct`, and whether cached tokens are included in input; (2) whether null `it`/`ot` means absent telemetry, incomplete/failure/cancellation, or another state; (3) whether the release contains failed/rejected/interrupted attempts and, if so, an omitted status/error field or documented filter; (4) historical model/context/tokenizer enforcement for this chute; (5) whether very large `it` values can arise from estimates, retries, malformed payloads, or accounting semantics without corresponding model prefill; and (6) the exact request filters used for every published token-length claim.

### Targeted request-level extraction — preserved, detailed analysis deferred (December 4, 2026)

- Before trace access, committed the predeclared plan at `plans/step_2_targeted_request_sample_plan.json` (SHA-256 `12ec87c134638939e0d01dee3745103f1a2f9bfd78e0acdeba184c8ee5abbcf6`). It locks the existing dataset revision, chute, normalized window, rehash round, two shards, 12 projected trace fields, and exact samples: two 27.8M account-minutes, eight other ranked large-input account-minutes, eight full high-volume/missingness minutes, four full ordinary-missingness minutes, and eight ordinary complete account-minutes. The plan was saved before any remote record request and contains no cleaning rule.
- The runner deadlock was minimally corrected by draining the child-process queue while the child is alive, rather than calling `join()` before draining it. Both the amended aggregation runner and the new targeted-extraction runner passed synthetic-only preflights with a deliberately 16 MiB diagnostic queue payload, which exercises the prior pipe-fill failure mode. The targeted preflight read five synthetic rows, produced five grouped extracted rows, made no HTTP requests, and deleted its temporary artifacts. The local unit suite then passed: 10 tests in 0.30 seconds.
- One remote targeted extraction was run successfully after the sandbox-only DNS failure was rerun in the approved network-enabled environment. The sandbox attempt made no connection, created no extract, and is not counted as a trace scan. The actual run used one DuckDB thread, nominal 2 GB memory limit (reported 1.8 GiB), 30 GB temporary-disk limit (reported 27.9 GiB), and a parent 30-minute timeout; it completed in 161.773 seconds without timeout, with 791,969,792-byte peak child RSS and 1,562,602-byte observed local temporary use.
- The runner wrote, fully read back, and preserved the dedicated Git-excluded extract before any detailed analysis: `outputs/step_2_targeted_request_extract.parquet` (134,011 rows; two Parquet row groups; 1,538,243 bytes; SHA-256 `89a5d6e6b1ea03898c1dd3aee698f98e07a3fa6392b83f1f1fe27d1e00d13226`). Its schema is the 12 predeclared source fields plus `sample_group`; group counts are high-volume/missingness 127,148, ordinary-missingness 6,843, other-large 10, largest-two 2, and ordinary-complete 8. The companion manifest and pre-query profile were saved alongside it, and the manifest records plan hash, revision, source paths, settings, HTTP logs, and artifact checksum.
- The extraction exhibited substantial, unexpected over-fetch. The profile reports 148 of 272 candidate row groups, 103,445,671 rows, and 2,412,858,177 DuckDB bytes scanned—effectively the entire selected-model/window relation, rather than only the narrow samples. HTTP logging records two `HEAD` 200s and 1,229 range `GET` 206s. Summing only range-response `Content-Length` headers gives 2,411,781,234 bytes (2.246 GiB): 668,568,870 from shard 1 in 362 ranges and 1,743,212,364 from shard 2 in 867 ranges. This exceeds the predeclared 1 GiB observational warning threshold and the 0.2–0.6 GiB planning envelope. The sum is header-based rather than an independently measured socket count; the two `HEAD` whole-file `Content-Length` values are excluded.
- Likely mechanism: the SQL has selective minute/user predicates but DuckDB/httpfs had to scan all row groups overlapping the 14-day window for the selected chute. The profile therefore establishes neither row-group pruning to the requested minutes nor a bounded targeted physical read. This is an operational observation, not a conclusion about request data. Per the approved safeguard, detailed request-level analysis is deferred pending review of this over-fetch; no retry, additional trace query, cleaning rule, or GPU-capacity analysis was performed.

### Targeted request-level extract — local descriptive investigation (December 4, 2026)

- This investigation is strictly local: it uses the saved targeted extract, immutable plan, manifest/profile, and recovered account-minute aggregate. No remote trace request was made. The recovered aggregate SHA-256 was rechecked as `298d95796c77df32617e0a536f2b34de7638a99c7741504bed6c1ef10ed52169`, exactly matching the approved value. The extract SHA-256 is `89a5d6e6b1ea03898c1dd3aee698f98e07a3fa6392b83f1f1fe27d1e00d13226`; it has 134,011 rows and the 12 predeclared source columns plus `sample_group`. Its manifest plan hash matches the immutable plan.
- Sample coverage exactly matches the recovered aggregate: high-volume/missingness 127,148 requests, ordinary-missingness 6,843, other-large 10, largest-two 2, ordinary-complete 8. All 18 account-minute selections (largest, other-large, ordinary-complete) exactly reproduce their recovered request counts, input/output sums, input maxima, and input/output missing counts. This validates extract coverage and provenance; it does not make the deliberately selected sample representative of the full pilot.
- **The two ~27.8M rows are direct source-record observations:** invocation `10181145913`, user `u1_0102722`, `chat_stream`, instance `i0298183`, started `1970-02-07 22:01:20.180300`, completed `1970-02-07 22:03:01.690641`, duration 101.510341 s, `it=27,790,548`, `ot=1`, `ct=null`, `ttft=101.438004`; and invocation `10181180556`, same user, `chat_stream`, instance `i0871767`, started `1970-02-07 22:05:35.721517`, completed `1970-02-07 22:07:24.873463`, duration 109.151946 s, `it=27,766,816`, `ot=1`, `ct=null`, `ttft=109.069000`. `completed_at` is a timestamp field, not a verified success outcome; these records do not prove that every recorded input token was physically processed.
- The other preselected large account-minutes retain nine additional multi-million-token records (2,719,636 to 4,133,499 input tokens) plus one ordinary 250-token record sharing one selected two-request minute. All eleven multi-million-token records have non-null `it`/`ot` and `completed_at`; seven have `ot=1`, four have `ot=42`; seven use `chat_stream`, four `chat`. Recorded durations span 8.774–109.152 seconds for the multi-million rows. Where present, `ttft` is close to the recorded duration for the one-token streamed rows. Repetition is visible: `u1_0050568` contributes four 2.56–2.93M chat records with `ot=42`; `u1_0078036` contributes two 2.84–3.94M chat-stream records with `ot=1`, one on the same instance (`i0867177`) across two minutes. These are descriptive patterns in a selected set, not evidence of cause.
- Exact request-level joint missingness is established **only for this extract**: 115,386 requests have both `it` and `ot` null; zero have exactly one of those fields null; 18,625 have both present. Thus the matching aggregate missing counts in these samples reflect joint missingness, but no inference is made beyond the sampled request records. `ct` is null in every extracted row.
- In the eight high-volume selected minutes, 115,110/127,148 requests have both input/output fields missing and 12,038 have both recorded. The missing requests have `completed_at` present 112,660 times (97.87%) but no recorded `ttft`; their completed-record duration median/P95 are 0.671/18.454 seconds. The recorded-token requests have `completed_at` present in all 12,038 and `ttft` in 7,796 (64.76%); duration median/P95 are 20.297/62.519 seconds; known-input median/P95 are 4,222.5/22,710.45; known-output median/P95 are 347/845. Both statuses occur under the same selected minutes and have broadly similar endpoint mix (missing: 70,633 `chat_stream`, 44,086 `chat`; recorded: 7,759 `chat_stream`, 4,239 `chat`). This is direct association evidence, not a causal explanation or a GPU-work measurement.
- In the four ordinary-missingness minutes, 276 requests have both token fields missing and 6,567 have both recorded. Only two of the 276 missing-token rows have `completed_at`, none has `ttft`; all 6,567 recorded-token rows have `completed_at`, and 4,421 have `ttft`. For recorded rows, duration median/P95 are 8.333/27.215 seconds and TTFT median/P95 0.936/10.239. This differs from the high-volume missing-token pattern and shows that the selected missing records are heterogeneous; it does not classify either group as failed, rejected, cancelled, or zero-work.
- The eight ordinary-complete rows all have input/output/completion timestamps; seven have TTFT. Their input median is 8,001.5 (maximum 13,054), output median 402.5 (maximum 576), and duration median/P95 27.906/43.172 seconds. They are a tiny deliberately selected comparison set, not a baseline population.
- **Interpretation boundary:** the sample directly contradicts a claim that all extreme `it` values merely arise because token fields are absent: the extreme rows have recorded input/output values. The very large inputs combined with one-token outputs, modest recorded durations, and near-duration TTFT are compatible with several unresolved hypotheses (accounting/tokenizer estimate, request rejection/truncation after accounting, service/engine behavior, or a real atypical processing path), but establish none. The strong association of sampled missingness with absent TTFT and shorter duration during high-volume minutes, plus a different completion pattern in ordinary selected minutes, supports investigating instrumentation/state differences; it does not establish failure, success, cancellation, or physical compute consumed.
- Concise author questions based on these observations: (1) What historical event/state causes both `it` and `ot` to be null, and can it coexist with a populated `completed_at`? (2) What precisely does `completed_at` denote for streamed, rejected, disconnected, retried, and failed invocations? (3) How were `it`/`ot` sourced or estimated in the trace period, and can one invocation record 27.8M input tokens while producing one output token? (4) Does recorded `it` represent submitted, accepted, tokenized, prefill-processed, billable, or another quantity? (5) How is TTFT emitted or omitted, and why can it nearly equal total recorded duration? (6) What historical context-length and validation limits applied to this chute? (7) Are error/status/retry fields available but intentionally omitted from the public release?
- No cleaning, exclusion, imputation, clipping, or capacity calculation is adopted. The sample was intentionally selected for anomalies and missingness, does not estimate full-population proportions, and cannot resolve physical execution from telemetry alone. The prior operational lesson remains: scattered account/minute SQL filters did not demonstrate physical row-group pruning; until narrower pruning is demonstrated, transfer estimates must conservatively assume full projected column-chunk reads across potentially relevant row groups.

### Incremental related-work update (December 4, 2026)

- Consolidated the pre-existing literature review in `related_work.md` without modifying the original `reference/` documents. The Chutes paper/dataset, BurstGPT, Kingsley's _Stranded Compute_, SageServe, Snowflake, Zhu, Nasiriani et al., and the production-systems evidence in the existing project documents are **Existing**. Nodus, Cerbrec, and the OCP white paper are **New** relative to those documents.
- **Correction to positioning:** it is no longer defensible to say that no public work sizes a capacity consequence of correlated inference demand. Cerbrec's October 2026 public-trace paper aggregates BurstGPT and Azure request traces to minutes and reports a 0.32 correlation for two Azure service streams; combining those streams saves 10–11% of peak capacity against sizing each alone. It studies aggregate services and multi-site loss-of-load availability, not independently observed production accounts or a real-versus-account-re-timed counterfactual. Cite it as close, limiting prior work rather than omit it. Sources: [public-trace paper](https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity-on-public-inference-traces), [companion model](https://www.cerbrec.com/technical-white-paper/sizing-multi-site-capacity).
- **BurstGPT is Existing — new finding:** its paper/repository explicitly retain failures as rows with zero response tokens and also release files with those failures removed. This is useful as a future labelled-failure comparison design, but it does not establish the meaning of Chutes null `it`/`ot`, prove that Chutes missing-token records failed, or authorize filtering. Sources: [paper](https://arxiv.org/abs/2401.17644), [repository](https://github.com/HPMLL/BurstGPT).
- **Kingsley is Existing, not newly discovered:** verified against the primary November 23, 2026 arXiv preprint. The original review's analytical-model characterization is retained: it uses assumed tenant-correlation scenarios, including the reported eight-tenant rho=0.3 case, rather than observed account histories. Source: [arXiv:2611.31654](https://arxiv.org/abs/2611.31654).
- Nodus uses synthetic tenants and replayed traffic; the OCP white paper uses analytical/synthetic correlation cases and single-platform proxy/power measurements. Both are relevant threats to a broad pooling claim but do not measure natural cross-account alignment in production inference traffic. Sources: [Nodus](https://research.nodus-compute.ai/elastic-gpu-pool), [OCP v0.9.0](https://www.opencompute.org/wp-content/uploads/2026/12/GPU-Overprovisioning-in-AI-Infrastructure-OCP-White-Paper-v0.9.0-FINAL.pdf).
- **Open hypothesis only:** missing-token requests concentrated in busy Chutes minutes may represent unmet demand at capacity limits. The released data cannot establish that: it lacks an explicit status/failure label, and neither null tokens nor completion telemetry identifies GPU work. BurstGPT's explicit failure records are a possible future way to test related patterns in a labelled trace, but do not transfer a label to Chutes. No test, cleaning rule, exclusion, imputation, or methodology change has been adopted.

### Literature update — SemiAnalysis contract and supply commentary (December 5, 2026)

- **New source, free section only:** [Nanos, Patel, Sherman, et al., “No Red Flags: Jensen Is Back, But Things Have Changed”](https://newsletter.semianalysis.com/p/no-red-flags-jensen-is-back-but-things), published December 4, 2026 and reviewed December 5. This is industry commentary using, in part, proprietary SemiAnalysis models/deal tracking; it is not a production-demand measurement or a reproducible contract study. The original project references remain unchanged.
- The article says first-party Z.ai and MiniMax APIs may route traffic to American inference providers, and characterizes an arrangement in which providers pay a 20–30% licensing/royalty fee to host weights and “receive a base load of request traffic.” This is related evidence that commercial arrangements can divide endpoint value and idle-capacity risk between provider and model company. It does **not** establish a guaranteed load, its size, duration, or contractual risk allocation, and does not address spike reserves. It is not an approved cost-allocation input.
- Its DeepSeek revenue-per-chip comparison explicitly assumes 60% utilization—another example of an assumed rather than traffic-measured utilization input, consistent with the existing SemiAnalysis review. The article also claims that the proprietary AI Cloud & TCO Model tracks 400+ neoclouds and 900+ neolabs and has observed over $12.58B of AI-cloud business delayed or cancelled after the IFR. These are SemiAnalysis claims from proprietary tracking, not independently auditable empirical evidence in this review.
- The free section documents/discusses the BIS IFR and prospective RASA/MATCH policy changes. It does not discuss local moratoriums or establish that installed compute will rise in value. The possible inference that more constrained supply makes idle reserve GPUs more expensive to hold is ours, not the article’s result; it remains untested and is not adopted as an assumption, methodology change, or capacity calculation input.

### Direct author correspondence — token-measurement guidance (December 4, 2026)

- **Primary methodological guidance, not a published finding:** William Nixon, lead author of the Chutes workload paper, replied directly on December 4, 2026 to our three unresolved questions about abnormally large recorded input lengths, missing input/output fields, and absent cached-prefix telemetry. His exact response was: “(1) Yes, you can exclude requests with abnormally large input lengths. (2) The trace includes failed requests due to rate limiting. You can filter out requests with missing token fields. (3) Unfortunately there’s no cached prefix token during the earlier periods. However, you maybe able to estimate based on TTFT, e.g. by getting a base Prefill rate e.g. X tok/second, and infer the amount of cached tokens.” This is personal correspondence; it supplements but does not alter the released paper, dataset card, or source records.
- **What this confirms and what it does not:** Nixon supports excluding abnormally large input lengths, but gives no numerical threshold and does not explain the origin, accounting meaning, or physical-processing status of the multi-million-token records. He confirms that the trace includes failed requests due to rate limiting and supports filtering requests with missing token fields. He does **not** explicitly establish that every missing-token request was rate-limited, that all failures consumed zero GPU resources, or that rate limiting necessarily meant physical GPU-capacity exhaustion. Earlier cached-prefix telemetry is unavailable; null `ct` therefore does not establish zero caching. His TTFT suggestion is an exploratory estimation idea, not a validated cached-token estimator.
- **Connection to observed data:** the recovered aggregate has 4,618,643 fieldwise-missing `it` and `ot` values (4.465%), with missingness disproportionately concentrated in the raw busiest normalized minutes. The deliberately selected request-level extract additionally found heterogeneous duration/completion/TTFT patterns: high-volume selected missing-token rows commonly had `completed_at` but no TTFT and short durations, while ordinary selected missing-token rows usually lacked both completion and TTFT. These observations are compatible with multiple invocation states. They do not map every null-token row to rate limiting or measure its GPU work.
- **Demand-accounting boundary:** preserve three distinct quantities: (a) offered invocation demand, including all observed invocation counts; (b) recorded-token workload, defined only for requests with usable recorded token fields under a separately approved rule; and (c) unobserved computational demand potentially associated with rejected/failed requests. The correspondence supports studying (b) separately from (a), but does not quantify (c) or justify treating it as zero.

#### Proposed revised token-treatment methodology — pending approval

- **Large-input candidates and sensitivity:** use request-level `it` to evaluate predeclared, strict thresholds at 128,000 and 131,072 tokens (the two documented DeepSeek context references), plus 256,000, 1 million, and 10 million as descriptive sensitivity points. The context references justify examining the first two; none is an author-specified or automatically valid cleaning threshold. For every candidate, report excluded request count, accounts, normalized minutes, input/output-token sums, and change in capacity outputs; retain the original unfiltered results as a sensitivity baseline. Do not infer individual exceedance counts from account-minute maxima.
- **Missing `it`/`ot`:** retain all missing-token invocations in offered-demand counts and report their account/minute concentration. For a recorded-token capacity workload, a candidate rule would exclude requests lacking either required input or output measurement, consistent with the author’s guidance, while neither assigning them zero tokens nor claiming zero work. Exact joint missingness should be established from source requests for the population before applying an “either field missing” rule; the recovered aggregate has only fieldwise counts.
- **Why the recovered aggregate is insufficient for exact filtering:** it stores sums, fieldwise known/missing counts, and only the maximum valid `it`/`ot` in each account-minute. It cannot identify which request exceeded a threshold, remove only that request’s tokens while preserving other requests in the minute, establish individual-level joint completeness across the whole window, or recompute per-minute maxima/percentiles after filtering. Excluding every affected account-minute would be overbroad and is not proposed.
- **Minimum additional data if approved later:** a single request-level, selected-model extract over the locked window with `user_id`, `started_at`, `it`, `ot`, `ct`, and stable request identifiers (and, for diagnostics, `completed_at`, `ttft`, endpoint, and instance fields) is sufficient to perform exact filtering and write a new derived aggregate without altering the recovered artifact. Before authorizing any access, use existing footer/row-group maps to calculate projected column chunks; because scattered predicates did not prune the prior extraction, plan conservatively for relevant row-group reads. A local staged copy created by that one approved scan could support all threshold sensitivities without repeated remote reads.
- **Reporting without artifact modification:** preserve the recovery artifact unchanged. Publish any later filtered result as a separately named, provenance-bound derivative with the rule, threshold, source revision, retained/excluded counts and token sums, and reconciliation to the original. Report offered invocation counts and recorded-token coverage beside each result.
- **Possible TTFT cache investigation:** first obtain a model- and hardware-matched, controlled base-prefill throughput benchmark and define an estimator only after measuring/validating it against traces with known cached-prefix tokens. Queue delay, batching, scheduling, streaming semantics, network/serialization delay, tokenizer differences, input length, speculative decoding, endpoint behavior, and load-dependent service rate confound TTFT; `completed_at` and TTFT are not direct prefill measurements. Any estimate must quantify uncertainty, validate against a labelled period or controlled experiment, keep observed `ct` nulls intact, and remain a sensitivity analysis rather than a replacement for telemetry.
- No rule is adopted or executed. No remote records were accessed, no recovered artifact was modified, no cached-token value was estimated, and no GPU-capacity calculation was begun.

### Pending data-processing and extraction plan — token treatment (December 5, 2026)

- **Scope and invariants:** this is a plan only. It retains the pinned revision, selected chute, rehash round, and normalized `[1970-01-29 00:00:00, 1970-02-12 00:00:00)` window. The recovered account-minute artifact and the targeted extract remain immutable reference artifacts. Offered invocation demand remains all scoped invocations (with valid and invalid-account counts reported separately); filtered recorded-token workload is a separate derivative, never a substitute for offered demand or a claim about rejected-request compute.
- **Candidate input-length policy:** this plan supersedes the earlier preliminary threshold menu. The recommended *primary* exclusion is `it > 131072` (128 Ki tokens). It is the exact binary expression of the DeepSeek-V3 128K documented reference and is less arbitrary than `128000`. Its role is a conservative recorded-input plausibility screen, not a proven historical Chutes limit. Report four co-equal sensitivities: unfiltered reference; `it <= 128000` (nominal 128K documentation); `it <= 131072` (primary); `it <= 163840` (the V3-0324 config's `max_position_embeddings`); and `it <= 256000` (diagnostic leniency check, not a documented model limit). The first three documented numbers are total-context references, not necessarily a maximum permitted input length—output tokens and serving configuration matter—so none proves that every retained request was feasible or every excluded request invalid. The previously reported 1M/10M levels remain descriptive diagnostics, not proposed analysis thresholds.
- **Exact request predicates:** first scope source rows by exact chute ID, `rehash_round = 1`, and the approved half-open `started_at` interval. Count every scoped row in offered demand. For every filtered recorded-token scenario, require a valid account (`user_id IS NOT NULL` and `trim(user_id) <> ''`); `it` and `ot` must each be non-null, finite, non-negative, and integer-valued; then apply either no input cap or `it <= T` for the stated threshold. Do not require non-null `ct`, `completed_at`, or `ttft`; do not infer success from any of them. Invalid accounts, invalid/missing input/output measurements, and over-threshold inputs are excluded only from that scenario's recorded-token workload, each with mutually intelligible reason counts (overlap tables where reasons coexist), while remaining in offered-demand diagnostics.
- **Minimum exact source data:** for all threshold and token-validity scenarios, request-level `user_id`, `started_at`, `it`, and `ot` plus the fixed filter fields are necessary; `invocation_id` is needed for stable exclusion accounting/deduplication. `ct` is retained as observed (currently null) for provenance but is not an inclusion condition. To retain the option of a later no-rescan TTFT investigation, the same extraction would also preserve `completed_at`, `ttft`, `function_name`, and `instance_id`. Thus the recommended all-purpose request-level projection is the existing 12-field trace schema: `invocation_id`, `function_name`, `chute_id`, `user_id`, `rehash_round`, `instance_id`, `started_at`, `completed_at`, `it`, `ot`, `ct`, `ttft`.
- **Measured transfer basis:** the previous 7-column selected-model scan had 1,185,571,209 compressed projected bytes (1.104 GiB), a 1.414 GiB planning estimate (1.518 GB), and a 1.75 GiB warning threshold (1.879 GB). The later 12-field targeted extraction, though logically narrow, read all 148 relevant row groups and logged 2,411,781,234 response-header bytes: 2.412 GB / 2.246 GiB. Therefore no alternative below assumes scattered account/minute predicates produce physical pruning. “Planning” estimates below are expected range-response headers; “conservative upper bound” adds a 12% operational-overhead allowance to the observed relevant projection and is a review estimate, not a hard cap or a socket-byte measurement.

| Alternative | Remote read and estimated transfer | Local data / compute | Reproducibility and limitations |
| --- | --- | --- | --- |
| A. Extract only correction records | Scan the seven needed filter/accounting columns across all 148 relevant row groups, then retain only rows with invalid/missing `it` or `ot`, invalid account, or `it > 128000` (the union supports every candidate cap). Expected 1.518 GB / 1.414 GiB; conservative 1.879 GB / 1.75 GiB. Below 2.5 GB. | The extract must include 4,618,643 input-missing rows plus all other exclusion reasons; at most 898,603 requests occur in account-minutes flagged above 128K, but that is only an upper bound on over-threshold rows. Invalid-account overlap/count is not known from the recovered aggregate. Compact retained Parquet is likely materially smaller than the full source relation, but its size is unknown until read. Compute conditional deltas and source audit in the same scan. | Lowest anticipated remote/local cost. Can exactly subtract retained exclusion rows and compute predeclared threshold deltas, but does not retain ordinary request-level TTFT/timing data. It weakens future exploratory analysis and cannot regenerate arbitrary new request-level diagnostics without another scan. Independent source-to-derived aggregate conservation can be restored for every reported scenario if the one scan emits source totals and per-minute deltas, but not for unretained fields/questions. |
| B. Produce all filtered account-minute aggregates directly | Same seven-column physical scan as A: expected 1.518 GB / 1.414 GiB; conservative 1.879 GB / 1.75 GiB. Below 2.5 GB. | Compute conditional aggregates for unfiltered plus four caps in one staged query. Five full sparse aggregate variants could require several GiB of retained output and substantial temporary disk; storing an unfiltered aggregate plus compact threshold-specific deltas reduces that cost. | Exact and reproducible for the predeclared scenarios, and can restore independent source-to-aggregate conservation if source totals/audits are emitted in the same run. It cannot support a later request-level TTFT/cache investigation or a new threshold without another scan; filtering logic is less auditable at the request level. |
| C. Preserve a compact, full selected-model request-level extract **(recommended)** | Read the 12 fields above across all 148 relevant row groups and preserve the scoped selected-model rows locally. The observed comparable extraction was 2.412 GB / 2.246 GiB; plan 2.50 GB / 2.33 GiB; conservative 2.70 GB / 2.51 GiB. **The conservative estimate exceeds the 2.5 GB review threshold**, although the observed comparable header sum is below it. | A 103,445,671-row, 12-field ZSTD Parquet extract is provisionally expected to require roughly 2.5–4 GiB, plus staged-query temporary space. The prior seven-column run used 4.50 GB temporary disk; reserve 10–15 GB for this wider projection and derivatives pending a local preflight. All thresholds, aggregates, audits, and potential TTFT samples can then be computed locally without another trace read. | Highest planned transfer/storage, but best provenance and future flexibility. It preserves exact request-level inclusion/exclusion reasons, allows independently recomputed source-to-derived token conservation for every later candidate scenario, and retains TTFT/timing fields without claiming a cache estimate. It still cannot establish physical GPU work, historical context enforcement, or cache tokens; any TTFT estimator needs separate validation. |

- **Recommendation:** approve Alternative C only if its conservative 2.70 GB / 2.51 GiB review estimate is acceptable after a local-only runner/preflight plan. Its one wider read avoids a predictable second scan for TTFT/timing research and permits exact, auditable filtered derivatives and conservation checks. If transfer restraint takes priority, Alternative B is the defensible fallback: generate the unfiltered and all five predeclared scenario outputs, source totals, exclusion-overlap tables, and conservation report in one seven-column scan; it is below the 2.5 GB review threshold but intentionally forgoes later TTFT work without another scan. Alternative A is lowest-transfer but least durable and is not recommended unless storage is constrained.
- **Independent conservation:** the recovered aggregate alone cannot restore raw source-to-aggregate conservation. Either B or C can restore it prospectively for the new derived outputs by calculating source-level valid-token totals and aggregate-level totals from the same staged request relation, with the existing floating-point tolerance and explicit invalid-account/exclusion accounting. C additionally permits later independent local recomputation from the preserved source extract. This does not retrospectively validate the deadlocked original Step 2b run.
- **Execution safeguards if later approved:** use the established child-process runner, one DuckDB thread, 2 GB memory limit, 30 GB temporary-disk limit, 30-minute parent timeout, HTTP logging/profiling captured before later SQL, and no automatic retry. Measure response-header totals separately from DuckDB profiling and local file sizes. Set a review/report warning at 2.5 GB (2.33 GiB) and stop/report at the predeclared conservative 2.70 GB (2.51 GiB) unless a later approval chooses a different action. This plan authorizes nothing and does not implement cache estimation.

### Full request-level source extract — local implementation and preflight (December 5, 2026)

- Approved for a future single remote execution, but **not executed in this step**: `plans/step_2_full_request_extract_plan.json` locks the existing repository revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, selected chute `154ad01c-a431-5744-83c8-651215124360`, round 1, normalized `[1970-01-29 00:00:00, 1970-02-12 00:00:00)`, and shards `train-00001-of-00045` and `train-00002-of-00045`. It projects exactly `invocation_id`, `function_name`, `chute_id`, `user_id`, `rehash_round`, `instance_id`, `started_at`, `completed_at`, `it`, `ot`, `ct`, and `ttft`; it applies only the locked source scope and preserves every returned value without filtering, clipping, imputation, or transformation.
- Added `scripts/run_step_2_full_request_extract.py`, reusing the validated child-process supervision, one-thread/2 GB DuckDB/30 GB temporary-disk limits, HTTP logging, profile-before-later-SQL capture, no-overwrite outputs, checksum, and failure-preservation behavior. It writes directly to ZSTD Parquet rather than materializing a full temporary request table, then fully reads the artifact for schema, count, distinct-valid-account, scope, null-count, and checksum validation. On a later real run it will also confirm that each row of the preserved targeted extract occurs in the new local source extract. A 2.70 GB / 2.51 GiB threshold is only observable through accumulated HTTP response headers after requests complete; DuckDB/httpfs does not expose a reliable in-flight hard network-byte cutoff, so it is a warning/report threshold, not an enforced cap.
- **Synthetic-only preflight:** the runner wrote five scoped synthetic requests to a temporary directory, preserved all twelve fields in the locked order, retained one null `it`, one null `ot`, and five null `ct` values, wrote/read a synthetic provenance manifest and profile, rechecked the artifact and plan SHA-256 values, and deleted the temporary directory. HTTP logs were available and empty. The child returned a deliberately 16 MiB diagnostic payload without deadlock or timeout. The end-to-end pytest coverage for this runner plus the existing suite passed: 11 tests in 0.85 seconds. No remote trace URL, footer, metadata, or request record was accessed.
- **Artifact and resource estimates:** the prior 12-field selected-window extraction logged 2.412 GB / 2.246 GiB of response-header bytes; the planned final ZSTD source artifact is therefore estimated at 2.5–4.0 GB (2.33–3.73 GiB). The low end is aligned with the measured comparable 12-field transfer, while the high end is a conservative allowance for a differently distributed full output; the 1.54 MB targeted extract and 582.69 MB recovered aggregate have materially different row populations/schemas and are not direct size predictors. Direct `COPY` avoids the prior full staging table, but the temporary root must hold the artifact plus validation/scratch space: estimate 4–10 GiB peak and reserve 15 GiB. Future local filtered derivatives are not generated now; five full sparse aggregate variants bounded by the recovered aggregate's 582.69 MB size would need about 2.91 GB / 2.71 GiB plus manifests, while an unfiltered baseline plus compact cap-specific deltas should be smaller but cannot be sized exactly before source extraction.
- **Current local capacity check:** `df` reported 224,206,064 KiB free (about 229.6 GB / 213.8 GiB), sufficient for the 15 GiB temporary reservation, projected 4 GiB source artifact, and conservative 3 GiB later aggregate derivatives. The laptop has 16 GiB physical RAM. `memory_pressure` reported 37% free but substantial historic swap activity; use the existing 2 GB DuckDB cap, one thread, and child RSS monitoring. Based on the prior 12-field targeted extraction's 791,969,792-byte peak child RSS and the previous aggregation profile's roughly 2.006 GB peak buffer memory, expect roughly 1–2 GB process memory and treat the cap/observed peak as the controlling limit rather than a guarantee of system-wide availability.
- Integrity recheck before this preflight: recovered account-minute SHA-256 remains `298d95796c77df32617e0a536f2b34de7638a99c7741504bed6c1ef10ed52169`; targeted extract SHA-256 remains `89a5d6e6b1ea03898c1dd3aee698f98e07a3fa6392b83f1f1fe27d1e00d13226`. The new planned Parquet, manifest, profile, recovery directory, and pre-existing empirical artifacts are all covered by `.gitignore`; `git check-ignore` confirmed that coverage. The mandatory approval gate remains open: no remote extraction may start until separate approval.

### Full request-level source extract — recovered local validation (December 5, 2026)

- The single authorized remote child completed the source Parquet write and profile before its parent exited without producing the original manifest or final payload. No temporary child result, HTTP log, parent resource measurement, error message, or original exit-code report remained recoverable; the temporary run directory was empty. The exact parent-side failure cause is therefore unknown and is not inferred. No remote retry occurred.
- Preserved artifact checksums were reverified before and after recovery validation: source extract `332c3f3c23ce4198ea9680bcc34776e9fdb6a0acc7b43eb0e0ab85608dae0243` (1,686,736,340 bytes; 837 row groups), source profile `2c64fa73fc069c9dd191de28512c613772acdff34a40e90274154b26a3764073`, recovered account-minute artifact `298d95796c77df32617e0a536f2b34de7638a99c7741504bed6c1ef10ed52169`, and targeted extract `89a5d6e6b1ea03898c1dd3aee698f98e07a3fa6392b83f1f1fe27d1e00d13226`. No preserved empirical artifact was modified.
- A sequential PyArrow value-level read of all 837 source Parquet row groups and all 12 fields succeeded for exactly 103,445,671 rows. The schema is the locked source schema: `invocation_id` int64; `function_name`, `chute_id`, `user_id`, and `instance_id` strings; `rehash_round` int32; `started_at`/`completed_at` timestamp[us]; and `it`, `ot`, `ct`, `ttft` float32. Local DuckDB checks found 64,007 distinct valid accounts, zero null/blank accounts, zero wrong-chute/round/out-of-window rows, zero duplicate `invocation_id` values, minimum `started_at` `1970-01-29 00:00:00.021517`, and maximum `1970-02-11 23:59:59.995107`. The bounds are strictly inside the approved half-open window.
- Exact request-level joint missingness is now established for the full pilot source: 4,618,643 requests have both `it` and `ot` null; zero have only input or only output null; 98,827,028 have both fields present. `ct` is null in all 103,445,671 requests. Nulls remain preserved, not converted to zero. The saved fields therefore support exact joint-missingness measurement and all approved request-level filtering sensitivities; no filtered derivative was generated.
- The prior targeted extract was compared locally by all 134,011 invocation IDs and every shared source field using null-safe equality. It has zero missing IDs and zero differing rows. This confirms the targeted artifact is an exact subset of the recovered full source artifact.
- For integrity verification only, the existing unfiltered aggregation methodology was rerun locally from the full source artifact with one DuckDB thread, a 2 GB DuckDB setting, and Git-excluded scratch storage. It yielded 103,445,671 requests, 64,007 accounts, and 51,224,265 account-minute rows. A partitioned, null-safe comparison of every account-minute key and all 24 request-count/token-sum/validity/max columns found zero missing rows in either direction and zero differing values across 51,224,265 joined rows. The rebuilt Parquet is byte-identical to the recovered aggregate (same 582,690,307-byte size and SHA-256 `298d…52169`). This independently restores source-to-aggregate conservation/identity for the original, unfiltered methodology; it does not adopt a token-treatment rule.
- Local validation required 493.507 seconds total; the aggregation rebuild took 240.204 seconds. Process monitoring recorded 2,464,317,440-byte peak RSS (showing that DuckDB's 2 GB setting did not cap total process RSS) and 23,829,996,609-byte peak temporary storage, within the 30 GB configured scratch limit. The rebuild stage profile reports 103,445,671 local source rows and all 837 row groups scanned, 812,711,092 DuckDB bytes scanned, 1,331,859,683 bytes read, 1,999,996,806-byte peak buffer memory, and 4,549,443,584-byte peak DuckDB temporary directory; those profiling figures cover its staged source read, not every later validation comparison.
- The preserved original remote profile establishes a 213.308-second `COPY` query with all locked URLs/predicates/12 projections, 103,445,671 rows, and 148 of 272 source row groups scanned. It reports 2,412,858,177 DuckDB bytes scanned, 2,409,929,842 engine bytes read in 1,332 operations, 1,686,736,340 bytes written, 114.405 CPU seconds, 97.631 blocked-thread seconds, and 1,999,996,246-byte peak buffer memory. These are DuckDB profiling measurements, **not** actual socket transfer. No original HTTP log or response-header sum survived, so actual network transfer cannot be reconstructed.
- A Git-excluded [recovered-run manifest](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_2_deepseek_v3_0324_request_level_source_recovered_run.json) (SHA-256 `1cdb86dee99d070ef9d02b8ec40ac81d0a3f9d0be767c87f277fa7eed304acc3`) binds the artifact to the locked plan and records verified local results plus unavailable original diagnostics. The source artifact is now a complete, reproducible local input for later approved work; its provenance limitation is the absent original parent-side execution manifest/HTTP diagnostics, not a source-data completeness discrepancy.

## Step 2: local request-level token-filtering sensitivity derivatives (December 5, 2026)

- The approved immutable request-level source was rechecked before processing: SHA-256 `332c3f3c23ce4198ea9680bcc34776e9fdb6a0acc7b43eb0e0ab85608dae0243`.  No remote trace access occurred.  The local plan is [step_2_token_filtering_plan.json](/Users/yuanxinma/Documents/chutes-capacity-research/plans/step_2_token_filtering_plan.json), and the Git-excluded run manifest is [step_2_deepseek_v3_0324_filtered_token_scenarios_run.json](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_2_deepseek_v3_0324_filtered_token_scenarios_run.json).
- Implementation stages one seven-field local projection of the immutable source, then aggregates the five scenarios sequentially from that stage. This scans the immutable source once without creating a five-times-expanded scenario relation. It attributes included recorded tokens to `date_trunc('minute', started_at)` only; this remains an arriving-work proxy.
- Inclusion is request-level: nonblank account and both `it` and `ot` non-null, finite, non-negative, and integer-valued, plus the scenario-specific `it` cap. `ct`, `ttft`, and `completed_at` are not filters. Thus valid requests in a mixed account-minute remain retained. No values were clipped, rounded, imputed, or altered. A separate offered-demand derivative retains all valid-account invocations, including excluded/missing-token requests.
- Exact full-population joint missingness supersedes the earlier aggregate-only uncertainty: `4,618,643` requests (4.465%) have both `it` and `ot` null; zero have exactly one null. The source has no invalid accounts and no observed non-finite, negative, or fractional `it`/`ot` values. `ct` is null for all `103,445,671` requests and remains null in every derived account-minute sum; it is not treated as zero caching. The earlier bounds analysis is retained as a historically accurate description of what the pre-extract aggregate could establish.

| Scenario | Included requests | Cap exclusions | Included input tokens | Included output tokens | Accounts | Account-minutes |
|---|---:|---:|---:|---:|---:|---:|
| `it <= 128000` | 98,752,613 | 74,415 | 729,879,815,121 | 40,475,516,967 | 63,883 | 50,002,682 |
| Primary `it <= 131072` | 98,760,905 | 66,123 | 730,946,724,549 | 40,476,160,011 | 63,883 | 50,003,370 |
| `it <= 163840` | 98,774,063 | 52,965 | 732,888,191,750 | 40,479,106,589 | 63,883 | 50,007,067 |
| `it <= 256000` | 98,819,968 | 7,060 | 742,785,447,486 | 40,479,193,480 | 63,884 | 50,012,731 |
| No cap | 98,827,028 | 0 | 745,252,581,758 | 40,479,237,123 | 63,884 | 50,013,343 |

- Each scenario's total exclusions reconcile exactly into the same `4,618,643` jointly-missing rows plus its stated cap exclusions; no other validity category occurred. Source-to-derived included request counts, accounts, input totals, and output totals reconcile within `max(1e-9, abs(total)*1e-12)`. All scenarios contain requests in 20,153 of 20,160 normalized minutes; the seven empty minutes were included with zero workload when ranking all minutes.
- Threshold sensitivity is material for recorded input demand and input peaks. Primary retains 98.827% of offered invocations and 98.08% of no-cap recorded input tokens. Its input peak is 55,846,450 at normalized `1970-02-08 13:49`; the no-cap input peak is 70,483,692 at `1970-02-07 22:01`. The primary versus no-cap input top-1%-minute sets overlap in 167 of 202 minutes; their request-count and output-token peaks remain aligned (the output peak is `1970-02-09 10:00`). These are descriptive sensitivity results, not a capacity conclusion or a reason to change the predeclared primary threshold.
- Exclusions are distributed across 54,479--54,531 accounts and 20,150 minutes (depending on cap); they are not limited to a handful of rows. Under the primary scenario, the largest excluded-request contributor is account `u1_0062728` (525,333 exclusions), and the largest excluded minute is normalized `1970-02-06 13:39` (15,815 exclusions). This is descriptive only and must not be interpreted as a failure, account-quality, or synchronization label.
- Resource use: 204 GiB was available before the run; the plan conservatively reserved 30 GiB using the earlier 23.83 GB validation peak. Actual child peak RSS was 2,289,106,944 bytes (2.13 GiB), scratch peak was 13,848,772,608 bytes (12.90 GiB), and elapsed wall time was 881.34 seconds. The parent 3,600-second timeout did not fire. Each five scenario derivative is 535.3--535.5 MB, and the offered-demand derivative is 178 MB. Checksums and schemas are recorded in the run manifest; empirical artifacts remain Git-excluded.

## Context-limit evidence and 131,073--163,840 diagnostic (December 5, 2026)

- Verified historical context evidence is summarized in [related_work.md](/Users/yuanxinma/Documents/chutes-capacity-research/related_work.md). DeepSeek’s March 25, 2025 V3-0324 release states 128K context for open weights (and 64K for its web/App/API offering); the official checkpoint config sets `max_position_embeddings` to 163,840. The apparent Chutes/LiteLLM 163,840 report is configuration-confounded: its reporter manually populated all three LiteLLM token limits with OpenRouter-derived 163,840 values, and the issue was fixed by reducing `max_tokens`. A Chutes guide also shows context can be configured per deployment. Therefore the actual historical Chutes limit remains unverified.
- This local-only diagnostic reused the completed derivative manifest and queried the immutable local source only for fields unavailable in the aggregates. It did not rerun or replace any filtering derivative. The focus band is valid-account, valid-token requests with `131072 < it <= 163840`: 13,158 requests (0.01331% of 98,827,028 valid recorded-token requests), 1,941,467,201 input tokens (0.2605% of valid recorded input), and 2,946,578 output tokens (0.00728% of valid recorded output). These are exactly the validated 163,840-minus-131,072 differences.
- In that focus band, all requests have `completed_at`; none has negative duration. TTFT is missing for 1,876 (14.26%). Approximate p50/p90/p99/p99.9 are: output tokens `1/550/3,951/5,529`; known TTFT seconds `1.60/82.93/124.74/197.07`; and duration seconds `1.73/109.20/240.82/357.11`. These fields remain telemetry, not success or physical-work labels. Adjacent bands differ sharply: 128,001--131,072 has 8,292 requests and 1.067B input tokens, while 163,841--256,000 has 45,905 requests and 9.897B input tokens but p50 output of one token.
- Focus-band input is concentrated: the top three accounts contribute 63.14% (accounts `u1_0115119`, `u1_0072777`, and `u1_0062728`); the top ten contribute 86.84%. Its largest minute is normalized `1970-01-30 22:07` with 4,250,259 input tokens (0.219% of focus-band input). This describes the retained source only and does not diagnose account behavior.
- *(Step 3d note: these p99 values are DuckDB `approx_quantile` estimates over the 20,153 observed minutes; the exact approved order statistics are 50,806,817 and 50,909,228. See Step 3d.)* Existing derivatives show that moving from 131,072 to 163,840 raises approximate p99 minute input demand from 50,753,913 to 50,905,700 (+151,787; 0.30%) and the maximum from 55,846,450 to 55,962,580 (+116,130; 0.21%). The input busiest-1% sets overlap in 193 of 202 minutes. The 163,840 peak is `1970-02-08 13:21`; it includes 154,716 focus-band tokens, while the 131,072 peak at `1970-02-08 13:49` contains no focus-band tokens. Output p99 and peak change only trivially; request-count p99 is unchanged. Thus the 13,158-request band is locally meaningful but does not drive the largest no-cap sensitivity.
- The no-cap and primary input maxima occur at different minutes. At no-cap peak `1970-02-07 22:01`, total input is 70,483,692 versus 41,791,047 under the primary rule: a 28,692,645-token reduction, almost entirely a single excluded request from `u1_0102722` (27,790,548; 96.86% of that minute’s excluded input). At the primary peak `1970-02-08 13:49`, no-cap input is 57,567,472 versus 55,846,450: 1,721,022 excluded tokens, led by `u1_0115119` (1,074,587) and `u1_0072777` (646,435). The often-quoted 14,637,242 difference between the two *scenario maxima* is therefore not an account-level subtraction at one shared timestamp; it is the difference between maxima at different minutes. It cannot be attributed to accounts without that distinction.
- Recommendation: retain 131,072 as the provisional primary threshold. It is directly supported by DeepSeek’s official open-weight statement, was predeclared before outcome review, and its interpretation remains conservative. Retain 163,840 as a mandatory sensitivity case because the official config states that value and the local differences are nonzero. Neither threshold is confirmed as the historical Chutes limit, and no scenario should be selected because it produces a preferred peak or later capacity result.
- Add to the outstanding consolidated questions for William Nixon: what `max_model_len`/context policy and engine setting applied historically to chute `154ad01c-a431-5744-83c8-651215124360`, whether the public `it` field was measured before or after any context validation/truncation, and whether model deployment revisions changed that setting during the selected period. Do not contact him or draft a separate message yet.

## Proposed account-level demand re-timing counterfactual (December 5, 2026; pending approval)

- **Scope and status:** This is a design proposal only. It used bounded, read-only DuckDB summaries of the existing Git-excluded primary (`it <= 131072`) account-minute derivative; it did not read the request-level source, access remote data, write a script, create an empirical artifact, or change a filtering rule. The locked normalized 14-day window has `M = 20,160` minutes, 20,153 with included recorded-token workload and seven zero-workload minutes. Arrival-minute token totals remain a recorded-workload proxy, not observed GPU execution.

### Calendar phase and seven-day diagnostics

- The fourteen normalized daily totals show a substantial upward trend rather than two similar weeks: requests increase from 5.07--6.70M on normalized days 0--6 to 6.78--9.28M on days 7--13; daily input rises from 40.0--50.0B to 49.1--66.2B; output rises from 1.84--2.87B to 2.91--3.72B. Across the seven matched day-pairs separated by seven normalized days, Pearson correlations are 0.157 (requests), 0.688 (input), and 0.317 (output); mean absolute pairwise changes are 37.3%, 24.8%, and 49.6%, respectively. These are descriptive correlations from only seven pairs, not tests of periodicity.
- Within-day profiles are similarly unstable. Correlating each first-week day’s 1,440-minute profile with its normalized-day-plus-seven counterpart gives input correlations from -0.214 to 0.839 (request: -0.377 to 0.688; output: -0.175 to 0.491). Thus the data contain some time-of-day structure, but two observations per normalized weekly phase cannot establish a stable weekly pattern. Neither result identifies real weekdays/weekends, which remain unrecoverable from the normalized timestamps.
- **Implication:** do not use a weekday/weekend label or claim that a shift preserves actual calendar effects. A whole-day re-timing can preserve each account’s time-of-day positions while changing its alignment to the observed normalized-day phase; it cannot separate an unexpected coincidence effect from common calendar phase, trend, or other nonstationarity.

### Boundary diagnostic

- A conservative, observable *potential boundary-affected account-day pair* has included activity from the same account in both the last hour before a boundary and the first hour after it on consecutive normalized dates. This does **not** observe a single request or GPU execution crossing the boundary. At normalized midnight, 92,861 of 406,346 candidate adjacent account-day pairs meet that definition. Their two-hour traffic is 6,697,071 requests (6.78% of all primary recorded-token requests) and 47.874B input tokens (6.55% of the total). The stricter adjacent-minute proxy—activity in both 23:59 and 00:00—occurs in 16,900 account-boundary pairs and contains 91,247 requests / 568.9M input tokens (0.092% / 0.078%).
- Aggregate input is quietest in normalized hour 06 (28.070B across the window). If a permutation boundary were placed at 06:00, the analogous 05:00--06:00 same-account pair contains 54,286 active pairs, 4,669,344 requests (4.73%), and 31.301B input tokens (4.28%): 30.3% fewer requests and 34.6% fewer input tokens than the midnight proxy. This is a data-selected quiet hour, so it is appropriate only as a predeclared boundary sensitivity, not a favorable primary choice. A full-series circular rotation has one wraparound seam per account rather than fourteen independently permuted day seams; therefore boundary choice is immaterial to the preferred rotation except for the chosen series origin.

### Candidate transformations and recommended counterfactual

| Method | Preserves | Disrupts / limitation |
|---|---|---|
| Independent full-14-day circular rotations by whole-day offsets `K_a ~ Uniform{0,...,13}` | Each account’s input/output/request totals; all within-day profiles; consecutive multi-day patterns and bursts except its one circular seam; account identity | Cross-account day alignment; normalized weekly phase and the observed trend are displaced. The `K_a=0` draw is deliberately retained as part of the uniform design. |
| Whole-week rotations `K_a ~ Uniform{0,7}` | Above, plus normalized weekly phase | Only two possible offsets; half of accounts are unshifted. A 14-day series offers only 0 and 7-day offsets, so it has too little randomization for the primary design. |
| Independently permute each account’s fourteen daily blocks without replacement | Per-account totals and every daily within-block profile; no day is duplicated or omitted | Cross-midnight bursts, temporal autocorrelation, multi-day trends, and activity periods; creates up to fourteen artificial seams per account. This is not equivalent to sampling destination days with replacement, which would duplicate/omit blocks. |
| Weekly-phase-preserving day-block variant: independently swap or retain each account’s two blocks at each of seven normalized phases | Per-account daily blocks and normalized phase | Only two blocks per phase; breaks adjacency/trends at many seams and still has limited support. Use only as a sensitivity if the contrast with the primary is desired. |
| Minute-level full-series rotations `K_a ~ Uniform{0,...,20159}` | Each account’s full temporal sequence, totals, and one circular seam | Shared time-of-day as well as shared normalized-day alignment; sensitivity only. |

- **Recommended primary (pending approval):** independently circularly rotate each eligible account’s complete 20,160-minute vector by a uniform whole-day offset `K_a` in `{0, 1, ..., 13}` days. Move that account-minute’s request count, input tokens, and output tokens together; never independently randomize token types. The real-minus-whole-day-shifted contrast describes aggregate alignment beyond the preserved account-specific time-of-day profiles, conditional on the observed two-week trend and normalized-day phase. It is not a causal estimate of only “surprise bursts.”
- **Required sensitivities (pending approval):** (1) a weekly-phase-preserving, same-phase two-week block-swap design to show the consequence of retaining normalized seven-day phase despite its limited randomization; (2) an unrestricted fourteen-day block permutation without replacement at normalized midnight, with the predeclared quiet 06:00 boundary as its boundary-fragmentation sensitivity; and (3) the full-series minute-offset design above. The minute-offset contrast is interpreted only descriptively: real minus whole-day-shifted reflects alignment beyond preserved time-of-day patterns (with weekly/trend confounding); whole-day-shifted minus minute-shifted is the incremental effect of disrupting time-of-day alignment; real minus minute-shifted combines both. None is a definitive decomposition.

### Outcomes, concentration experiment, and Monte Carlo design

- Use the primary derivative first and report input and output separately. For real data and every draw, form all 20,160 aggregate minute values (including seven zeros), then report the entire empirical distribution as appropriate plus the inverse-empirical-CDF p99 and maximum. With ascending values `x_(1) <= ... <= x_(20160)`, define p99 as `x_(ceil(0.99 * 20160)) = x_(19959)`. This is also the minimal value for which strictly fewer than 1% of minutes exceed capacity: `#{x > x_(19959)} <= 201`. When listing the 202 busiest minutes, rank demand descending and normalized `minute_start` ascending to break ties; this reporting rule does not alter the exceedance count, which is value-based.
- For each outcome, retain the fixed real value and summarize the 100 shifted values by mean, standard deviation, 2.5th/50th/97.5th empirical percentiles, and the paired real-minus-shifted absolute and `100 * (real - shifted) / shifted` differences (undefined, not forced to zero, if a shifted denominator is zero). These describe randomization variability, not statistical uncertainty about future production traffic.
- Define the fixed large-account set once from the real primary derivative: rank accounts by total primary input tokens descending, then `user_id` ascending; use the top ten. Request-count and output-token rankings are additional sensitivities, not alternative post-hoc selections. Run matched draws for (a) all eligible accounts shifted and (b) those ten accounts held at original timestamps while every other account uses the same offsets/permutations from the paired all-account draw. This shows how much the selected accounts’ original timing contributes to the contrast, but does not remove their workload, isolate their interactions with small accounts, or establish the largest account’s share of filtered tokens from its earlier share of requests.
- Use 100 draws per approved scenario. Derive each account’s pseudorandom transformation deterministically from a master seed, scenario identifier, draw number, and stable `user_id`, so processing order cannot change results. Reuse the same account-level random variates across paired scenarios where their support permits. Before expanding, inspect cumulative estimates at 25, 50, 75, and 100 draws. Predefine convergence as: from 75 to 100 draws, the absolute change in the Monte Carlo mean p99 and maximum is each at most 1% of its 100-draw mean **and** the corresponding standard errors (`s/sqrt(n)`) change by at most 10%; otherwise add batches of 100 until both conditions hold or report nonconvergence. This diagnoses Monte Carlo precision only.
- Planning resource envelope: the primary sparse derivative is 535.5 MB on disk / 50.0M account-minutes. Do not write 100 shifted sparse derivatives. A later implementation should stream or externally partition account-minute rows by account, accumulate only one 20,160-minute input vector, one output vector, and one request-count vector per draw (about 0.46 MiB for three 64-bit vectors), save compact per-draw outcomes/seed records (well below 100 MB), and discard the shifted vector after checks. Account grouping/external sorting can nevertheless require multi-GB spill; reserve at least the observed 12.90-GB filtering scratch peak, preferably the existing 30-GB temporary limit, with one thread and the existing 2-GB DuckDB setting. A naïve 100-pass rescan would read about 53.6 GB of compressed derivative bytes per scenario and is avoidable only if a local account-partitioned staging representation is built and retained temporarily. Peak process RSS remains an observed metric, not guaranteed by DuckDB’s setting.

### Hand-checkable toy example and later tests

For an analogous two-day, ten-minute series (five minutes/day), let each entry be `(requests, input, output)` and let zero denote `(0,0,0)`:

| Account | Original minutes 0--9 | Transformation | Shifted nonzero positions |
|---|---|---|---|
| A | m0 `(1,10,1)`, m1 `(1,20,2)` | whole-day rotate +5 | m5 `(1,10,1)`, m6 `(1,20,2)` |
| B | m5 `(2,7,4)`, m6 `(1,3,1)` | whole-day rotate 0 | m5 `(2,7,4)`, m6 `(1,3,1)` |
| C | m3 `(1,5,0)` | whole-day rotate +5 | m8 `(1,5,0)` |

The original aggregate input vector is `[10,20,0,5,0,7,3,0,0,0]`; the shifted vector is `[0,0,0,0,0,17,23,0,5,0]`. Its output vector is `[0,0,0,0,0,5,3,0,0,0]` and request vector is `[0,0,0,0,0,3,2,0,1,0]`. Totals remain input 45, output 8, requests 6 for every account and globally; account identity, zero minutes, and the two-minute A burst move together. The toy is analogous rather than literal: a production whole-day rotation uses 1,440-minute blocks and a 20,160-minute circle.

- Later synthetic tests must verify: global and per-account input/output/request conservation; unchanged account IDs and window length; exact handling of all-zero minutes; no lost/duplicated rows; movement of the three quantities together; rotation/permutation support and deterministic seeds; only the intended circular seam for rotations; no duplicate/omitted daily block for permutations; and unchanged workloads/positions for the fixed top-ten accounts. A real-data run must additionally recheck source-derivative provenance and retain draw-level seeds and outcomes. All proposed choices in this section remain pending approval; no shifted workload, cache estimate, throughput calibration, or GPU-capacity calculation has been made.

## Step 3a: approved circular-rotation implementation and five-draw local pilot (December 6, 2026)

- **Revised sequencing:** the initial empirical result will use only four approved experiments on the immutable primary `it <= 131072` derivative: (A) full-window whole-day circular rotation; (B) the same draws with the fixed, real-primary top ten input-token accounts held at their original timestamps; (C) coupled random-minute rotations, formed by the whole-day offset plus an independent 0--1,439-minute component; and (D) independent whole-day rotations inside each 10,080-minute half, with no movement between halves. Weekly-phase-only 0/7-day rotations, fourteen-day block permutations, and their midnight/06:00 boundary comparison remain documented **deferred robustness experiments**, not rejected methods and not implemented here.
- **Implementation:** [dataset_catalog.py](/Users/yuanxinma/Documents/chutes-capacity-research/src/dataset_catalog.py) now uses a sparse derivative scan joined to a 63,883-row account-offset table. For each draw/experiment it creates only a dense aggregate minute vector, including zero-workload minutes; it does not construct an account-by-minute matrix or persist shifted account-minute rows. Input tokens, output tokens, and request counts are mapped by the same account-minute offset. The per-draw offset hierarchy is deterministic: accounts sorted by `user_id`; Python `random.Random` (Mersenne Twister) receives SHA-256-derived named-stream seeds from a fixed master seed, draw index, and offset family. Whole-day offsets are uniform on 0--13 inclusive; the top-ten-fixed run reuses them for all other accounts; minute shifts add an independently uniform 0--1,439 component; the two within-week halves use independently uniform 0--6-day components.
- **Preflight:** the primary derivative SHA-256 rechecked as `5fe7a63403b901ad87329483390bda627212abedfc08691b7d3e323d0e746e91`. Its exact summary is 63,883 accounts, 50,003,370 sparse account-minutes, 98,760,905 included requests, 730,946,724,549 input tokens, and 40,476,160,011 output tokens. The laptop had 16 GiB RAM and 200 GiB free disk; all pilot outputs match existing Git-exclusion rules. DuckDB was configured for one thread, 2 GB memory, 30 GB temporary-disk limit, and a parent one-hour timeout. No remote or request-level-source access occurred.
- **Synthetic validation:** all 15 local tests passed. The additions cover the approved three-account/ten-minute hand-checkable rotation (including zero and wraparound), coupled minute shifts, top-fixed reuse of whole-day offsets, within-half nonmovement, token/request joint movement, global and per-half conservation, deterministic identical-seed output, all-zero minute filling, p99 order statistics with ties (`x_(19959)` full / `x_(9980)` half), deterministic busiest-minute tie order, and integer-valued token totals below the IEEE-754 exact-integer bound. Deferred daily-permutation methods were not implemented or tested.
- **Five-draw performance pilot:** [run_step_3_randomization_pilot.py](/Users/yuanxinma/Documents/chutes-capacity-research/scripts/run_step_3_randomization_pilot.py) completed exactly five draws per approved experiment, with master seed `20261205`. It wrote 504,000 aggregate-vector rows: five 20,160-minute full vectors for A/B/C and, for D, five each of full, first-half, and second-half vectors. Read-back validation found all expected 30 draw-period groups, the exact normalized window, zero full-vector conservation failures, and zero within-week half-recombination failures. The child’s recorded end-to-end compute time was 30.08 seconds: about 6.02 seconds per four-experiment draw batch, or 1.50 seconds per experiment-draw on a simple equal-share planning approximation. This is implementation/resource evidence only; pilot outcome values are intentionally not interpreted as a research result.
- **Pilot artifacts (Git-excluded):** minute vectors are [step_3_randomization_pilot_minute_vectors.parquet](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_3_randomization_pilot_minute_vectors.parquet), SHA-256 `e4729bcd9a6a5f921c674d3f7491cc43e4e2cfba8f66f84b546b189cd5cef8c0`, 5,654,479 bytes, schema `experiment, draw_index, period, minute_start, request_count, it_tokens_sum, ot_tokens_sum`. Draw statistics are [step_3_randomization_pilot_draw_statistics.parquet](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_3_randomization_pilot_draw_statistics.parquet), SHA-256 `f0b6aa7855c031eaf42b9f61790f79a74ea2f15f4f66519eab42dba0de2bf717`, 5,552 bytes, containing p99/max/totals for each quantity. The provenance manifest is [step_3_randomization_pilot_run.json](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_3_randomization_pilot_run.json), SHA-256 `9af4bbf0f3d265decf86d522a3fcfc6e28c2c0d06f19b0e8f02e07d866e99492`.
- **Telemetry limitation:** the outer execution harness lost the runner’s final parent-supervision payload after the child completed. The preserved manifest establishes a 30.08-second child runtime and the requested DuckDB settings, and the now-empty dedicated temporary directory / absence of a runner process show that the process ended (see the Step 3b correction: they do not establish the parent's exit status), but actual peak RSS and peak temporary-disk usage for this specific pilot are not recoverable. They must not be reported as zero or estimated from the configured limits. The runner has been adjusted to persist supervisor measurements to its manifest in any future authorized execution; no pilot was rerun to recover them.
- **Forward planning only:** at the observed batch-average rate, 100 draws across the four initial experiments would take roughly 20.1 minutes before any overhead for convergence summaries or artifact streaming. This is a linear extrapolation, not a performance guarantee. The present pilot keeps all required aggregate minute vectors but not shifted account-minute data. A future full run should persist vectors incrementally rather than retain all Python vector objects in memory; the existing 30-GB scratch reservation remains conservative but cannot be confirmed as sufficient for a 100-draw run until peak telemetry is captured. No full 100-draw randomization, convergence analysis, token-cap sensitivity, cache estimation, throughput study, or GPU-capacity calculation has been performed.

## Step 3b: execution-reliability investigation and single-process checkpointed runner (December 6, 2026)

- **Scope:** an engineering task only. No empirical randomization draw, pilot rerun, remote access, request-level-source access, filtering rerun, robustness method, cache estimate, throughput study, or GPU-capacity calculation was performed. Methodology is unchanged. The pilot runner [run_step_3_randomization_pilot.py](/Users/yuanxinma/Documents/chutes-capacity-research/scripts/run_step_3_randomization_pilot.py) and its three Git-excluded artifacts are retained unchanged as historical records.
- **Pilot artifacts re-validated (read-only, accepted by the user):** all three SHA-256 values match Step 3a. The vector file has 504,000 rows in the 30 expected experiment/draw/period groups; every full vector has exactly 20,160 unique minutes and every half 10,080 within the normalized window. Every full vector conserves 98,760,905 requests, 730,946,724,549 input tokens, and 40,476,160,011 output tokens exactly; within-week halves recombine exactly. Maxima and totals recomputed from the vectors match all 30 statistics rows. Pilot outcomes remain descriptive implementation-validation results and must not be used to select methods, seeds, convergence criteria, or other assumptions.

### Root cause of the lost pilot result (confirmed at the execution-wrapper level)

- **Evidence:** the local Codex session transcript (`~/.codex/sessions/2026/12/02/rollout-2026-12-02T00-30-55-…jsonl`, read locally only). Codex launched the pilot through a JavaScript cell calling `exec_command` with `yield_time_ms: 30000` and returned only `r.output`. That call yields after 30 seconds whether or not the process has finished; the wrapper discarded the session handle needed to continue reading output and obtain the exit status. The pilot started at 08:00:08.08Z; the cell returned at 08:00:38.29Z, exactly the yield interval and the same second the artifacts were written (local 00:00:38). Its captured output consisted only of DuckDB progress-bar text, with no JSON and no exit code. A follow-up `wait` failed with "exec cell 570 not found". No runner process remained at 08:01:19Z.
- **Same wrapper pattern three times:** the December 4 Step 2b aggregation (cell 186), the December 5 full extract (cell 378), and the December 6 pilot (cell 570) each returned progress-bar output only, followed by "cell not found". The December 5 token-filtering run appeared reliable only because its parent wrote its own manifest to disk rather than relying on stdout.
- **Distinct from the December 4 confirmed deadlock:** the December 4 runner called `process.join()` before draining a `multiprocessing.Queue` carrying a large payload, which is a genuine child-to-parent deadlock that required termination (Step 2b recovery). The pilot runner drains the queue while the child is alive and sends a small payload, so that earlier fix had been carried over. Moreover, the pilot process ended on its own within about 41 seconds. There is no evidence that the pilot hit a multiprocessing handoff failure. December 4 therefore involved two failure mechanisms (a real deadlock, plus the same wrapper output loss), whereas December 6 involved only the wrapper.
- **Remaining uncertainty (not recovered):** the pilot parent's exit code and its stdout JSON were never captured, and a targeted search of Codex's local log database for 08:00:05–08:01:20Z found no process-exit record. Peak RSS and peak temporary-disk use for the pilot remain unavailable. The supervisor-persistence code in the committed pilot runner was added at 00:03, after the 00:00 run, so it did not execute for the pilot. None of this telemetry is claimed as recovered. The Step 3a wording that process absence "establishes clean completion" is corrected: it shows only that the process ended.

### Account reconciliation: 63,883 eligible versus 64,007 original accounts (resolved; accepted)

- Read-only DuckDB comparison of the offered-demand derivative against the primary (`it <= 131072`) and no-cap derivatives (account-minute derivatives only; no request-level source):
  - 123 accounts are excluded because all 786 of their requests have jointly missing `it` and `ot`.
  - One account (`u1_0029447`) is excluded because both of its valid requests exceed the primary 131,072 input cap; it is present in the no-cap derivative (63,884 accounts).
  - Together: 124 accounts and 788 offered requests, with zero one-field-missing requests.
- No unintended omissions were identified: every primary account is in the offered derivative; per-account jointly-valid + jointly-missing + one-field-missing counts equal offered requests for all 64,007 accounts; no-cap included requests equal jointly-valid requests for every present account; primary included requests never exceed jointly-valid requests. The rotation code enumerates every distinct primary account (63,883), checks that count, and every pilot draw passed global conservation.

### Architecture decision and implementation

- **Decision (approved):** replace the multiprocessing supervisor/worker design with one process. The pilot's about 6 seconds per four-experiment draw makes about 10–20 minutes for 100 draws plausible, so isolation buys little. Costs: no external parent measuring the process, and timeouts must be in-process. Benefits: no queue/pipe handoff, no reliance on stdout or an execution-session handle, simpler code, and bounded memory (the pilot runner held every draw's vectors as Python objects; the new runner holds one draw).
- **Refactor (behavior-preserving):** `compute_account_rotation_draw` in [dataset_catalog.py](/Users/yuanxinma/Documents/chutes-capacity-research/src/dataset_catalog.py) is the former per-draw loop body of `run_account_rotation_draws`, which now calls it. A draw depends only on the derivative, window, account order, fixed top-ten set, master seed, and draw ID.
- **Runner:** [checkpointed_rotation.py](/Users/yuanxinma/Documents/chutes-capacity-research/src/checkpointed_rotation.py) with launcher [run_step_3_checkpointed_randomization.py](/Users/yuanxinma/Documents/chutes-capacity-research/scripts/run_step_3_checkpointed_randomization.py). Run directories live under Git-excluded `outputs/step_3_runs/`.
  - Each draw is written into a private `.draw_NNNNNN.tmp-*` directory: vectors and statistics Parquet (fsynced), then diagnostics JSON. The files are read back and checked for equality with the computed tables and for semantic validity (exact schema, exact minute grid, statistics recomputed from vectors, global conservation, half recombination). Only then is `COMPLETE.json` written, with the run-identity hash, file SHA-256 values and sizes, and validation results. The directory is then atomically renamed to `draws/draw_NNNNNN`.
  - A resumed session accepts a draw only after re-verifying all of this; file existence alone never counts. Leftover temporary directories, markerless or corrupted draws, and unexpected entries are moved to `quarantine/` and logged in `events.jsonl`, then recomputed.
  - `run_identity.json` records the derivative path/SHA-256/summary, window, master seed and RNG description, account-order SHA-256 and count, the top-ten accounts, experiments, offset distributions, joint-movement rule, exact p99 definition, output schemas, an implementation fingerprint (SHA-256 of the source of every function that determines draw content), and Python/DuckDB/PyArrow versions. Any difference in a later session raises `IncompatibleRunError` naming the differing fields; checkpoints whose marker carries another identity, or draws without an identity file, are rejected rather than combined. The Git revision is recorded informationally only. The target draw count is deliberately excluded from identity so an approved run can be extended in batches; existing draws are reused unchanged.
  - A `fcntl` lock refuses concurrent sessions on one run directory.
  - After all target draws validate, `run_manifest.json` is written and then `RUN_COMPLETE.json`, containing the manifest SHA-256. An older completion marker is archived to `history/` when a new session starts.
- **Failure records that survive the process:** `run_status.json` (state, PID, host, current draw, completed count, heartbeat every 5 seconds), `events.jsonl`, `failures/error-<session>.json` with full traceback for any Python exception or SIGTERM/SIGHUP (state `failed` or `interrupted`), and `crash_tracebacks.log` from `faulthandler` for fatal signals and the hard watchdog.

### Resource telemetry and timeouts (limits stated explicitly)

- **Measured:** `getrusage(RUSAGE_SELF).ru_maxrss`, the kernel's whole-process (Python plus in-process DuckDB) lifetime peak RSS. Because it is monotone, per-draw values are lifetime-to-date, not per-draw peaks.
- **Sampled:** an in-process thread samples current RSS (psutil) and DuckDB temp-directory bytes every second. Samples can miss short spikes, and temp sampling excludes other scratch. All telemetry is self-reported by the measured process, so nothing is recorded after SIGKILL, power loss, or an OS kill; the last heartbeat then becomes stale.
- **Timeouts:** the optional `run_deadline_seconds` is checked only between draws and is **not** a hard timeout for a draw stuck inside DuckDB or Python. A separate hard per-draw watchdog (`faulthandler.dump_traceback_later(exit=True)`, default 900 s in the launcher) runs in a C thread, writes all thread tracebacks to `crash_tracebacks.log`, and calls `_exit(1)`. It bypasses Python cleanup, so no error JSON is written and status remains `running` with a stale heartbeat; `status` reports this as a gone process. The 900-second default is about 150 times the pilot's per-draw average and is an execution safeguard, not a methodological choice.

### Synthetic regression tests (all synthetic; no empirical data)

- [test_checkpointed_rotation.py](/Users/yuanxinma/Documents/chutes-capacity-research/tests/test_checkpointed_rotation.py) adds 18 tests; the full suite is 33 passed, repeated three consecutive times (about 7 seconds each). Coverage:
  - Checkpointed vectors and statistics equal the approved in-memory `run_account_rotation_draws` output, including the top-ten set.
  - A single draw is identical whether computed alone or after other draws.
  - Interrupted runs produce byte-identical vector and statistics Parquet files to an uninterrupted reference, in each of these cases:
    - out-of-order execution, plus batching that stops after one draw;
    - an injected exception after files were written but before the marker (error report and status verified, temporary directory quarantined);
    - SIGKILL in a child process after the marker was written but before the rename (no false completion);
    - SIGKILL after the commit (the committed draw is reused, not recomputed);
    - a draw hung past a 1-second hard watchdog (exit code 1, tracebacks in the crash log, stale `running` status, then resume).
  - SIGTERM writes an `interrupted` report.
  - Flipped bytes, a truncated file, a well-formed but tampered statistic with a re-recorded checksum, and a missing marker are each rejected, quarantined, and recomputed identically.
  - A tampered completion manifest is detected.
  - Resume is rejected on a changed seed, changed derivative/account order, expected-checksum mismatch, changed implementation fingerprint or schema, a checkpoint from another run identity, orphan checkpoints without identity, and a concurrently locked session.
  - A full-length 20,160-minute synthetic run checks payload shape (100,800 vector rows per draw) and telemetry labels.
  - Extending the target from 4 to 6 draws reuses the first four byte-identically and matches a fresh 6-draw run.
- In a 400-account, full-length synthetic run, persistence plus read-back validation added roughly 0.3 seconds per draw. The launcher refuses `run` without `--confirm-approved-empirical-run` and an explicit `--master-seed` (no default), and accepts run directories only under `outputs/step_3_runs/`.

### Planning estimates for a later approved 100-draw run (not measurements)

- Compute: the pilot's 30.08 seconds for five four-experiment draw batches extrapolates to about 10 minutes for 100 draws, plus roughly 0.5–1 second per draw for persistence and validation on real-size vectors, and a finalization pass that re-validates every draw. The Step 3a figure of about 20 minutes used a more conservative per-experiment approximation.
- Storage: the pilot vectors averaged about 1.13 MB per draw, so 100 draws need roughly 115 MB plus small statistics/diagnostic files, well within available disk. Memory: one draw's vectors at a time plus DuckDB, configured at 2 GB; earlier DuckDB jobs reached 2.29–2.46 GB process RSS despite the same setting, so the 2 GB setting is not a process cap. Peak RSS and scratch for this workload remain unmeasured until an approved run records them.
- The full-run master seed is not selected here; the launcher requires it explicitly at approval time.

### Reliable launch and status retrieval (for a later approved run only)

Launch detached from any terminal or agent session, so nothing depends on stdout capture or an execution handle (`caffeinate -i` keeps macOS awake):

```bash
mkdir -p outputs/step_3_runs/<run-name> && nohup caffeinate -i .venv/bin/python scripts/run_step_3_checkpointed_randomization.py run --run-dir outputs/step_3_runs/<run-name> --target-draws 100 --master-seed <approved-seed> --confirm-approved-empirical-run > outputs/step_3_runs/<run-name>/console.log 2>&1 < /dev/null &
```

Check status at any time from durable files only:

```bash
.venv/bin/python scripts/run_step_3_checkpointed_randomization.py status --run-dir outputs/step_3_runs/<run-name> --verify
```

Success means `run_complete_verified: true` and `verified_rejected_draws` empty. A `running` status with `recorded_pid_alive: false` means the process was killed or hit the hard watchdog; inspect `crash_tracebacks.log`, `failures/`, and `events.jsonl`, then rerun the same launch command to resume. Identity checks guarantee the resumed run uses the same configuration or is refused.

### Remaining risks

- Wrapper-level root cause is strongly evidenced but the pilot exit code is undetermined; a Python-level crash after 00:00:38 cannot be excluded.
- fsync on macOS does not force the drive cache (`F_FULLFSYNC`); a power loss could lose the most recent checkpoint, but read-back validation would reject it on resume.
- The implementation fingerprint covers draw-determining functions, not every transitive dependency; library versions are separately pinned in identity.
- Self-monitoring cannot report after an external kill; the hard watchdog cannot write a structured error report; sampled peaks can miss spikes.
- A full-length real run has not been executed; real per-draw runtime, peak RSS, and scratch use will be measured only when approved.

## Step 3c: initial 100-draw empirical randomization, seed 42 (December 6, 2026)

- **Scope (approved):** 100 draws of each of the four approved experiments on the immutable primary `it <= 131072` derivative, master seed `42` (chosen arbitrarily in advance by the user, independently of the pilot). No deferred robustness method, remote access, request-level-source access, filtering rerun, cache estimate, throughput study, or GPU-capacity calculation. The five-draw pilot (seed `20261205`) is preserved unchanged and is **not** combined with this run.
- **Preflight:** derivative SHA-256 `5fe7a634…e91` rechecked. Exact summary: 63,883 accounts, 50,003,370 sparse account-minutes, 98,760,905 requests, 730,946,724,549 input tokens, 40,476,160,011 output tokens. Every minute is inside the window, no request count is non-positive, and account-minute keys are unique. The top ten matched the pilot list. Resources: 200 GiB free disk, 5.4 GiB available memory of 16 GiB. The laptop was first at 5% battery; the launch waited until it was on AC power.
- **Execution:** detached with `nohup caffeinate -i …` per Step 3b, into Git-excluded [full_100_seed42_20261206](/Users/yuanxinma/Documents/chutes-capacity-research/outputs/step_3_runs/full_100_seed42_20261206).
  - Session `20261206T082726Z-d2a93e61`, PID 26235: one session, no interruption, resume, quarantine, failure report, or crash traceback.
  - Wall time 9 min 2 s (08:27:26–08:36:28Z); mean 5.25 s per draw (compute 5.09 s mean, 5.34 s max).
  - Measured whole-process lifetime peak RSS (`ru_maxrss`) was 2,376,318,976 bytes (2.21 GiB); the sampled peak RSS was 2,358,149,120 bytes. Sampled DuckDB temp-directory size stayed 0 bytes at 1-second sampling (no observed spill; short spills could be missed). This is well inside the 30 GB temporary-disk planning limit.
  - The draws occupy 132 MB.
- **Provenance:** run identity SHA-256 `7b39ba269bd83a310e356f6041e500419976ed4e76fb5085d566a6c56da7e688` (`run_identity.json`); implementation fingerprint `da7e62d50eca39a74ce2d3d5685e923e2fadb9ed1097156adb8b7a0ccb12b9e8` (matches the code at commit `82ae8c4`); `run_manifest.json` SHA-256 `fd75647c0f2bbac2c9fee8ebcba1e5404cb21092b4917f722b5c1acb6c3e1914`, bound by `RUN_COMPLETE.json` (SHA-256 `075f3173ddd893f7e359c66de41ea166af09baf00453e96dd6b426243d198573`). Per-draw file checksums are in each `COMPLETE.json` and the manifest.

### Final validation (all passed)

- [analyze_step_3_randomization.py](/Users/yuanxinma/Documents/chutes-capacity-research/scripts/analyze_step_3_randomization.py) re-verified all 100 checkpoints from disk (markers, checksums, schemas, statistics recomputed from saved vectors). It found exactly 600 unique experiment/draw/period groups (no missing or duplicate) and complete minute grids including the seven zero-workload minutes. Other checks, each with zero failures:
  - exact global request, input, and output conservation for all 400 full vectors;
  - exact within-week half recombination;
  - p99 equal to an independent NumPy order statistic, with at most 201/100 strict exceedances and p99 the minimal such value (ties included);
  - an exact matched-draw identity for all 100 draws: whole-day minus top-10-fixed equals the top-ten accounts' rotated minus real vectors, computed from a top-ten-only extract;
  - byte-identical independent recomputation of draws 0, 49, and 99 (all four experiments, including the coupled random-minute offsets);
  - top-ten identities, master seed, account count, derivative checksum, and implementation fingerprint.
- The real workload vectors were formed through the same rotation code with all offsets zero; the whole-day and within-week paths gave identical vectors. Analysis took 49 s; process peak RSS was about 2.34 GB.
- **Analysis artifacts (Git-excluded, under `analysis/`; checksums in `analysis_manifest.json`):**
  - Data: `real_minute_vectors.parquet` (`e7d8f56c…72ed`), `all_draw_statistics.parquet` (`33d43818…b37b`), `results.json`.
  - Tables: `summary_by_experiment.csv`, `paired_contrasts.csv`, `convergence_path.csv`, `result_tables.md`.
  - Figures: `figure_p99_distribution.png`, `figure_max_distribution.png`, `figure_convergence_p99.png`, `figure_within_week_halves_p99.png`.
  - All shifted aggregate minute vectors are preserved in the per-draw checkpoints for later capacity modeling.

### Results (descriptive counterfactual contrasts; millions of tokens per minute)

Definitions: reduction % = 100 × (real − mean shifted) / real; excess % = 100 × (real − mean shifted) / mean shifted. P5/P95 are order statistics `x_(ceil(q n))`. MCSE = s/√100.

| Experiment | Quantity | Real p99 | Shifted p99 mean (median; SD; P5–P95; MCSE) | Real − mean | Reduction % | Excess % | Real max | Shifted max mean (SD) | Max reduction % / excess % |
|---|---|---:|---|---:|---:|---:|---:|---|---|
| Whole-day (primary) | input | 50.807 | 40.782 (40.756; 0.138; 40.594–41.047; 0.014) | 10.024 | 19.73 | 24.58 | 55.846 | 43.727 (0.655) | 21.70 / 27.72 |
| Top-10 fixed | input | 50.807 | 40.924 (40.920; 0.133; 40.709–41.152; 0.013) | 9.883 | 19.45 | 24.15 | 55.846 | 43.689 (0.568) | 21.77 / 27.83 |
| Random-minute | input | 50.807 | 38.908 (38.872; 0.151; 38.709–39.140; 0.015) | 11.899 | 23.42 | 30.58 | 55.846 | 41.657 (0.604) | 25.41 / 34.06 |
| Within-week (14 d) | input | 50.807 | 44.959 (44.944; 0.133; 44.782–45.203; 0.013) | 5.847 | 11.51 | 13.01 | 55.846 | 48.009 (0.609) | 14.03 / 16.32 |
| Whole-day (primary) | output | 2.860 | 2.269 (2.263; 0.046; 2.209–2.340; 0.005) | 0.591 | 20.66 | 26.03 | 3.165 | 2.471 (0.072) | 21.94 / 28.11 |
| Top-10 fixed | output | 2.860 | 2.270 (2.266; 0.044; 2.211–2.340; 0.004) | 0.590 | 20.62 | 25.98 | 3.165 | 2.476 (0.074) | 21.79 / 27.86 |
| Random-minute | output | 2.860 | 2.252 (2.243; 0.041; 2.207–2.310; 0.004) | 0.607 | 21.24 | 26.97 | 3.165 | 2.466 (0.067) | 22.09 / 28.35 |
| Within-week (14 d) | output | 2.860 | 2.619 (2.614; 0.030; 2.582–2.672; 0.003) | 0.241 | 8.42 | 9.19 | 3.165 | 2.800 (0.052) | 11.55 / 13.05 |

Within-week halves (real vs. shifted mean p99): input days 0–6 38.360 vs 36.273 (reduction 5.44%, excess 5.75%); days 7–13 51.861 vs 45.407 (12.44% / 14.21%). Output days 0–6 2.121 vs 1.849 (12.80% / 14.68%); days 7–13 2.898 vs 2.645 (8.70% / 9.53%). Request counts are in `result_tables.md`; real maximum requests (11,419) is 98.9% above the whole-day shifted mean maximum (5,741), versus a 28.5% p99 excess, indicating an isolated request-count spike.

Matched per-draw paired differences (mean ± MCSE; draws with positive difference):

| Contrast | Pairing | Input p99 | Input max | Output p99 | Output max |
|---|---|---|---|---|---|
| top-10 fixed − whole-day | matched | +0.142 ± 0.019 (80/100) | −0.039 ± 0.089 (52/100) | +0.001 ± 0.001 (55/100) | +0.005 ± 0.005 (49/100) |
| whole-day − random-minute | coupled | +1.874 ± 0.012 (100/100) | +2.070 ± 0.094 (98/100) | +0.017 ± 0.002 (75/100) | +0.005 ± 0.007 (55/100) |
| within-week − whole-day | unmatched (index-paired only) | +4.177 ± 0.019 (100/100) | +4.282 ± 0.087 (100/100) | +0.350 ± 0.005 (100/100) | +0.329 ± 0.009 (100/100) |

### Interpretation (descriptive only)

- **Primary whole-day rotation:** no shifted draw in any experiment reached the real p99 or maximum, for any quantity or period. Real input p99 is 24.6% above the shifted mean (19.7% reduction relative to real); output 26.0% (20.7%). Maxima show slightly larger contrasts. These are real-versus-counterfactual contrasts that include trend and normalized-day-phase displacement (Assumption: whole-day shifts disrupt weekly phase/trend); they are not causal estimates of coincident bursts.
- **Top ten held fixed:** the contrast is essentially unchanged. Input p99 shifted demand rises 0.142M (about 1.4% of the 10.02M gap; 80/100 draws positive). Other paired differences are indistinguishable from zero at this Monte Carlo precision. The aggregate contrast is therefore not mainly attributable to the ten largest input accounts' own timing; this does not isolate their interactions with other accounts.
- **Additionally disrupting time-of-day (random-minute):** input p99 falls a further 1.874M in every draw, raising the gap from 10.02M to 11.90M. For output the increment is only 0.017M (75/100 draws), and maxima change negligibly. Shared time-of-day alignment matters materially for input-token peaks but little for output.
- **Preserving each account's weekly totals (within-week):** the contrast persists but is smaller. Input p99 excess is 13.0% (58% of the primary gap) and output 9.2% (41%). The remainder of the primary contrast is associated with moving workload between the two normalized weeks, consistent with the documented between-week growth. This within-week − whole-day difference is not from matched draws.
- **Weekly versus combined:** half recombination is exact. The full-window within-week p99 (44.96M input) is close to the second-half value (45.41M), and the full and second-half maxima coincide in both real and shifted data, because the busiest minutes fall mainly in the higher-demand second week. Both halves show positive contrasts. For input the second half's is larger (14.2% vs 5.8% excess); for output the first half's is larger (14.7% vs 9.5%).
- **Input versus output:** whole-day relative contrasts are similar (about 25–26% p99 excess). Input is more sensitive to time-of-day disruption and retains more of the contrast under within-week rotation.

### Convergence and stability (documented rule applied unchanged)

- Mean component: from 75 to 100 draws, every Monte Carlo mean (p99 and max, all experiments, periods, and quantities) changed by at most 0.21% (≤ 0.07% for the primary input/output p99). This is well within 1%. Running means at 25/50/75/100 draws are in `result_tables.md` and `figure_convergence_p99.png`; e.g., primary input p99 is 40.809 / 40.793 / 40.796 / 40.782.
- SE component: the documented rule also requires the standard error `s/√n` to change by at most 10%. It was met in only 2 of 24 token rows (5 of 36 including requests), so **under the literal predeclared rule, 100 draws are not declared converged**.
- This SE outcome is largely mechanical. If the SD were unchanged, `s/√n` alone changes by √(100/75) − 1 = 15.47% between 75 and 100 draws, so the criterion fails by construction unless the SD happens to fall. This was identified and tested (`tests/test_rotation_analysis.py`) before the run's results were available. The observed SD changes were mostly below 10%.
- No criterion, seed, or method has been changed. The literal rule says to add batches of 100. At 200 draws the n-only SE change from 175 to 200 is about 6.9%, so a second batch would likely satisfy it, at about 9 minutes of compute. The alternative is a user decision to amend the SE component (e.g., to SD stability). Either requires approval.
- **Uncertainty types:** Monte Carlo standard errors (≤ 0.07 M tokens/min for any mean) describe only randomization precision. They say nothing about uncertainty from future traffic, alternative 14-day windows or models, the token cap, the arrival-minute proxy, the null `ct` field, or the choice of counterfactual. The real values come from one observed window.

## Step 3d: 200-draw extension of the seed-42 experiment (December 6, 2026)

### Real p99 reconciliation (resolved; quantile convention only)

- The context-limit diagnostic's real primary input p99 of 50,753,913 tokens/minute came from DuckDB `approx_quantile(it, 0.99)` (a t-digest approximation). It was computed over per-minute sums from the sparse derivative, so it covered only the 20,153 observed minutes (local Codex transcript, 07:12Z December 6). Re-running that exact query locally reproduces 50,753,913.154 (and output 2,860,376.809). The non-integer values are themselves evidence of interpolation.
- The approved exact order statistic `x_(19959)` over all 20,160 minutes, including the 7 zero-workload minutes, is **50,806,817** input tokens/minute (output 2,859,731; requests 6,970). Its neighbours are `x_(19958)` = 50,788,827 and `x_(19960)` = 50,812,478. The zero minutes do not change it: the same ceil rule on the 20,153 observed minutes selects position 19,952 and the same value, because the 7 zeros sit below it. DuckDB `quantile_disc` gives the same value. For reference, linear-interpolation conventions give 50,796,203 (NumPy, 20,160 minutes) and 50,797,462 (20,153 minutes).
- The discrepancy (−52,904; −0.104%) is therefore attributable solely to the quantile estimator. The primary derivative SHA-256, window, minute count, and totals (730,946,724,549 input; 40,476,160,011 output; 98,760,905 requests) are unchanged, and the real vector built by the experiment code conserves those totals exactly.
- The same convention issue applies to the earlier 163,840 diagnostic. Its exact `x_(19959)` is **50,909,228** (versus approximate 50,905,700), so the exact 131,072→163,840 p99 increase is +102,411 (0.20%) rather than the approximate +151,787 (0.30%). The maxima (55,846,450 and 55,962,580) were already exact. The historical diagnostic text is retained with an inline pointer. All Step 3 experiment values use exact `x_(19959)` (full window) and `x_(9980)` (each 10,080-minute half).

### Execution

- **Before resuming:** no extension process or draw beyond 99 existed. `status --verify` validated all 100 checkpoints, the code fingerprint was unchanged (`da7e62d5…b9e8`), the laptop was on AC power, and 199 GiB of disk was free.
- **Preserved 100-draw results:** the 100-draw analysis was copied, unchanged and checksum-verified, to the read-only `analysis_100_draws_snapshot/` (manifest SHA-256 `08ffc2e0…990f`; the original `analysis/` is also untouched). The 100-draw `run_manifest.json` (`fd75647c…1914`) and `RUN_COMPLETE.json` (`075f3173…8573`) were copied read-only into `history/`, and the runner also archived the old completion marker there.
- **Run:** launched detached into the same run directory with `--target-draws 200 --master-seed 42`. Session `20261206T085515Z-488664ee` (PID 29169) found 100 valid draws, quarantined nothing, and computed only draws 100–199. There was no interruption, failure report, crash traceback, or recovery event.
- **Time:** wall time 9 min 28 s (08:55:15–09:04:44Z), including the identity check and re-validation of the 100 existing checkpoints. Mean 5.24 s per draw (compute 5.08 s mean, 5.49 s max).
- **Memory and disk:** measured whole-process lifetime peak RSS (`ru_maxrss`) was 2,336,489,472 bytes (2.18 GiB). The sampled peak RSS during the new draws was only 574,488,576 bytes. The sampler starts after the identity check and checkpoint scan, so it does not cover them, and macOS memory compression under existing swap pressure (about 10.5 GiB of swap in use before Step 3c) can lower current RSS. The measured peak is the authoritative figure, and the sampled figure must not be read as the session peak. Sampled DuckDB temp size was 0 bytes. Draw storage grew from 132 MB to 265 MB.
- **Provenance:** run identity is unchanged, `7b39ba269bd83a310e356f6041e500419976ed4e76fb5085d566a6c56da7e688`. New `run_manifest.json` SHA-256 `f73bbea7c277c2e273852e384f2843b03ac564827e08cfa5ffbe384a8be62bcd`; `RUN_COMPLETE.json` `bb87171e6847d490fce9ca77cc99f589867a274135338208208a324a80e263f6` (target 200). Files and markers for draws 0–99 in the new manifest are byte-identical to the 100-draw manifest.

### Validation across all 200 draws (all passed)

- [analyze_step_3_randomization.py](/Users/yuanxinma/Documents/chutes-capacity-research/scripts/analyze_step_3_randomization.py) `--draws 200 --output-subdir analysis_200_draws` re-verified all 200 checkpoints and found 1,200 unique experiment/draw/period groups. Each of the following had zero failures:
  - full-window conservation (800 vectors);
  - minute-grid checks, including the 7 zero minutes;
  - p99 against an independent NumPy order statistic and the at-most-201/100 exceedance rule (ties included);
  - within-week half recombination;
  - the top-10 matched-draw identity for all 200 draws.
- Independent recomputation of draws 0, 49, 99, 100, 149, and 199 was byte-identical. Provenance and identity checks all passed.
- The first 100 draws reproduce the snapshot's 100-draw means and standard errors exactly.
- Analysis took 90 s, with peak RSS 2.41 GB.
- **Outputs (Git-excluded, `analysis_200_draws/`, manifest SHA-256 `bd7a48d04123a3e4fec55eb9e054369eece8f67d3f653f39ba90ea5c8c920386`):**
  - `results.json`, `summary_by_experiment.csv`, `paired_contrasts.csv`, `convergence_path.csv`, `result_tables.md`;
  - `all_draw_statistics.parquet` (`a7e18a08…1861`) and `real_minute_vectors.parquet` (`e7d8f56c…72ed`, identical to Step 3c);
  - four figures.

### 200-draw results (millions of tokens per minute; descriptive counterfactual contrasts)

Same definitions as Step 3c (reduction % uses real as denominator; excess % uses mean shifted; P5/P95 are order statistics; MCSE = s/√200). Real p99 input 50.807, output 2.860; real max input 55.846, output 3.165.

| Experiment | Quantity | Shifted p99 mean (median; SD; P5–P95; MCSE) | Reduction % | Excess % (100-draw) | Shifted max mean (SD) | Max reduction / excess % |
|---|---|---|---:|---|---|---|
| Whole-day (primary) | input | 40.790 (40.759; 0.134; 40.615–41.049; 0.009) | 19.72 | 24.56 (24.58) | 43.749 (0.693) | 21.66 / 27.65 |
| Top-10 fixed | input | 40.925 (40.918; 0.139; 40.711–41.184; 0.010) | 19.45 | 24.15 (24.15) | 43.652 (0.604) | 21.83 / 27.93 |
| Random-minute | input | 38.916 (38.898; 0.145; 38.740–39.155; 0.010) | 23.40 | 30.56 (30.58) | 41.635 (0.615) | 25.45 / 34.13 |
| Within-week (14 d) | input | 44.961 (44.939; 0.133; 44.776–45.190; 0.009) | 11.51 | 13.00 (13.01) | 47.970 (0.602) | 14.10 / 16.42 |
| Whole-day (primary) | output | 2.270 (2.261; 0.046; 2.216–2.356; 0.003) | 20.61 | 25.96 (26.03) | 2.475 (0.070) | 21.80 / 27.88 |
| Top-10 fixed | output | 2.270 (2.264; 0.045; 2.214–2.361; 0.003) | 20.61 | 25.97 (25.98) | 2.477 (0.071) | 21.76 / 27.81 |
| Random-minute | output | 2.253 (2.244; 0.042; 2.207–2.333; 0.003) | 21.20 | 26.91 (26.97) | 2.468 (0.065) | 22.02 / 28.24 |
| Within-week (14 d) | output | 2.621 (2.615; 0.030; 2.582–2.675; 0.002) | 8.36 | 9.13 (9.19) | 2.806 (0.052) | 11.35 / 12.80 |

- Within-week halves (p99 reduction / excess %): input days 0–6 5.44 / 5.75; days 7–13 12.44 / 14.21. Output days 0–6 12.68 / 14.52; days 7–13 8.64 / 9.46. The full-window and second-half maxima coincide (real and shifted).
- No shifted draw reached the real p99 or maximum for any experiment, period, or quantity.
- **Paired per-draw differences (mean ± MCSE; draws positive):**
  - Top-10 fixed − whole-day (matched): input p99 +0.135 ± 0.013 (163/200); input max −0.097 ± 0.063 (96/200); output p99 −0.000 ± 0.001 (97/200); output max +0.001 ± 0.004 (102/200).
  - Whole-day − random-minute (coupled): input p99 +1.874 ± 0.008 (200/200); input max +2.114 ± 0.066 (197/200); output p99 +0.017 ± 0.002 (157/200); output max +0.007 ± 0.005 (108/200).
  - Within-week − whole-day (not matched; index-paired only): input p99 +4.171 ± 0.013; output p99 +0.350 ± 0.004 (200/200 each).
- **Stability versus 100 draws:** every token-demand excess percentage moved by at most 0.25 percentage points (request-count maxima by at most 0.36) (e.g., primary input p99 24.58% → 24.56%, within-week 13.01% → 13.00%). Signs, ordering, and interpretation of every contrast are unchanged. Within-week retains 58% (input) and 41% (output) of the primary p99 gap, and holding the top ten fixed accounts for about 1.3% of the input p99 gap.

### Convergence (documented rule applied unchanged)

- **Rule:** the mean change must be at most 1% of the later mean, and the SE change must be at most 10%, with the SE change defined as `|SE_later − SE_earlier| / SE_later` (denominator: the later, larger-n standard error).
- **Which comparison:** the documentation specifies 75→100 and then "add batches of 100" without restating the comparison window. Before the 200-draw outputs were generated, the analysis code fixed the primary reading as the same final-quarter comparison, **175→200**, with **100→200** reported as a secondary reading.
- Running means ± MCSE at 25…200 draws are in `result_tables.md` and `convergence_path.csv`. For example, primary input p99 runs 40.809, 40.793, 40.796, 40.782, 40.788, 40.788, 40.784, 40.790 (MCSE 0.031 → 0.009); primary output p99 runs 2.281 → 2.270.
- **175→200 (primary):** both components are met for all 36 outcomes (4 experiments, 6 period rows, input/output/requests, p99 and max). Mean change ≤ 0.096%; SE change ≤ 9.7%.
- **100→200 (secondary):** the mean component is met everywhere, but the SE component fails for all 36 outcomes, because a stable SD alone implies √2 − 1 = 41.4% SE change.
- **75→100 (original):** still fails for most outcomes, as reported in Step 3c.
- **Conclusion:** the experiment satisfies the documented rule under the predeclared final-quarter reading. Under the 100→200 reading it does not, and cannot, for mechanical reasons. No further draws were run.
- **Methodological limitation:** the SE of a Monte Carlo mean shrinks as 1/√n by construction. Comparing SEs across nested sample sizes therefore measures sample-size growth, not instability: a stable SD implies 15.5% (75→100), 6.9% (175→200), or 41.4% (100→200) change. The 175→200 pass is itself largely mechanical (observed 0.0–9.7% against 6.9% expected), so it is weak evidence of stability beyond what the mean component and the small MCSEs already show.
- **Proposed criterion for future experiments (pending approval; not applied retroactively):**
  - (1) **Precision:** for each primary outcome, 1.96 × MCSE of the shifted mean is at most 1% of the absolute real−shifted contrast and at most 0.25% of the shifted mean.
  - (2) **Distributional stability:** the sample SD and the P5/P95 order statistics change by at most 10% between n/2 and n draws. Unlike the SE, the SD does not shrink mechanically.
  - (3) **Batch agreement:** the means of four equal consecutive batches lie within ±3 batch-MCSE of the overall mean.
  - (4) A fixed minimum draw count and maximum batch extensions, both prespecified.
  - For reference only (not a convergence decision): at 200 draws, 1.96 × MCSE for primary input p99 is 0.019M, 0.19% of the 10.02M contrast.

### Interpretive limits retained

- **Primary whole-day contrast:** includes temporal alignment beyond preserved time-of-day patterns, potentially shared trend and between-week differences.
- **Within-week:** preserves account-level weekly totals but not within-week trends, and does not identify a causal effect.
- **Top-10 fixed:** shows the aggregate contrast is not mainly driven by those ten accounts' own timing. It does not establish that large accounts are irrelevant or that smaller accounts contribute equally.
- **Random-minute:** not a causal decomposition of daily cycles versus surprise bursts.
- **Monte Carlo uncertainty:** excludes uncertainty across windows, token treatment, workload measurement, and future traffic.
- **Capacity, cost, and power:** token-demand excess is not yet an equivalent GPU-capacity, dollar, or power premium.

## Step 4 proposal: expanded observation window — PENDING APPROVAL (December 6, 2026)

> **Status update (Step 4a, same day):** approved in principle by the user; Gate A footer inspection then showed that rehash round 2 begins on `1970-02-20`, so the 42-day round-1 window and its W2/W3 replications are infeasible under the predeclared rule. The text below is retained unchanged as the record of the proposal.

Planning and documentation only. No remote metadata, trace record, or dataset was accessed; no extraction, filtering, randomization, or new empirical result was produced. Every figure below is either a fact already recorded in Steps 1.2–3d (marked **verified locally**) or a scaled estimate (marked **estimate**, with its basis). All existing artifacts — the request-level source, offered-demand and five token-scenario derivatives, the pilot, the seed-42 run directory with its 200 draws, `analysis_100_draws_snapshot/`, and `analysis_200_draws/` — remain immutable and are not regenerated or overwritten by anything proposed here.

### 1. Recommended window and round compatibility

- **Recommended window (normalized, half-open):** `[1970-01-29 00:00:00, 1970-03-12 00:00:00)`, 42 whole days = 60,480 minutes = six whole 7-day blocks = three whole 14-day blocks: W1 `[01-29, 02-12)` (the existing window), W2 `[02-12, 02-26)`, W3 `[02-26, 03-12)`. This extends forward only; the start, the selection rule, and the 28-day preceding baseline are unchanged.
- **Verified locally (footer statistics, Steps 1.2–1.3):** shards 0–2 cover normalized `1970-01-01 00:00:00` through `1970-02-14 11:57:47.642273`; every one of their 408 row groups reports `rehash_round` min/max 1/1 with complete, non-overlapping, ordered `started_at` statistics. So round 1 is verified only through `1970-02-14 11:57:47`; W1, the baseline `[01-01, 01-29)`, and the first ~2.5 days of W2 lie inside it.
- **Not verified (requires remote footer inspection):** whether round 1 continues to `1970-03-12 00:00:00`; the exact round-1 end; which shards/row groups cover `[1970-02-14 11:57:47, 1970-03-12)`. The release README documents 45 shards ordered by `started_at` but, as recorded in Step 1.2, gives no round boundaries or total time span. Shard 0 spans 18.6 normalized days, shard 1 13.9 days, shard 2 12.0 days (each about 136 row groups ≈ 136M rows), so per-day row density rose from about 7.3M to about 11.4M per day across shards 0–2; the remaining ~25.5 days therefore most plausibly need shards 3 and 4 and part of shard 5, possibly shard 6 if density keeps rising (**estimate**). The tail of shard 2 (row groups 107–135, plus straddling row group 106 filtered to `started_at >= 1970-02-12`) is also needed.
- **Chute coverage after `1970-02-12`: unknown.** Footer `chute_id` min/max statistics cannot show whether `154ad01c-a431-5744-83c8-651215124360` continues to receive traffic. Coverage can be established only by the request-level extraction itself (Stage C validation below). A model retirement or traffic collapse inside W2/W3 is a real possibility and is a stop condition, not a reason to move the window.
- **Identities never combined across rounds:** the window must end at or before the first round-2 timestamp. The scope predicate keeps `rehash_round = 1`, but because account IDs are rehashed between rounds the window itself — not just the predicate — must lie wholly in round 1.
- **Predeclared length rule (fixed before any new metadata is read, independent of any outcome):** use 42 days if footer statistics show round 1 covers the full window. If round 1 ends earlier, use the longest whole multiple of 14 days starting `1970-01-29` that ends at or before the last whole normalized day of round 1 (28 days → `[01-29, 02-26)`, two 14-day blocks); if that is fewer than 28 days, stop and report. No window is chosen, shortened, or lengthened based on demand, burstiness, or rotation results.
- **Shorter or longer?** 42 days is recommended: it is the shortest forward extension giving three nonoverlapping replications of the exact existing 14-day design and six whole weeks for 7-day-block designs, at roughly 2–3× the original extraction. 28 days gives only two replications (no spread estimate beyond a pair). 56+ days would add replications but roughly doubles acquisition again, increases exposure to round boundaries and model retirement, and stretches the trend problem below; it can be added later by the same procedure if approved.

### 2. Baseline preservation

- The reserved 28-day baseline `[1970-01-01, 1970-01-29)` precedes the 42-day window exactly as before, so it is preserved; it remains reserved and unread.
- For the 14-day replications, the 28 days preceding W2 and W3 overlap W1/W2. That is acceptable for descriptive replication but means any later baseline-based forecasting step must not treat W2/W3 baselines as independent of earlier analysis windows. This is recorded, not resolved.

### 3. Exact remote metadata needed (authorization requested; not fetched)

To replace the estimates above with facts, the only remote access needed before any record-level read is the existing validated footer reader (`read_remote_parquet_metadata` / `map_shard_row_groups`, 1 MiB footer cap, no row-group data):

1. Hugging Face file sizes (repository metadata/`HEAD`) for `data/trace/train-00003-of-00045.parquet` onward, at pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`.
2. Footers of shards 3, 4, 5 and, only if shard 5's maximum `started_at` is below `1970-03-12`, shard 6 (stop at the first shard whose minimum `started_at` is at or after `1970-03-12` or whose row groups report any `rehash_round` other than 1). Per row group: row count, `started_at` min/max, `rehash_round` min/max, null counts, and compressed sizes of the 12 source columns.
3. Shard 2's footer again only to sum exact compressed sizes for row groups 106–135 (already mapped once; not stored locally in machine-readable form).

Expected transfer: about 0.2–0.25 MB per footer as measured for shard 0, so under 1.5 MB in total, at most 5 × 1 MiB by cap. This yields exact round-1 bounds through the window, the exact row-group list, exact projected compressed bytes, and the decision under the predeclared length rule. It does not reveal chute coverage.

### 4. Resource estimates (all for the 28-day extension `[02-12, 03-12)` unless stated)

Measured anchors (verified locally): the 14-day W1 12-field extract scanned 148 row groups holding about 147.7M all-chute rows; DuckDB reported 2,412,858,177 bytes scanned / 2,409,929,842 bytes read (engine metrics); a comparable 12-field extraction logged 2.412 GB in HTTP response headers; the ranking scan logged headers 28% above its compressed-column projection. The local source is 1,686,736,340 bytes for 103,445,671 DeepSeek rows (16.3 B/row). The primary derivative is 535,513,786 bytes for 50,003,370 account-minute rows; offered demand 178,178,809 bytes. Extraction 213 s DuckDB time; full local validation 493.5 s with 23.83 GB peak temporary disk and 2.46 GB peak RSS; filtering of five scenarios 881 s; ~5.25 s per four-experiment draw at 20,160 minutes with 2.34–2.38 GB `ru_maxrss` and zero temporary disk. Current free disk: about 213 GB (`df`, 208,025,816 KiB available); RAM 16 GiB.

| Quantity | Estimate | Basis and uncertainty |
|---|---|---|
| All-chute rows in scanned row groups | 310–450M (≈310–450 row groups) | 11–16M rows/day × 28 days. Density trend extrapolated from three shards; exact after footer inspection. |
| Remote projected compressed bytes (12 columns) | 5.0–7.3 GB | 16.3 B/all-chute row from W1. Remote volume scales with **all-chute** rows in overlapping row groups, not with DeepSeek rows or with duration. Exact after footers. |
| HTTP transfer (response-header total) | 5.0–9.4 GB | Compressed bytes × 1.00–1.28 (observed range of header-to-projection ratios). Not a socket measurement; no hard in-flight cap is available. |
| 7-column alternative (no TTFT/instance fields) | 2.5–3.6 GB compressed | W1 seven-column projection 1,185,571,209 bytes. A methodology change (narrower immutable source); not recommended, listed only as a cost option. |
| DeepSeek rows extracted | 160–360M | Unknown DeepSeek share after W1 (W1: 70% of rows). Coverage collapse would make this lower. |
| New local source Parquet (28 days) | 2.6–5.9 GB | 16.3 B/row × rows. Existing W1 source untouched. |
| Primary derivative, 42-day combined | 1.4–2.4 GB | W1 535 MB plus 0.85–1.8 GB for 28 days (10.7 B/account-minute row; 80–170M rows). |
| Required derivatives (primary 131072 + sensitivity 163840 + offered demand, 42-day) | 3.3–5.7 GB | The three other caps (128000, 256000, no-cap) are optional and would add 4–7 GB. |
| Temporary disk | Extraction: ~0 measured, reserve 30 GB cap. Validation: ≤24 GB per 14-day block if run block-wise; 50–75 GB if done monolithically (exceeds the 30 GB DuckDB cap). | W1 validation peak 23.83 GB scaled by rows. Block-wise validation is required. |
| Peak memory | 2.3–2.6 GB RSS (DuckDB 2 GB cap, one thread) | All measured steps were cap-bound at 2.29–2.46 GB. Larger inputs mean more spilling, not more RSS, if the cap holds; spill risk rises for the 42-day rotation group-by. |
| Extraction time | 8–25 min | 11.3 MB/s DuckDB read rate in W1, network-variable; reserve a 2-hour timeout. |
| Local validation | 20–40 min | 493.5 s for W1 scaled by rows; block-wise. |
| Filtering (3 required scenarios, 42 days) | 30–60 min | 881 s for five W1 scenarios; scaled by rows ×(2.5–3.5) ×(3/5 scenarios, partially). |
| Randomization: W2 and W3 replications, four experiments, 200 draws each | 20–35 min per window | 5.25 s/draw × row ratio 1.0–1.5. |
| Randomization: 42-day whole-day + within-week-per-block, 200 draws | 25–45 min | Two experiments over 2.5–3.5× the W1 rows. |
| Draw checkpoints and analyses | 1–2 GB | W1 200 draws: 265 MB. |
| Total new persistent storage (required set) | about 7–14 GB | Source extension + required derivatives + runs; +4–7 GB if optional caps are rebuilt. Well within free disk. |

### 5. Proposed extraction and validation sequence

- Stage A (needs approval): footer inspection exactly as §3; record bounds and exact compressed projection; apply the predeclared length rule; report; stop.
- Stage B (needs approval): commit a locked plan (`plans/step_4_window_extension_extract_plan.json`) with revision, chute, `rehash_round = 1`, `[1970-02-12, end)`, exact shard/row-group list, the 12-column projection identical to the W1 source, and a transfer warning threshold set from Stage A's exact projection. Synthetic preflight only.
- Stage C (needs approval): one remote extraction of the extension into a new immutable source file (no append to, or rewrite of, the W1 source). Then local validation: full PyArrow read; schema identical to W1; scope predicates; zero duplicate `invocation_id` within the extension and zero overlap with W1 IDs; minimum `started_at >= 1970-02-12`; daily scoped request counts, valid/invalid-account counts, and distinct accounts per normalized day reported for all days. **Stop rule:** any day with zero scoped requests, any missing-token or validity profile materially different from W1, or any round inconsistency is reported for a decision before filtering.
- Stage D (needs approval): build 42-day derivatives (primary, 163840, offered demand) from the two sources, block-wise per 14-day block, with W1 slice reconciliation: the W1 portion must reproduce the existing primary derivative's account-minute rows and totals exactly (63,883 accounts; 98,760,905 requests; 730,946,724,549 input; 40,476,160,011 output). Same validity rules and the `it <= 131072` primary cap; 163840 required sensitivity; offered demand counts all scoped invocations.
- Stage E (needs approval): robustness runs (§6), each in a new run directory with its own run identity.

### 6. Robustness design (not implemented)

Replication across windows (W1, W2, W3) measures how the real-versus-shifted contrast varies with the observed period; it has n = 3 and supports a reported range and per-window values, not a confidence interval. Monte Carlo repetition (draws within one window and design) measures only randomization noise around one window's counterfactual distribution. Both are reported separately; neither covers token-treatment, measurement, or future-traffic uncertainty.

| Analysis | Window(s) and minutes | Offsets | Identities and eligibility | Quantiles | Conservation | Seeds |
|---|---|---|---|---|---|---|
| A. Three 14-day replications, existing four experiments | W1, W2, W3; 20,160 each | Exactly as approved: whole-day U{0..13} days circular; top-10 fixed; random-minute = whole-day + U{0..1439}; within-week U{0..6} days per 7-day half | Accounts with ≥1 valid request in that window under the window's own filtering; ordered by ascending `user_id`; top-10 by that window's input-token sum (ties by `user_id`), recomputed per window | Exact `x_(19959)` full; `x_(9980)` per half | Global per window; per half for within-week | W1 reuses the existing seed-42 run unchanged (no rerun). W2, W3: distinct predeclared master seeds (proposed 4202, 4203) so streams are not silently reused across different account populations |
| B. 42-day whole-day rotation | 42-day; 60,480 | U{0..41} days, circular over 42 days | Eligible over the 42 days; one ascending `user_id` order | Exact `x_(59876)` full (605 values at or above p99); per 7-day block `x_(9980)`; per 14-day block `x_(19959)` as secondary | Global only (mass moves between blocks) | Proposed 4242 |
| C. 42-day within-week rotation per 7-day block | 42-day; six 10,080-minute blocks | Independent U{0..6} days per account per block, circular within block | As B | As B | Global and every 7-day block | Proposed 4242 (separate named streams per block, `block_1`…`block_6`) |
| D. Weekly-phase-preserving offsets | 42-day | U{0,7,14,21,28,35} days, circular over 42 days (preserves normalized weekday phase without knowing calendar weekdays) | As B | As B | Global | Proposed 4242, own named stream |
| E. Random-minute sensitivity | 42-day | B's whole-day offset + U{0..1439} minutes | As B | As B | Global | Coupled to B as in W1 |
| F. Top-10-fixed sensitivity | 42-day | B's offsets; top 10 by 42-day input tokens held at 0 | As B; top 10 over 42 days | As B | Global | Coupled to B |
| G. Trends and concentration diagnostics (descriptive, no randomization) | Per day and per 7-day block | n/a | Daily/weekly requests, tokens, active accounts, top-1/top-10 shares per block | Real per-block p99 | n/a | n/a |

- **Trend caveat:** B, D, E and F wrap the last weeks onto the first. Any growth or decline across 42 days becomes part of the contrast, more strongly than in 14 days. C preserves weekly-level trends and account-level weekly totals, so A (per-window) and C are the trend-robust comparisons; G reports the trend so readers can judge B.
- **Order statistics:** all use `x_(ceil(0.99n))` computed with integer arithmetic; MCSE and convergence rules unchanged (documented rule; the proposed sequential/half-width criterion from Step 3d remains a proposal).
- **Token treatment:** every analysis uses the primary `it <= 131072` derivative with unchanged validity rules; the 163840 sensitivity is required for A and C (100 or 200 draws, same seeds and offsets, so differences are paired). Offered-demand diagnostics are reported for every window; sources stay immutable.
- **Recommended minimal initial set:** G; A (W2 and W3 at 200 draws each, four experiments; W1 reused); C at 200 draws; B at 200 draws; and the 163840 sensitivity for A's whole-day/within-week and for C. D, E and F are second-tier, run only on separate approval after the minimal set is reviewed.

### 7. Code reuse assessment (no code changed)

- Reusable as is: remote footer reader and row-group mapper; full-extract runner pattern (supervision, limits, HTTP logging, profile capture, no-overwrite, checksum) with a new locked plan; `aggregate_filtered_token_scenarios` validity/cap logic; `order_statistic_quantile`, summaries, paired differences, convergence helpers; the checkpointed runner's resumption, identity, checkpoint, and telemetry machinery.
- Needs small, testable generalization: `aggregate_filtered_token_scenarios` takes one `source_path` (needs a list of sources or a block-wise driver); `compute_account_rotation_draw` rejects anything other than 14 days; `make_account_rotation_offsets` hardcodes two halves; `EXPECTED_DRAW_PERIODS`, the launcher's fixed window/derivative/SHA constants, and the analysis script's 20,160-minute and half-window assumptions are 14-day-specific. A per-block within-week generator and a weekly-phase offset generator would be new code. The 14-day path must stay byte-identical (regression test: reproduce W1 draw 0, 49, 199 checkpoints exactly). Implementation fingerprint and run identity change for new designs; the existing seed-42 run is not resumed with new code.

### 8. Interpretation and remaining uncertainties

- Expanded-window results are descriptive counterfactual contrasts, not upper or lower bounds on any benefit, and not equivalent GPU, cost, or power estimates. Windows were fixed by the predeclared rule above; none will be chosen or dropped for producing stronger or weaker effects. Results from all three windows are reported.
- Open: round-1 extent beyond `1970-02-14 11:57:47`; shard/row-group coverage and exact bytes; DeepSeek-V3-0324 coverage and population drift in W2/W3; whether the W1 missing-token and over-cap profile holds later; per-day density growth; spill behavior of 42-day rotations under the 2 GB cap; calendar weekdays remain unidentifiable, so "weekly phase" means normalized 7-day phase only.

### 9. Staged plan and approval gates

| Gate | Action | Network | Output |
|---|---|---|---|
| 0 (this proposal) | Approve or revise window, length rule, seeds, minimal set | None | — |
| A | Footer inspection of shards 3–6 and shard 2 tail (≤1.5 MB expected) | Metadata only | Round bounds, row-group list, exact bytes; length-rule outcome; stop |
| B | Locked extraction plan + synthetic preflight; code generalization with regression tests | None | Plan JSON, tests |
| C | Single extraction of the 28-day extension + local validation + coverage report | Record-level, 5–9.4 GB estimated | New immutable source; stop on coverage/round issues |
| D | Block-wise 42-day derivatives (131072, 163840, offered) + W1 reconciliation | None | Derivatives; stop on any mismatch |
| E1 | Minimal robustness set (G, A, B, C, 163840 for A/C) | None | Runs and analyses |
| E2 | Second-tier D, E, F | None | Only on separate approval |

## Step 3e: closure of the initial 14-day experiment (December 6, 2026; user-accepted)

- The user accepted the 200-draw seed-42 results (commit `e8ee46a`) and the reconciled exact primary input p99 of 50,806,817 tokens/minute under the approved order-statistic convention `x_(ceil(0.99n))`.
- The original convergence assessment is preserved exactly. All 36 outcomes pass the documented rule for the 175→200 comparison. All 36 fail the 100→200 comparison, because the SE component depends mechanically on sample size (about 41.4% even with an unchanged SD). It is **not** true that every comparison satisfies the original rule.
- Decision: the 200-draw results are accepted as sufficiently stable and precise for this research stage despite that identified limitation of the original criterion. No further draws will be run for the existing 14-day experiment.
- The improved convergence criterion proposed in Step 3d remains a prospective proposal. It must be approved before any expanded-window empirical experiment, and it is not applied retroactively to the completed experiment.

## Step 4a: Gate A metadata-only footer inspection (December 6, 2026; approved)

### Access performed (exactly as authorized)

- The existing capped reader `read_remote_parquet_metadata` (1 MiB footer cap; response status 206 and exact `Content-Range` validated before any body is read) was called through `map_shard_row_groups` for shards 2–6 at pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`. File sizes came from one Hugging Face `paths-info` JSON request. No row-group data, column pages, full shards, or request records were requested.
- HTTP requests, all successful, with no retries:
  - **`paths-info`:** 1 `POST` → 200, 1,631-byte JSON body.
  - **Footer reads:** 10 range `GET` → 206, a trailer (8 bytes) plus a footer for each of the 5 shards. All were served after a redirect from `huggingface.co` to `us.aws.cdn.hf.co`; redirect bodies were not read.
  - **Footer sizes:** 223,765 / 223,440 / 223,123 / 222,841 / 222,731 bytes for shards 2–6.
  - **Total:** 1,117,571 response-body bytes (about 1.07 MiB) over 7.8 s. This is a body-byte count at the client, not a socket measurement, and is within the expected under-1.5 MB.
- Provenance (Git-excluded): `outputs/step_4_gate_a_footer_metadata.json`, SHA-256 `45cc8ece196d7d8e1ae5286d2308fa011c39721e39d023ad15cc07232865aff0`. It contains:
  - the full per-request HTTP log;
  - the `paths-info` response, including LFS SHA-256 values;
  - per-row-group row counts, `started_at` and `rehash_round` min/max, null counts, and the compressed size of every column;
  - the embedded source of the one-off inspection script (SHA-256 `e847b440…3a62`; its working copy lived only in the session scratchpad).
- **Consistency check:** shard 2's seven-column projection over row groups 0–106 re-derives to exactly 856,600,991 bytes, matching Step 2. The schema of every inspected shard is identical to the existing 12-field source schema.

### Footer facts (metadata, not row-level)

| Shard | File bytes | Rows | Row groups | `started_at` min → max (normalized) | `rehash_round` per row group | 12-column compressed bytes |
|---|---|---|---|---|---|---|
| 2 | 2,222,653,260 | 136,200,192 | 136 | 02-02 12:16:14.315847 → 02-14 11:57:47.642273 | all 1/1 | 2,218,960,687 |
| 3 | 2,251,570,299 | 136,198,905 | 136 | 02-14 11:57:47.647687 → 02-24 15:09:13.470226 | RG 0–84: 1/1; **RG 85: 1/2 (mixed)**; RG 86–135: 2/2 | 2,247,889,982 |
| 4 | 2,249,102,646 | 136,200,192 | 136 | 02-24 15:09:13.470257 → 03-05 20:09:06.802450 | all 2/2 | 2,245,435,432 |
| 5 | 2,207,694,141 | 136,200,192 | 136 | 03-05 20:09:06.802725 → 03-13 11:23:09.617774 | all 2/2 | 2,204,034,629 |
| 6 | 2,131,877,022 | 136,200,192 | 136 | 03-13 11:23:09.619876 → 03-19 23:57:02.398423 | all 2/2 | 2,128,207,033 |

- In every shard, row-group timestamp minima are ordered and no row-group ranges overlap. No timestamp or round statistics are missing. The largest gap between adjacent row groups is 0.036 s. `rehash_round`, `user_id`, `chute_id` and `started_at` report zero nulls. `ct` is null in every row, as before.
- All-chute row density keeps rising: about 11.4M (shard 2), 13.4M, 14.8M, 17.8M and 20.9M (shard 6) rows per normalized day. Compressed size is 15.6–16.5 bytes per row for the 12 columns.

### Round compatibility: verified, ambiguous, and unknown

- **Verified round-1-only by metadata:** `[1970-01-01 00:00:00, 1970-02-20 19:36:14.222776]`. That is every row group of shards 0–2 and shard 3 row groups 0–84; all report min/max 1/1 and are ordered with no overlaps.
- **Mixed and ambiguous:** shard 3 row group 85, `[1970-02-20 19:36:14.224330, 21:26:10.887196]`, 1,000,185 rows, with `rehash_round` min 1 and max 2. Footer min/max statistics do **not** identify the exact transition timestamp. They also cannot show whether round-1 and round-2 rows interleave in time within this row group. The exact transition is unknown, but it lies within this ~1 h 50 min interval.
- **Verified round-2-only by metadata:** `[1970-02-20 21:26:10.889931, 1970-03-19 23:57:02.398423]`, i.e. shard 3 row groups 86–135 and shards 4–6. These contain no round-1 rows by their statistics.
- **Not established by metadata:** DeepSeek-V3-0324 chute coverage in any interval after `1970-02-12`. Footer `chute_id` statistics cannot show coverage. Also not established: round extents beyond shard 6.
- All of these are writer-produced Parquet statistics. They are not row-level checks.

### Predetermined window rule: outcome (stop)

- The last whole normalized day entirely within verified round 1 is `[1970-02-19, 1970-02-20)`. Extending forward from the pilot, round 1 has only `[1970-02-12, 1970-02-20)` (8 whole days) after W1, giving 22 whole days from `1970-01-29`.
- The 42-day window `[01-29, 03-12)` is **incompatible**: it crosses into round 2 from about 02-20 and would join different identity spaces.
- The next multiple of 14, the 28-day `[01-29, 02-26)`, is also incompatible. The longest compatible multiple of 14 is therefore the existing 14-day window alone, which is under the 28-day minimum. **Rule outcome: stop.** No round-1 expansion window is selected.
- **No further verification is needed for this decision.** Even the most favorable reading of the ambiguous row group (round 1 through 02-20 21:26:10.887196) ends round 1 well before 02-26. Pinning the exact transition would take a row-level read of shard 3 row group 85's `started_at` and `rehash_round` column chunks (2,504,428 compressed bytes). That is optional, not needed, and not requested.
- The original 28-day baseline `[1970-01-01, 1970-01-29)` and W1 `[1970-01-29, 1970-02-12)` are unaffected and lie wholly in verified round 1. No boundary was chosen from demand or randomization outcomes, and no identities were combined across rounds.
- **Correction to the Step 4 proposal:** its estimate that the extension "most plausibly" needed shards 3–5 within round 1 was based on a round-1 extent that metadata now contradicts. The 42-day plan, the W2/W3 replications and all of its round-1 resource estimates are superseded. The proposal text is kept above as a record.

### Exact projections for intervals that are informational or require approval

These are exact sums of compressed column-chunk sizes over every row group overlapping each interval. HTTP transfer is estimated at 1.00–1.28× that, from prior header-to-projection ratios, since boundary row groups are read whole. Selected-model request counts cannot be derived from footers.

| Interval | Round (metadata) | Overlapping row groups | All-chute rows in those row groups | Exact 12-column compressed bytes | Estimated HTTP | Status |
|---|---|---|---|---|---|---|
| `[02-12, 02-20)` round-1 remainder | 1 only | shard 2 RG 106–135; shard 3 RG 0–74 (105) | 105,154,560 | 1,728,395,488 | 1.73–2.21 GB | Fails the rule (8 days); informational only |
| `[02-21, 03-07)`, 14 days, first whole round-2 days | 2 only | shard 3 RG 87–135; shard 4 RG 0–135; shard 5 RG 0–17 (203) | 203,298,816 | 3,364,454,219 | 3.36–4.31 GB | Option C below: needs a methodology change (no 28-day same-round baseline) |
| `[03-07, 03-19)`, 12 days | 2 only | shard 5 RG 17–135; shard 6 RG 0–118 (238) | 238,350,336 | 3,772,314,363 | 3.77–4.83 GB | Partial; shown only for the density trend |

### Options for the next gate (none executed; user decision required)

- **A. Close expansion and keep only W1.** No further remote access. Later stages use W1 alone, with window-level uncertainty acknowledged as unquantified.
- **B. Independent round-2 replication under the original selection rule (recommended for approval).** The first whole round-2 day is `1970-02-21`. The earliest day-aligned 14-day window with 28 preceding same-round days is `[1970-03-21, 1970-04-04)`, with reserved baseline `[1970-02-21, 1970-03-21)`. Shard 6 ends 03-19 23:57, so this needs **Gate A2**: footers of shards 7–10 (and 11 only if shard 10 ends before 04-04), using the same capped reader, about 0.9–1.1 MB. Gate A2 would confirm round 2 covers through 04-04 and give exact row groups and bytes. At 21–30M rows/day the 14-day window would need about 3 shards: an estimated 4.6–7.0 GB compressed and 4.6–9.0 GB HTTP, to be replaced by exact figures after A2.
  - Identities in round 2 are a separate space. Round-2 results are a replication across rounds and must never be joined with W1 accounts.
  - DeepSeek-V3-0324 coverage in round 2 is unverified. The per-day coverage check and zero-request-day stop condition stay in force for any later acquisition.
- **C. Round-2 window without the 28-day baseline:** `[02-21, 03-07)`. Exact metadata projection is 3,364,454,219 bytes. It needs no more metadata but changes the approved selection rule, so it needs explicit approval.

### Resource feasibility for a later round-2 window (B or C; estimates)

- Validation runs in 7-day blocks. W1's 103.4M selected rows peaked at 23.83 GB of temporary disk. If the selected-model share of a round-2 window is similar (unknown), rows would be about 1.4–3× W1. Monolithic validation would then exceed the 30 GB planning limit, while 7-day blocks are expected to stay at or under about 24 GB. The 30 GB limit stays feasible only with block-wise validation; this is confirmed only once real row counts are known.
- Peak memory: 2.3–2.6 GB RSS under the 2 GB DuckDB cap with one thread, which has been the controlling limit in all prior steps.
- Local source: 16.3 bytes per selected row. For example, 150–300M selected rows would be 2.4–4.9 GB.
- Derivatives for the required primary (131072) cap, the 163840 sensitivity and offered demand: about 1.2–2.5 GB.
- Extraction: 10–30 min. Validation: 15–40 min.
- Free disk is about 213 GB.

### Unchanged constraints

No trace records, row-level remote queries, request-level source access, filtering, randomization implementation, expanded-window experiments, cache estimation, throughput research, or GPU capacity work were performed. All existing empirical artifacts, the pilot outputs, the source data and the reference documents are unchanged.

## Step 4b: Gate A2 round-2 feasibility inspection (December 6, 2026; approved)

The user accepted Gate A and approved stopping the round-1 forward expansion. The existing 14-day round-1 experiment, its baseline, every empirical artifact and the 200-draw results are preserved unchanged. Option B (an independent round-2 observation) was favored in principle, refined to ask whether round 2 supports a longer window. Round 2 has its own account-ID space. Any round-2 experiment is independent; no individual identities are matched, merged or inferred across rounds, and only aggregate results may later be compared as separate historical observations.

### Access performed

- Code: `scripts/inspect_trace_footers.py` (committed; SHA-256 `115e878c…24e7`) generalizes the Gate A one-off script without changing its access logic. It reuses `read_remote_parquet_metadata` through `map_shard_row_groups` (1 MiB cap; status 206 and exact `Content-Range` validated before any body read), logs every request, refuses to run without `--confirm-approved-metadata-access`, writes only to a new `.json` directly under the Git-excluded `outputs/`, and never overwrites.
- Shards inspected: 7, 8, 9 and 10 at pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`. Shard 11 was **not** inspected: shard 10 already extends past the end of both the 14-day and the 28-day candidate windows, so it was not needed for the first candidate window.
- HTTP requests, all successful, no retries:
  - 1 `paths-info` `POST` → 200, 1,305-byte JSON body.
  - 8 range `GET` → 206: an 8-byte trailer plus a footer per shard, all redirected to `us.aws.cdn.hf.co`. Footers were 222,790 / 222,909 / 222,569 / 222,897 bytes for shards 7–10.
  - Total: 892,502 response-body bytes. Combined with Gate A, 2,010,073 bytes of metadata across both gates.
  - No row data, column pages, full shards or request records were requested.
- Provenance (Git-excluded): `outputs/step_4_gate_a2_footer_metadata.json`, SHA-256 `b7b7b9e01bb423987a3f3a523eaea7c9d9265ba51ba1106cf7c976f309b37bbc`. It holds the full HTTP log, the `paths-info` response with LFS SHA-256 values, per-row-group statistics and compressed column sizes, and the embedded script source (matching the committed script's hash).

### Footer facts (metadata only)

| Shard | File bytes | Rows | Row groups | `started_at` min → max (normalized) | `rehash_round` per row group | All-chute rows/day | 12-column B/row |
|---|---|---|---|---|---|---|---|
| 7 | 2,099,391,824 | 136,200,527 | 136 | 03-19 23:57:02.399261 → 03-26 11:04:23.512756 | all 2/2 | 21.07M | 15.39 |
| 8 | 2,079,120,444 | 136,200,192 | 136 | 03-26 11:04:23.518619 → 04-03 03:29:36.765080 | all 2/2 | 17.72M | 15.24 |
| 9 | 2,039,267,896 | 136,200,192 | 136 | 04-03 03:29:36.765454 → 04-11 11:19:10.076606 | all 2/2 | 16.36M | 14.95 |
| 10 | 2,072,336,081 | 136,200,192 | 136 | 04-11 11:19:10.079633 → 04-19 16:28:13.553219 | all 2/2 | 16.58M | 15.19 |

- In every shard, row-group timestamp minima are ordered, no ranges overlap and no statistics are missing; the largest gap between adjacent row groups is 0.040 s. No mixed-round row group exists in shards 4–10.
- All-chute traffic density is **not** monotone. It rose from about 11.4M rows/day (shard 2) to about 21.1M (shard 7), then fell to about 16.4–16.6M (shards 9–10). Estimates below therefore use the measured density of each overlapping row group, not linear scaling from round 1.
- Footer null counts for `it` (all chutes, not the selected model) fall from 23.3M in shard 7 to 9.2–9.9M in shards 9–10. This is a metadata observation only and says nothing about the selected model.

### Candidate-window feasibility (round 2)

The round-2-only interval established by metadata is now `[1970-02-20 21:26:10.889931, 1970-04-19 16:28:13.553219]`, covering shard 3 row groups 86–135 and shards 4–10, all with `rehash_round` min/max 2/2. These are writer-produced statistics, not row-level checks.

| Interval (normalized, half-open) | Status | Overlapping row groups | All-chute rows in those row groups | Exact 12-column compressed bytes | Conservative HTTP (×1.28) |
|---|---|---|---|---|---|
| Baseline `[02-21, 03-21)` (reserved, not read) | **Verified round 2 only** | shard 3 RG 87–135; shards 4–6; shard 7 RG 0–18 (476) | 476,700,672 | 7,697,903,173 | — (not to be acquired) |
| 14 days `[03-21, 04-04)` | **Verified round 2 only** | shard 7 RG 18–135; shard 8 RG 0–135; shard 9 RG 0–11 (266) | 266,391,887 | 4,062,756,710 | 5.20 GB |
| 28 days `[03-21, 04-18)` | **Verified round 2 only** | shard 7 RG 18–135; shards 8–9; shard 10 RG 0–108 (499) | 499,734,863 | 7,577,449,438 | 9.70 GB |
| 42 days `[03-21, 05-02)` | **Unverified** (metadata ends 04-19 16:28:13) | the above plus shard 10 RG 109–135 and later shards | — | — | — |

- No candidate is incompatible on current metadata. The 42-day window is unverified only because the footers inspected so far end at 04-19 16:28. A round-3 transition, or any other change, before 05-02 cannot be ruled out.
- The baseline lies before the earliest window start, entirely in round-2-only row groups, and starts after the mixed round-1/round-2 row group (shard 3 RG 85, ending 02-20 21:26:10.887196). No transition timestamp was inferred from mixed statistics.
- Selected-model (DeepSeek-V3-0324) coverage in round 2 is **not** established by metadata. Footer `chute_id` statistics cannot show it. The per-day coverage check and the stop condition for any zero-request day stay mandatory for acquisition.

**Additional metadata needed to verify the 42-day window (not accessed; approval required):** footers of shards 11 and 12, and of shard 13 only if shard 12's maximum `started_at` is before `1970-05-02`. The remaining ~12.3 days at the measured 16.4–21.1M rows/day is about 200–260M rows, roughly 1.5–1.9 shards. Expected transfer is about 0.45 MB (one `paths-info` call plus about 223 KB per footer), at most about 0.67 MB including shard 13, with a hard cap of 1 MiB per footer.

### Replication versus longer-window robustness

- The first 14 days of any longer round-2 window are exactly `[03-21, 04-04)`, the window the original selection rule picks in round 2. A 28- or 42-day window therefore **contains** the 14-day replication as its first block. Choosing a longer window gives up no replication; it only adds acquisition and processing cost.
- 28 days give two whole 14-day blocks (one replication plus a second within-round block) and four whole 7-day blocks. That is enough for weekly-periodicity, shared-growth and account-alignment analysis over four weeks, but with only two 14-day blocks.
- 42 days give three 14-day blocks and six weeks: better leverage on weekly periodicity and trend, and the same design proposed for round 1.

**Recommendation (cost- and metadata-based, not outcome-based):** prefer the longest verified window that preserves the baseline within round 2.

- Approve **Gate A3** (shards 11–12, and 13 only if needed; about 0.45–0.67 MB) to verify the 42-day window before any acquisition.
- If metadata shows round 2 covers `[03-21, 05-02)` and the resource estimates below stay feasible, select 42 days. Otherwise select the verified 28-day window `[03-21, 04-18)`.
- Both outcomes are fixed now by this rule.
- If Gate A3 is declined, the 28-day window is the recommended feasible choice. A bare 14-day replication would cost about 54% of the 28-day acquisition but forgo all longer-window robustness. A later round would require new round-boundary inspection and is not recommended unless round 2 fails the coverage check.

### Acquisition and processing estimates

- **Exact (metadata):** row groups, all-chute rows and compressed 12-column bytes, as in the table above.
- **HTTP:** estimated at 1.00–1.28× the exact bytes, because boundary row groups are read whole and the previously observed header-to-projection ratio was up to 1.28.
- **Selected-model requests:** pure estimate. The scenario uses the W1 selected-model share of 70% of all-chute rows as an upper scenario and 35% as an illustrative lower scenario. Actual coverage could be lower, including zero, which would trigger the stop rule.
- **Scaling anchors:** W1 measurements (16.3 B per selected source row; derivatives about 5.4 B per request for each token scenario and 1.7 B per request for offered demand; validation 493.5 s and 23.83 GB peak temporary disk for 103.4M rows; five-scenario filtering 881 s; four-experiment draws 5.25 s at 50.0M account-minute rows and 20,160 minutes; 2.29–2.46 GB RSS under the 2 GB DuckDB cap).

| Quantity | 14 days `[03-21, 04-04)` | 28 days `[03-21, 04-18)` | 42 days (unverified; estimate) |
|---|---|---|---|
| Shards / row groups | 7 (18–135), 8, 9 (0–11); 266 | 7 (18–135), 8, 9, 10 (0–108); 499 | adds shard 10 (109–135), 11, likely 12; ~700–760 |
| Exact compressed 12-column bytes | 4,062,756,710 | 7,577,449,438 | est. 10.6–11.6 GB |
| HTTP (×1.00–1.28) | 4.06–5.20 GB | 7.58–9.70 GB | est. 10.6–14.8 GB |
| Selected-model requests (estimate) | 93–186M | 175–350M | 245–520M |
| New local source Parquet | 1.5–3.0 GB | 2.9–5.7 GB | 4.0–8.5 GB |
| Required derivatives (131072, 163840, offered) | 1.2–2.3 GB | 2.2–4.4 GB | 3.1–6.5 GB |
| Extraction time (W1 rate 11.3 MB/s, network-variable) | 6–20 min | 11–40 min | 16–60 min |
| Local validation | 8–15 min | 14–28 min | 20–42 min |
| Filtering, three required scenarios | 8–16 min | 15–30 min | 21–45 min |
| Randomization, 200 draws × four experiments | 20–40 min | 35–65 min | 55–100 min |
| Total new persistent storage (incl. runs) | 3–7 GB | 6–12 GB | 9–17 GB |

- **Block structure:** extract, validate and filter in **7-day blocks**, aligned at normalized midnights from `1970-03-21`, each with its own durable manifest and completion marker after validation. Exact 28-day weekly projections are 2,261,962,173; 1,816,721,524; 1,765,678,531; and 1,779,355,526 bytes (147, 120, 118 and 117 row groups). Their sum exceeds the single 28-day projection by 46.3 MB, because the three boundary row groups are read twice. That is the price of block-level durability.
- **Temporary disk:** an estimated 41–103M selected rows per 7-day block keeps each block's validation at or under the 23.83 GB W1 peak, within the 30 GB planning limit. Monolithic 28- or 42-day validation could exceed it. If any block's selected-row count exceeds about 110M, that block is split into 3–4-day sub-blocks; account-minutes never cross a midnight boundary, so the split is lossless. Extraction by direct `COPY` measured zero temporary disk.
- **Memory:** 2.3–2.6 GB RSS expected under the unchanged one-thread, 2 GB DuckDB cap. Longer randomization vectors (40,320 or 60,480 minutes) add only kilobytes, but larger derivatives raise the chance that DuckDB spills to disk within the same 30 GB cap.
- **Execution:** checkpointed processing, run-identity files and durable status records as in Step 3b. The randomization code still needs the 14-day generalization recorded in Step 4 §7 before any longer-window run. That implementation is not authorized.
- **Free capacity:** about 213 GB of disk and 16 GiB of RAM, sufficient for every option.

### Limitations

- Round extents are established by Parquet statistics, not by rows.
- The 42-day window and any round-3 timing are unverified.
- Selected-model coverage, request counts and token-validity profiles in round 2 are unknown.
- HTTP volume is estimated, not measured at the socket.
- Normalized timestamps are not verified historical calendar dates, and weekday identity remains unknown.

No trace records, row-level queries, filtering, randomization, throughput, cache or GPU work was performed.

## Step 4c: Gate A3 42-day feasibility and proposed round-2 acquisition plan (December 6, 2026; Gate A3 approved; acquisition pending approval)

The user accepted Gate A2 and approved inspection of shards 11–12, with shard 13 only if shard 12 ended before `1970-05-02`. All earlier artifacts are unchanged: round-1 empirical outputs, the 200-draw experiment, the Gate A/A2 metadata files and the reference documents. All timestamps are normalized, not verified calendar dates.

### Access performed

- Same committed script `scripts/inspect_trace_footers.py` (unchanged, SHA-256 `115e878c…24e7`), the explicit approval flag, pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`, the capped reader (1 MiB) and full HTTP logging.
- Requests, all successful with no retries:
  - 1 `paths-info` `POST` → 200 (653-byte JSON body);
  - 4 range `GET` → 206, redirected to `us.aws.cdn.hf.co`: 8-byte trailers plus footers of 222,910 bytes (shard 11) and 223,279 bytes (shard 12).
- Total: 446,858 response-body bytes, within the ~0.45 MB expectation. Cumulative metadata over Gates A–A3: 2,456,931 bytes.
- **Shard 13 was not inspected.** Shard 12 ends `1970-05-06 03:15:11`, after the window boundary.
- No row data, column pages, full shards or request records were requested.
- Provenance (Git-excluded): `outputs/step_4_gate_a3_footer_metadata.json`, SHA-256 `7ad5a6337dc874f89ca34be5bfe638aca6215fa152183f40e617859e4a6b16a0`. It holds the HTTP log, the `paths-info` response, per-row-group statistics and sizes, and the embedded script source.

### Footer facts

| Shard | File bytes | Rows | Row groups | `started_at` min → max | `rehash_round` | All-chute rows/day | 12-column bytes |
|---|---|---|---|---|---|---|---|
| 11 | 2,076,762,860 | 136,200,378 | 136 | 04-19 16:28:13.558118 → 04-27 23:48:43.446303 | all 2/2 | 16.40M | 2,073,078,018 |
| 12 | 2,104,015,858 | 136,200,192 | 136 | 04-27 23:48:43.450769 → 05-06 03:15:11.035681 | all 2/2 | 16.73M | 2,100,346,628 |

- Both shards have ordered, nonoverlapping row groups with complete statistics. The schema is identical to the approved 12-field source schema. All gaps between shards 2–12 are under 6 ms.
- **No mixed-round row group exists anywhere in shards 4–12.** The only mixed group seen is shard 3 RG 85, before the baseline.

### 42-day compatibility (metadata-verified)

- The round-2-only interval by footer statistics is now `[1970-02-20 21:26:10.889931, 1970-05-06 03:15:11.035681]`.
- **Baseline** `[1970-02-21, 1970-03-21)` and the **42-day window** `[1970-03-21, 1970-05-02)` both lie entirely inside it. All 727 window-overlapping row groups report `rehash_round` min/max 2/2.
- No transition was inferred from mixed statistics; none was needed. These are writer-produced Parquet statistics, not row-level checks.
- **Rule outcome:** the 42-day window is verified round-2-compatible and its resources are feasible (below), so it is **recommended**. The verified 28-day window `[03-21, 04-18)` remains the fallback. The first 14 days `[03-21, 04-04)` remain the directly comparable replication under the original selection rule. No boundary was chosen from demand patterns or expected results.
- Round-2 account IDs are a separate identity space. Any round-2 experiment is independent of round 1, with no matching, merging or inference of individual identities across rounds.
- **Still unverified:** DeepSeek-V3-0324 coverage on any round-2 day. Aggregate row counts and round statistics do not establish it.

### Exact acquisition scope (metadata) and the 42- versus 28-day increment

| Unit | Interval | Row groups (shard: RG range) | All-chute rows in those row groups | Exact 12-column compressed bytes |
|---|---|---|---|---|
| 42-day window | `[03-21, 05-02)` | 7: 18–135; 8–11: all; 12: 0–64 (727) | 728,070,665 | **11,063,646,933** |
| 28-day window | `[03-21, 04-18)` | 7: 18–135; 8, 9; 10: 0–108 (499) | 499,734,863 | 7,577,449,438 |
| Increment for 42 days | — | +228 | +228,335,802 | **+3,486,197,495 (+46.0%)** |
| 14-day block 1 | `[03-21, 04-04)` | 7: 18–135; 8; 9: 0–11 (266) | 266,391,887 | 4,062,756,710 |
| 14-day block 2 | `[04-04, 04-18)` | 9: 11–135; 10: 0–108 (234) | 234,344,448 | 3,529,913,881 |
| 14-day block 3 | `[04-18, 05-02)` | 10: 108–135; 11; 12: 0–64 (229) | 229,337,274 | 3,501,506,569 |
| Week 1 | `[03-21, 03-28)` | 7: 18–135; 8: 0–28 (147) | 147,216,719 | 2,261,962,173 |
| Week 2 | `[03-28, 04-04)` | 8: 28–135; 9: 0–11 (120) | 120,176,640 | 1,816,721,524 |
| Week 3 | `[04-04, 04-11)` | 9: 11–128 (118) | 118,173,696 | 1,765,678,531 |
| Week 4 | `[04-11, 04-18)` | 9: 128–135; 10: 0–108 (117) | 117,172,224 | 1,779,355,526 |
| Week 5 | `[04-18, 04-25)` | 10: 108–135; 11: 0–87 (116) | 116,170,938 | 1,756,141,492 |
| Week 6 | `[04-25, 05-02)` | 11: 87–135; 12: 0–64 (114) | 114,167,808 | 1,760,134,332 |

- All-chute traffic density across the window is not monotone: about 21.0M rows/day in week 1, then 17.2, 16.9, 16.7, 16.6 and 16.3M. Estimates below use these measured per-week densities.
- **Boundary rereads:** extracting in seven 7-day blocks reads five row groups twice: shard 8 RG 28, shard 9 RG 11 and RG 128, shard 10 RG 108, and shard 11 RG 87. The six weekly projections sum to 11,139,993,578 bytes, which is **+76,346,645 bytes (+0.69%)** over the single-pass 42-day projection.
- Shard 7 RG 18 straddles the baseline/window boundary. Its pre-`03-21` rows are transferred but filtered out and never retained, so the baseline remains reserved and unacquired.

### Resource estimates for the recommended 42-day window

- **Exact:** the bytes above.
- **Conservative HTTP:** ×1.28 is the largest header-to-projection ratio observed so far; ×1.00 is the low end.
- **Selected-model requests: estimates only.** Two scenarios: 70% of all-chute rows (the W1 share, upper) and 35% (illustrative lower). Actual coverage could be lower, including a stop-triggering zero.
- **Execution anchors (W1 measurements):**
  - 16.3 B per selected source row;
  - derivative about 5.2–5.4 B per scoped request per token scenario, offered demand about 1.7 B per request;
  - validation 4.8 s and about 0.23 GB peak temporary disk per million selected rows (493.5 s and 23.83 GB for 103.4M rows);
  - filtering 881 s for five scenarios;
  - draws 5.25 s for four experiments over 50.0M account-minute rows;
  - RSS 2.29–2.46 GB under the 2 GB, one-thread DuckDB setting.

| Quantity | 42 days (recommended) | 28 days (fallback) | 42 − 28 increment |
|---|---|---|---|
| Exact compressed bytes (seven-day-block total) | 11,139,993,578 | 7,623,717,754 | +3,516,275,824 |
| HTTP estimate (×1.00–1.28) | 11.14–14.26 GB | 7.62–9.76 GB | +3.5–4.5 GB |
| Selected-model requests (estimate) | 255–510M (week 1: 52–103M; weeks 2–6: 40–84M each) | 175–350M | +80–160M |
| New immutable source Parquet (six or four weekly files) | 4.2–8.3 GB | 2.9–5.7 GB | +1.3–2.6 GB |
| Required derivatives (131072, 163840, offered) | 3.1–6.4 GB | 2.2–4.4 GB | +0.9–2.0 GB |
| Run directories (minimal robustness set) | about 2 GB | about 1.3 GB | +0.7 GB |
| **Total new persistent storage** | **about 9–17 GB** | about 6–11 GB | +3–6 GB |
| Temporary disk | ≤ about 24 GB per seven-day block (upper-scenario week 1 ≈ W1's 103M rows); extraction `COPY` measured about 0; 30 GB cap retained | same | none per block |
| Peak process memory | 2.3–2.6 GB RSS (2 GB DuckDB cap, one thread) | same | none |
| Extraction (network-variable; W1 read rate about 11.3 MB/s) | 16–60 min total, about 3–10 min per block | 11–40 min | +5–20 min |
| Local validation | 20–41 min | 14–28 min | +6–13 min |
| Filtering (three required scenarios) | 25–70 min | 17–47 min | +8–23 min |
| Randomization (minimal set, 200 draws each) | about 2–4 h single-threaded | about 1.3–2.6 h | +0.7–1.4 h |

- **Feasibility:** about 213 GB free disk and 16 GiB RAM. Every seven-day block stays within the 30 GB temporary-disk limit at the upper selected-row scenario.
- **Split rule:** if a block's realized selected-row count exceeds about 110M, its validation and filtering split into 3–4-day sub-blocks at normalized midnights. This is lossless because account-minutes never cross midnight. The split depends on resources only, never on demand content.
- The 42-day choice therefore costs about 46% more transfer, about 3–6 GB more storage and roughly 50% more compute than 28 days. In exchange it gives three 14-day replication blocks and six whole weeks instead of two and four.

### Proposed staged acquisition sequence (not executed; requires approval)

**Gate B0, before any record access:**
- commit a locked plan, `plans/step_5_round2_42day_extract_plan.json`, containing:
  - revision, chute `154ad01c-a431-5744-83c8-651215124360` and `rehash_round = 2`;
  - the six weekly half-open intervals, with each block's exact shard/row-group list and projected bytes;
  - the unchanged 12-field projection;
  - a per-block HTTP review threshold (about 1.28× the block projection);
  - expected schema;
- generalize the existing full-extract runner into a block-wise checkpointed extractor;
- synthetic tests only: interruption, partial file, checksum mismatch, resume.

**Gate B1, extraction in six seven-day blocks, in order:**
- Each block runs in its own child or process. It writes to a temporary directory by direct `COPY`, preserves every returned value unchanged, and captures the DuckDB profile and the HTTP log.
- Each block then gets a full read-back validation, a manifest, and a `COMPLETE` marker written **only after** validation. The block directory is then atomically renamed into place.
- Completed block sources are immutable thereafter.
- **Resume:** on restart, a block with a valid `COMPLETE` marker, matching run identity and matching SHA-256 is skipped and never redownloaded. Any block without one is quarantined and only that block is re-extracted. The cost of an interruption is therefore at most one block, about 1.8–2.3 GB.
- **Block validation:**
  - the schema is identical to the round-1 source;
  - every row satisfies the chute, round-2 and block-interval predicates;
  - no duplicate `invocation_id`, within the block and, after all blocks finish, across blocks (DuckDB anti-join under the 2 GB / 30 GB limits);
  - token null and validity profiles are reported;
  - per-normalized-day scoped requests, valid and invalid-account requests and distinct accounts are reported, summing exactly to block totals.
- **Stop condition:** any day in the 42-day window with zero scoped requests for the selected chute pauses everything before filtering. Validated blocks are retained, and the issue is reported for a decision. A round inconsistency or a materially different validity profile also triggers a report.

**Gate B2, derivatives, block-wise and with the existing definitions unchanged:**
- valid account; `it`/`ot` non-null, finite, non-negative and integer-valued;
- primary `it <= 131072`; required sensitivity `it <= 163840`;
- offered demand counts every scoped invocation.

Conservation is checked exactly per block and per day: offered equals scoped source rows; included plus each exclusion reason equals scoped; derivative token sums equal included request sums. The 42-day derivative is the concatenation of disjoint block derivatives, and its totals must equal the sum of the block totals. Source files are never modified. Optional caps (128000, 256000, no-cap) are deferred.

**Gate B3, randomization:** only after separate approval of:
- the 42-day code generalization, with the 14-day path proven byte-identical on round-1 draws;
- predeclared seeds (proposed: 5201, 5202 and 5203 for 14-day blocks 1–3; 5242 for 42-day designs);
- the improved Monte Carlo convergence criterion, which remains pending prospective approval.

### Experimental design retained (not implemented)

**Minimal set:**
- demand-trend and account-concentration diagnostics per day, week and 14-day block;
- independent replications in the three nonoverlapping 14-day blocks with the four existing experiments (whole-day, top-10 fixed, random-minute, within-week per 7-day half), so each is directly comparable to round-1 W1;
- full 42-day whole-day rotation (U{0..41} days);
- 42-day within-week rotation per 7-day block, preserving each account's weekly totals;
- the required 163840 sensitivity for the replications' whole-day and within-week experiments and for the 42-day within-week design.

**Rules:**
- Eligibility, ascending `user_id` order and top-10 ranking are computed within each analysis window in round 2.
- Exact order statistics: `x_(19959)` per 14 days, `x_(59876)` per 42 days, `x_(9980)` per 7 days.

**Deferred:** weekly-phase offsets, 42-day random-minute and 42-day top-10 fixed.

Replication across blocks and rounds (aggregate comparison only) is reported separately from Monte Carlo error.

### Limitations

- Round compatibility rests on footer statistics.
- Selected-model coverage, request counts, token validity and account structure in round 2 are unknown until block validation.
- HTTP volume is estimated, not socket-measured.
- Timings scale from single round-1 runs and depend on network and disk.
- Weekday identity remains unknown.

No trace records, row-level queries, filtering, randomization code changes, experiments, cache, throughput or GPU work were performed.

## Step 5 B0: locked 42-day round-2 acquisition plan and block-wise extractor (December 6, 2026; B0 approved; B1 pending approval)

### Approved scope

- The user approved the **42-day round-2 observation window** `[1970-03-21 00:00, 1970-05-02 00:00)`.
  - The verified 28-day window `[1970-03-21, 1970-04-18)` remains the fallback if material feasibility problems arise.
  - The first 14 days `[1970-03-21, 1970-04-04)` remain the replication directly comparable to round-1 W1.
  - The baseline `[1970-02-21, 1970-03-21)` is preserved and **not** acquired.
- All timestamps are normalized, not verified calendar dates. Round-2 identities are never matched, merged or inferred against round 1.
- B0 covered planning, engineering and synthetic tests only: no remote access, no metadata inspection, no trace records. B1, B2 and B3 remain separately gated.

### Locked plan and fingerprint

- **Plan file:** `plans/step_5_round2_42day_extract_plan.json` (committed), SHA-256 `1db5e8804751da0b9e26b6a0d07969b0dfb42ff1bfddd833e350ba4ee495a3eb`.
- **Generation:** `scripts/build_step_5_round2_extract_plan.py`, local only. It reads the three Git-excluded Gate manifests after checking their documented SHA-256 values. The output is canonical JSON, and the builder refuses to overwrite a plan with different bytes. Regeneration was checked to be byte-identical.
- **Contents:**
  - pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`; chute `154ad01c-a431-5744-83c8-651215124360`; `rehash_round = 2`;
  - the 12 fields with their expected Arrow types, and the field definitions (`invocation_id` uniqueness; account validity; `it`/`ot`/`ct` validity = non-null, finite, ≥ 0, integer-valued; 131072/163840 counted diagnostically only);
  - an extraction predicate with no token filtering;
  - shard sizes, LFS SHA-256 values and row-group counts;
  - a 729-row row-group table: the 727 overlapping row groups plus the adjacent non-overlapping row group on each edge (7:17 and 12:65), included to show the footer metadata reaches both window edges;
  - six blocks; separately labelled exact and estimated quantities; and the proposed limits.
- **Verification before execution:**
  1. The launcher's constant `LOCKED_PLAN_SHA256` must equal the file's SHA-256, otherwise the run is refused.
  2. `verify_plan` recomputes, from the plan's own row-group table:
     - tiling of the window into contiguous blocks;
     - each block's row groups, shards, bytes and rereads;
     - round purity of every overlapping row group;
     - all estimates and reconciliation totals.
  3. The launcher additionally asserts the Gate A3 totals.
  4. The run identity records the plan SHA-256, the implementation fingerprint (SHA-256 of `src/blockwise_extraction.py`) and the DuckDB/PyArrow versions and settings. Any change is rejected on resume.

**Reconciliation against Gate A3 (exact, metadata):**
- 727 unique overlapping row groups;
- 11,063,646,933 single-pass bytes;
- 11,139,993,578 bytes across the six blocks;
- 76,346,645 boundary-reread bytes, from five row groups: 8:28, 9:11, 9:128, 10:108 and 11:87.

All match.

| Block | Interval | Row groups (shard: RG) | Count | Exact bytes | Reread from previous | Selected requests (estimate) | HTTP (estimate) | Local source (estimate) | Temp high (estimate) |
|---|---|---|---|---|---|---|---|---|---|
| b1 | `[03-21, 03-28)` | 7: 18–135; 8: 0–28 | 147 | 2,261,962,173 | — | 51.5–103.1M | 2.26–2.90 GB | 0.84–1.68 GB | 23.74 GB |
| b2 | `[03-28, 04-04)` | 8: 28–135; 9: 0–11 | 120 | 1,816,721,524 | 8:28, 15,926,987 | 42.1–84.1M | 1.82–2.33 GB | 0.69–1.37 GB | 19.38 GB |
| b3 | `[04-04, 04-11)` | 9: 11–128 | 118 | 1,765,678,531 | 9:11, 15,221,153 | 41.4–82.7M | 1.77–2.26 GB | 0.67–1.35 GB | 19.06 GB |
| b4 | `[04-11, 04-18)` | 9: 128–135; 10: 0–108 | 117 | 1,779,355,526 | 9:128, 15,120,176 | 41.0–82.0M | 1.78–2.28 GB | 0.67–1.34 GB | 18.89 GB |
| b5 | `[04-18, 04-25)` | 10: 108–135; 11: 0–87 | 116 | 1,756,141,492 | 10:108, 15,309,074 | 40.7–81.3M | 1.76–2.25 GB | 0.66–1.33 GB | 18.73 GB |
| b6 | `[04-25, 05-02)` | 11: 87–135; 12: 0–64 | 114 | 1,760,134,332 | 11:87, 14,769,255 | 40.0–79.9M | 1.76–2.26 GB | 0.65–1.30 GB | 18.41 GB |
| **Total** | 42 days | 727 unique | 732 block reads | 11,139,993,578 | 76,346,645 | 256.6–513.2M | 11.15–14.27 GB | 4.18–8.37 GB | max 23.74 GB per block |

- **Estimate basis** (not metadata):
  - selected-model share 35% to 70% of all-chute rows in the block's row groups (W1: 70.0%);
  - HTTP = exact bytes × 1.00–1.28, plus 1 MiB of footer allowance per shard;
  - local source 16.31 B per selected row; validation temp 230.4 B per selected row (W1 measurements);
  - expected RSS 2.29–2.6 GB.
- The 2 GB DuckDB memory setting is a buffer-manager target, **not** a hard cap on process memory.
- Required derivatives (B2) are estimated at 3.1–6.4 GB. Total new persistent storage is about 9–17 GB; about 213 GB is free.

### Proposed resource and transfer limits (in the plan; pending approval before B1)

| Limit | Value | Behaviour |
|---|---|---|
| Per-block HTTP review | 1.28 × block exact bytes (b1: 2.90 GB) | Measured as the sum of GET `Content-Length` values in DuckDB's HTTP log. Block kept (validated); run stops for review. A non-range GET 200 response also stops for review. |
| Per-block HTTP hard | 1.50 × (b1: 3.39 GB) | Block kept; run stops with `stopped_transfer_hard_limit`. |
| In-flight received bytes | 1.60 × + 256 MiB (b1: 3.89 GB) | Psutil system-wide counter during extraction. It is conservative because it includes other traffic, and it would catch a full download of both b1 shards (4.18 GB). DuckDB is interrupted and the block quarantined. |
| Cumulative HTTP hard | 15,038,991,330 B (1.35 × 11.14 GB) | A block is not started if measured transfer so far plus its hard limit would exceed this. |
| Process RSS | review 4 GiB; hard 6 GiB | Hard: interrupt during the block. Review: refuse to start a block, or stop after one whose sampled peak exceeded it. |
| DuckDB temp | `max_temp_directory_size = 30GB`, plus a monitor at 30 GB | Interrupt and quarantine. |
| Projected temp subdivision trigger | 27 GB | A block projected above this is refused until subdivided. b1's upper projection is 23.74 GB. |
| Free disk preflight | ≥ source high + 30 GB + 10 GB | Refuse the block otherwise. |
| Per-block timeout | 7,200 s; hard process exit +600 s (faulthandler) | Interrupt; the traceback is written to the run directory. |

**Adaptive subdivision:**
- `subdivide --block bN --boundaries ...` records a transparent amendment in `subdivisions.json`, with the reason, history, sub-block row groups and additional reread bytes.
- Boundaries must be interior, ascending and minute-aligned. Sub-blocks `bN.1 … bN.k` cover exact contiguous half-open intervals.
- A subdivision is refused if the block or any sub-block is already complete. Approving `bN` covers its sub-blocks.
- Recommended first fallback: split at a normalized midnight into 3- and 4-day halves.

### Extraction architecture (`src/blockwise_extraction.py`; launcher `scripts/run_step_5_blockwise_extraction.py`)

This is a single process, reusing the Step 3b runner patterns: `fcntl` lock, atomic fsync writes, `events.jsonl`, `run_status.json` heartbeat, failure JSONs, faulthandler crash log, SIGTERM/SIGHUP handling and no stdout dependence. Only explicitly listed `--approved-blocks` run, and only with `--confirm-approved-acquisition`.

**Per block:**
1. **Preflight:** cumulative transfer budget, projected temp, free disk and RSS.
2. **Source identity:** `parquet_metadata` (footer only) for each shard, checking the file's row-group count and, for every planned row group, its row count, column count and exact 12-column compressed size against the plan. Any mismatch stops before data is read.
3. **Extraction:** a direct `COPY` of the exact unfiltered scope (`chute_id`, `rehash_round = 2`, `started_at >= start AND started_at < end`) into `blocks/.tmp-<id>-*`, with the monitor thread running and the DuckDB profile and HTTP log captured.
4. **Validation** from a fresh local connection.
5. **Persistence:** `manifest.json`, `http_log.json` and `profile.json`; then `COMPLETE.json` (file sizes and SHA-256 values, plan, identity and block-spec SHA-256) written only after validation; then an atomic rename to `blocks/<id>`. An existing validated block is never overwritten.

**Restart behaviour:**
- Leftover `.tmp-*` directories are quarantined.
- Each completed block is re-verified: marker identity, block spec, every file's size and SHA-256, schema and row count. A failure moves it to `quarantine/` and stops the run for review; it is never silently reused or overwritten.
- Verified blocks are skipped. An interruption costs at most one block, at most about 2.9 GB of transfer.

**Each block manifest records:**
- revision, plan SHA-256, chute, round and bounds;
- requested shards and row groups;
- the HTTP log and summary;
- the transfer ratio;
- telemetry: sampled RSS and temp peaks, kernel `ru_maxrss`, system received bytes, elapsed time;
- artifact schema, rows and SHA-256;
- the full validation result;
- completion metadata.

### Request-level validation (per block, exact)

- **Schema:** exact names and types.
- **Scope:** zero rows outside the chute, round or half-open block interval.
- **Duplicates within the block:** `count(*) = count(DISTINCT invocation_id)`, and no null IDs.
- **Duplicates across blocks:** an exact semi-join against each earlier completed block whose `invocation_id` range overlaps, using only the ID column. The cost grows with overlapping blocks only; it is never approximated. Every pair of blocks is checked once, when the later one completes.
- **Per-day coverage:** for each normalized day, requests, valid-account requests, distinct valid accounts, and valid `it`/`ot` sums. These must sum exactly to block totals. Partial days created by subdivision are combined across blocks.
- **Zero-request-day stop:** any fully covered day with zero selected-model requests stops further acquisition before filtering, and the stop persists on rerun. The model and dates are never replaced.
- **Token profiles for `it`, `ot` and `ct`:**
  - null, non-finite, negative, non-integer, valid and valid-zero counts, which must partition the rows exactly;
  - exact HUGEINT valid sums;
  - diagnostic counts of valid values above 131072 and 163840;
  - rows with both `it` and `ot` null.
- **Accounts and totals:** invalid-account rows and distinct valid accounts are counted and preserved.
- **Dataset completeness:** `DATASET_COMPLETE.json` is written only when all effective blocks are complete. It confirms the blocks are contiguous and span the window, and records combined totals and coverage.
- **No transformation:** missing, anomalous and over-cap values are preserved unchanged.

### Synthetic validation (no network; 18 new tests; full suite 56 passed in 7.5 s)

`tests/test_blockwise_extraction.py` writes three local synthetic shards with 37-row row groups that straddle the block boundaries. They contain the selected and another chute, invalid accounts, and null, NaN, ±inf, negative, fractional and over-cap token values, plus rows at and adjacent to every boundary. The plan is built through the existing `map_shard_row_groups`.

**Covered:**
- the locked real plan's Gate A3 reconciliation;
- plan tamper and mixed-round rejection;
- the scoped query's model, round and half-open filtering;
- exact value-level preservation of every block versus an independent PyArrow filter, including NaN and nulls;
- boundary rows (start included, end excluded), with straddling row groups reread without duplicate rows;
- token-profile and total accounting;
- approved-subset execution, then resumption without re-extracting b1 (unchanged SHA-256);
- subdivision with exact coverage and recorded rereads, refused after completion;
- the zero-request-day stop and its persistence;
- duplicates within and across blocks;
- an exception after `COPY`, followed by a clean resume;
- SIGKILL after the marker but before the rename: quarantined and redone, since a marker alone is not completion;
- a corrupted completed block quarantined, not reused;
- incompatible plan SHA-256 and plan content;
- source-footer identity mismatch;
- free-disk, RSS-review, RSS-hard and projected-temp stops;
- per-block HTTP review and hard stops, the cumulative budget, and the in-flight transfer stop;
- flagging of a non-range GET;
- round-1 reproducibility: the Step 3 rotation implementation fingerprint remains `da7e62d5…b9e8`, and the primary derivative (`5fe7a634…6e91`) and round-1 source (`332c3f3c…0243`) checksums are unchanged.

**A real defect found by the synthetic data and fixed:** DuckDB evaluates `CAST(it AS HUGEINT)` before an aggregate `FILTER`, so `inf` raised an error. Valid sums now use `CASE WHEN valid THEN CAST(...) END`.

**Not testable without real data:** real HTTP-log content and range behaviour, real throughput, the actual selected-model share, and spill behaviour at 50–100M rows.

### Proposed B1 first-block procedure (requires approval of the limits and of block b1)

1. **Pre-launch:**
   - clean working tree at the B0 commit; full test suite passing;
   - plan SHA-256 equals the locked value;
   - AC power;
   - free disk ≥ 41.7 GB (b1 source high 1.68 GB + 30 GB temp + 10 GB margin);
   - no other heavy jobs or large downloads, since the in-flight counter is system-wide.
2. **Launch detached**, never through a harness-dependent handle:
   `nohup .venv/bin/python scripts/run_step_5_blockwise_extraction.py run --run-dir outputs/step_5_round2_extract/round2_42day_20261206 --approved-blocks b1 --confirm-approved-acquisition > outputs/step_5_round2_extract/launch_b1.log 2>&1 &`
3. **Monitor** only through `status --run-dir … --verify`, `run_status.json` heartbeats and `events.jsonl`. Never start a second process; the lock prevents it. If the handle is lost, inspect durable files only.
4. **Review b1:**
   - measured HTTP versus the 2.26 GB projection (review at 2.90 GB);
   - per-day coverage for all 7 days (zero-day stop);
   - token-validity and missingness profiles versus W1;
   - invalid accounts and duplicates;
   - RSS, temp and elapsed time;
   - the realized selected-row count against the 110M subdivision guidance for later B2 processing.
5. **Report and stop** before b2–b6. The validated b1 directory is reused unchanged in the final 42-day dataset.

### Remaining uncertainties and gated stages

- DeepSeek-V3-0324 daily coverage, request counts, token-validity profiles and account structure in round 2 are unverified until b1 validation.
- HTTP behaviour against the real CDN (range sizes, any refetch) and throughput are untested in B0.
- The system-wide in-flight counter can stop a block falsely if other traffic is heavy; the cost is one block's re-extraction.
- **B2:** filtering with the existing validity rules, the 131072 primary cap, the 163840 required sensitivity, offered demand and exact conservation, block-wise.
- **B3:** randomization, requiring code generalization, approval of seeds 5201–5203 and 5242, and the prospective convergence criterion.

Both remain pending approval. The minimal robustness design from Step 4c is unchanged.

## Step 5 B1a: real-data acquisition and validation of block b1 (December 6, 2026; approved)

### Scope and approvals

- Approved: block **b1** only, `[1970-03-21 00:00, 1970-03-28 00:00)`.
  - Scope: `rehash_round = 2`, chute `154ad01c-a431-5744-83c8-651215124360`, the 12-field schema and pinned revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`.
  - Source data: the locked plan's 147 row groups (shard 7 RG 18–135, shard 8 RG 0–28), 2,261,962,173 exact projected bytes.
- The B0 resource limits were approved unchanged. The 15.04 GB cumulative ceiling authorizes no further block.
- Not acquired: b2–b6 and the baseline `[02-21, 03-21)`. No token filtering, aggregation, randomization or other later-stage work was done.

### Preflight (December 6, 01:49 PST)

| Check | Result |
|---|---|
| Working tree | Clean at `f22f20e` |
| Test suite | 56 passed |
| Plan SHA-256 | `1db5e880…a3eb` |
| Extractor fingerprint | `2f9876a6…a03f` |
| Power | AC power (battery 86%, charging) |
| Free disk | About 213 GB (block preflight later recorded 213,141,114,880 B against a required 41,680,312,500 B) |
| Memory | 16 GiB physical; `memory_pressure` 41% free. psutil showed 3.31 GiB available and 9.33 GB of swap in use, so headroom was adequate for the expected ≤ 2.6 GB but not generous |
| Competing traffic | System-wide receive rate over 15 s: 1.7 KB/s |
| Duplicate process | No extractor process and no existing run directory |

### Execution

- **Launch:** detached exactly as documented: `nohup … run --run-dir outputs/step_5_round2_extract/round2_42day_20261206 --approved-blocks b1 --confirm-approved-acquisition > outputs/step_5_round2_extract/launch_b1.log 2>&1 &` (pid 34109).
- **Monitoring:** only `run_status.json`, the process table and `events.jsonl` were read.
- **Timeline:**
  - start 01:50:03;
  - source identity verified for both shards: 118 + 29 planned row groups matched footer row counts and exact compressed sizes;
  - `COPY` from 01:50:11, taking 162.8 s;
  - validation from 01:52:53;
  - completion 01:53:10.
- **Result:** final state `approved_blocks_completed`. The process exited by itself with no failures, quarantine entries, temporary leftovers, interruptions or limit breaches.
- **Verification:** `status --verify` reports b1 `verified`.

### HTTP transfer (logged extractor HTTP versus machine-wide counter)

- **Logged extractor HTTP** (sum of GET `Content-Length` values in DuckDB's HTTP log): **2,267,490,700 B**.
  - That is **1.00244×** the exact projection, +5,528,527 B. The excess plausibly comes from footer reads and Parquet page or offset-index bytes outside column-chunk totals; that attribution is an inference, not a measurement.
  - It is well below the review threshold (2,895,311,582) and the hard threshold (3,392,943,260).
- **Requests:** 1,240 in total.
  - 4 `HEAD` 200 (two per shard: footer verification and `COPY`); 1,236 range `GET` 206.
  - Zero non-range `GET`s, zero failed statuses, zero repeated ranges or retries.
  - Range sizes were 8 KiB–2 MiB; 977 requests went to shard 7 and 263 to shard 8.
- **Machine-wide received bytes** (psutil, all interfaces and processes): 2,398,681,088 B during the block. That is 1.058× the logged figure and below the 3,887,574,933 B in-flight threshold. The difference includes TLS/TCP/HTTP overhead and any other traffic, so it is an upper bound, not extractor transfer.
- **Sampling limits:**
  - RSS, temp and network are sampled once per second, so spikes between samples can be missed.
  - An interrupt takes effect only when DuckDB next checks for it, after in-flight ranges (up to 2 MiB each) complete. A limit breach could therefore overshoot by roughly one sampling interval of transfer: about 14 MB at b1's observed 13.9 MB/s.
  - The logged HTTP total is known only after the block completes.

### Resources

| Measure | Value |
|---|---|
| Wall time | 186.2 s block total (162.8 s `COPY`, about 20 s validation) |
| Peak memory, measured | Kernel lifetime peak (`ru_maxrss`) 1,993,244,672 B |
| Peak memory, sampled | Process RSS 1,991,819,264 B; below the 4 GiB review limit |
| Temporary disk | Peak sampled DuckDB temp 0 B (no spill during `COPY` or validation) |
| Free disk after | About 212 GB |

### Artifact provenance (Git-excluded)

- `outputs/step_5_round2_extract/round2_42day_20261206/blocks/b1/source.parquet`: 1,137,814,911 B (16.47 B per row), 560 Parquet row groups, SHA-256 `187095a5478ecc7fcc6ec7e82edd183b6305ca77d0ca57fc1bacd0af058cc5a1`.
- Alongside it: `manifest.json`, `http_log.json` (all 1,240 entries), `profile.json` and `COMPLETE.json`, plus `run_identity.json`, `events.jsonl` and `run_status.json` in the run directory.
- This block is immutable and will be reused unchanged in the 42-day dataset.

### Validation (all approved requirements passed)

- **Schema:** exactly the 12 fields and types.
- **Scope:** zero wrong-chute, wrong-round, out-of-interval or null-timestamp rows. Minimum `started_at` `1970-03-21 00:00:00.002374`; maximum `1970-03-27 23:59:59.999463`.
- **Requests and duplicates:** **69,067,207** requests and 69,067,207 distinct `invocation_id`s; no null IDs; no duplicates. There were no earlier blocks to check against. The ID range is 20,477,508,274–30,106,008,047.
- **Accounts:** **124,356** distinct valid accounts; zero invalid account rows.
- **Coverage:** all 7 normalized days fully covered; no zero-request day. Per-day counts sum exactly to block totals, including the token sums.
- **Token profiles:** null, non-finite, negative, non-integer and valid counts partition the rows exactly for `it`, `ot` and `ct`.
- **Preservation:** no filtering was applied, so all missing and over-cap records are kept.

| Normalized day | Requests (offered) | Distinct valid accounts | Valid `it` sum | Valid `ot` sum |
|---|---|---|---|---|
| 03-21 | 10,686,229 | 86,075 | 87,528,701,583 | 2,927,446,930 |
| 03-22 | 12,238,091 | 90,807 | 82,142,986,779 | 2,783,804,131 |
| 03-23 | 12,876,390 | 94,009 | 79,831,141,352 | 2,581,914,907 |
| 03-24 | 9,487,733 | 94,425 | 77,941,876,524 | 2,525,888,361 |
| 03-25 | 7,833,915 | 78,863 | 70,926,963,608 | 2,394,467,291 |
| 03-26 | 7,999,392 | 76,875 | 75,141,105,580 | 2,462,358,679 |
| 03-27 | 7,945,457 | 75,501 | 72,705,031,531 | 2,445,090,053 |
| **b1** | **69,067,207** | **124,356** | **546,217,806,957** | **18,120,970,352** |

### Preliminary data-quality comparison with round 1 (descriptive; round-1 values from existing documentation only)

| Quantity | Round-1 W1 (14 days, documented) | Round-2 b1 (7 days) |
|---|---|---|
| Offered requests | 103,445,671 (7.39M/day) | 69,067,207 (9.87M/day; range 7.83–12.88M) |
| Distinct valid accounts | 64,007 | 124,356 (separate identity space; not comparable account-by-account) |
| Invalid accounts | 0 | 0 |
| `it` and `ot` both null | 4,618,643 (4.465%) | 11,675,916 (16.905%) |
| Only one of `it`/`ot` null | 0 | 0 |
| Non-finite, negative or non-integer `it`/`ot` | 0 | 0 |
| Valid zero `it` / `ot` | 2 / 227 | 0 / 0 |
| Valid `it` above 128,000 / 131,072 / 163,840 / 256,000 | 74,415 / 66,123 / 52,965 / 7,060 | 18,592 / 17,916 / 487 / 209 |
| Share of valid above 131,072 / above 163,840 | 0.0669% / 0.0536% | 0.0312% / 0.00085% |
| Maximum valid `it` | 27,790,548 | 4,967,930 (32 requests above 1M; none above 10M) |
| Maximum valid `ot` | 36,953 | 192,921 (20 above 131,072) |
| Mean valid `it` / `ot` (no cap) | 7,541 / 410 | 9,517 / 316 |
| `ct` (cached tokens) | null in 100% | **null in 100% (69,067,207); no cached-token measurement available** |
| `completed_at` null | not documented at population level | 4,951,069 (7.17%), all among missing-token rows |
| `ttft` null | not documented at population level | 20,338,596 (29.45%): all 11,675,916 missing-token rows plus 8,662,680 recorded-token rows |

- **b1-only exact order statistics** of valid `it` (`quantile_disc`): p50 6,683; p90 16,180; p99 57,570; p99.9 113,378; p99.99 147,134.
  - Valid `ot`: p50 299; p90 500; p99 921; p99.9 1,750.
  - The five largest inputs (about 4.97M tokens each) all have `ot = 1` and TTFT 27–46 s.
  - No round-1 population percentile is documented as an exact order statistic, so these are not compared.
- **Function names:** `chat_stream` 59.59M, `chat` 9.22M, `completion_stream` 246,471, `completion` 10,425 and `get_models` 468.
- **Observed differences (not explained):**
  - joint token missingness is about 3.8× higher;
  - the share above the primary cap is lower, and the 131,072–163,840 band holds 17,429 of the 17,916 requests above 131,072, whereas in round 1 most such requests (52,965 of 66,123) were above 163,840;
  - the maximum input is lower and the maximum output higher;
  - offered requests per day fall from 12.88M (03-23) to about 7.9M (03-25 to 03-27), alongside fewer daily active accounts.
- These statistics alone do not establish changes in serving configuration, rate limiting, GPU utilization or context enforcement, and none is inferred.
- Cached tokens remain unavailable in round 2 b1, as in round 1, so any later cache analysis cannot rely on `ct` here either.
- No token-treatment assumption is changed.
- The selected-model share of all-chute rows in b1's row groups is 46.9% (69.07M of 147.22M). It falls within the planned 35–70% scenario range, but should not be assumed constant across later blocks.

### Refined estimates for b2–b6 (not acquired)

| Quantity | Basis | b2–b6 total |
|---|---|---|
| Exact projected compressed bytes | Locked plan (metadata) | 8,878,031,405 |
| Logged HTTP, central | b1 ratio 1.0024 + footers | ≈ 8.90 GB |
| Logged HTTP, conservative | 1.28× | 11.36 GB |
| Cumulative logged, all six blocks | b1 measured + b2–b6 central / conservative | ≈ 11.17 GB / 13.63 GB; below the 15.04 GB ceiling either way |
| Selected requests | All-chute rows 585.86M × share 30–70% (b1: 46.9%) | 176–410M (central ≈ 275M) |
| Local source | 16.47 B/row (b1) | 2.9–6.8 GB (central ≈ 4.5 GB) |
| Per-block wall time | b1: 13.9 MB/s logged; ~23 s validation per 69M rows | ≈ 2.5–4 min each; ≈ 15–20 min total if network performance holds |
| Temp / RSS | b1: 0 B temp; 1.99 GB peak | Expected ≤ 2.6 GB RSS with little or no spill; the 27 GB projected-temp trigger stays conservative (it was derived from the round-1 aggregation rebuild, not this lighter validation) |

**Feasibility.** Under the unchanged safeguards, acquiring b2–b6 appears feasible:
- every per-block review threshold sits ≥ 27% above the b1-observed ratio;
- free disk is about 212 GB;
- memory headroom is adequate.

**Risks to watch:**
- 9.3 GB of system swap was already in use before b1;
- the in-flight counter is machine-wide;
- selected-model share, token profile and coverage may differ in later weeks.

A zero-request day, or any validation, transfer or resource stop, would still halt acquisition.

## Step 5 B1b: acquisition and validation of blocks b2–b6; complete 42-day round-2 source (December 6, 2026; approved)

### Scope and approvals

- **Approved (B1b):** blocks b2–b6 of the locked plan `plans/step_5_round2_42day_extract_plan.json` (SHA-256 `1db5e880…a3eb`): b2 `[03-28, 04-04)`, b3 `[04-04, 04-11)`, b4 `[04-11, 04-18)`, b5 `[04-18, 04-25)`, b6 `[04-25, 05-02)`.
  - Same chute, `rehash_round = 2`, pinned revision and 12-field schema as b1.
  - Same run directory and run identity (`round2_42day_20261206`, identity SHA-256 `0c20c025…ebfc`); b1 reused unchanged, not reread.
  - All B0 limits unchanged.
- **Not done:** baseline `[02-21, 03-21)`, token filtering, account-minute aggregation, randomization, the missingness diagnostic below, and all later stages.
- **Approval was given after B1a's estimates**, which had projected 176–410M selected requests for b2–b6. The observed count is 155.9M (see the selected-model share below).

### Execution design

- **Sequential, one runner session per block.** A Git-excluded driver, `outputs/step_5_round2_extract/b1b_driver.py` (SHA-256 `904eb19c…879c`), ran the unchanged runner once per block with `--approved-blocks bN`.
  - Before each block it checked machine state the runner does not check, and logged it to `b1b_driver.jsonl` (SHA-256 `8ccad2c7…4091`): memory pressure level (`kern.memorystatus_vm_pressure_level`), available memory, swap, AC power, free disk, background network traffic over 5 s, duplicate extractor processes and remaining cumulative budget.
  - **Stop rules:** critical pressure (level 4), available memory below 2.5 GiB (b1 peak 1.99 GB), no AC power, a duplicate extractor, or background traffic above 2 MB/s. Each gate was retried up to 3 times at 60 s intervals.
  - It stopped at the first block that did not complete.
  - The runner applied its own per-block preflight (cumulative-transfer, projected-temp, free-disk and RSS checks) and all in-block monitors unchanged.
- **Monitoring:** only durable files (`run_status.json`, `events.jsonl`, the driver log) and the process table were used.
- **Preflight before the first block (10:01 UTC):**
  - clean tree at `6bf71ff`; 56 tests passed; plan and extractor checksums matched;
  - `status --verify` reported b1 `verified`; b1 source SHA-256 rechecked;
  - memory pressure level 2 (warn), not critical; 2.86–3.19 GiB available; swap 8.1–8.2 GB used of 9.2 GB.
- **Memory pressure stayed at warn level (2) before every block.** Available memory was 3.19–4.86 GiB. Swap grew from 8.14 GB to 9.14 GB used out of 10.24 GB, as macOS added a swap file during b2; it then held at about 9.1 GB. No gate failed, and no retries were needed.

### Execution results

| Block | Wall time (s; `COPY` / total) | Logged HTTP (B) | Ratio to projection | Requests (206 / 200 HEAD) | Machine-wide received (B) | Measured peak RSS (`ru_maxrss`) | Sampled peak RSS | Peak temp |
|---|---|---|---|---|---|---|---|---|
| b1 (B1a) | 162.8 / 186.2 | 2,267,490,700 | 1.00244 | 1,236 / 4 | 2,398,681,088 | 1,993,244,672 | 1,991,819,264 | 0 |
| b2 | 124.2 / 138.1 | 1,804,545,652 | 0.99330 | 1,006 / 4 | 1,892,765,696 | 1,857,323,008 | 1,838,694,400 | 0 |
| b3 | 173.0 / 182.3 | 1,751,040,568 | 0.99171 | 950 / 2 | 1,850,589,184 | 1,788,755,968 | 1,788,379,136 | 0 |
| b4 | 130.1 / 140.3 | 1,778,682,121 | 0.99962 | 1,006 / 4 | 1,879,064,576 | 1,601,568,768 | 1,361,313,792 | 0 |
| b5 | 175.6 / 185.7 | 1,744,718,269 | 0.99350 | 990 / 4 | 1,828,042,752 | 1,843,167,232 | 1,836,269,568 | 0 |
| b6 | 123.2 / 132.3 | 1,758,150,366 | 0.99887 | 951 / 4 | 1,856,143,360 | 1,665,712,128 | 1,665,548,288 | 0 |
| **All six** | 889 / 965 | **11,104,627,676** | **0.99683** (vs 11,139,993,578) | 6,139 / 22 | 11,705,286,656 | max 1.99 GB | max 1.99 GB | 0 |

- **Logged HTTP** is the sum of GET `Content-Length` values in each block's DuckDB HTTP log; **machine-wide received** is psutil's all-interface counter, an upper bound that includes other traffic and protocol overhead. b2–b6 logged HTTP: 8,837,136,976 B (0.9954× their 8,878,031,405 B projection).
- **Every block was below its review threshold (1.28×), hard threshold (1.50×) and in-flight threshold.** b2–b6 logged slightly *less* than the exact column-chunk projection. The cause was not measured; statistics-based row-group or page skipping inside DuckDB is one plausible explanation (inference only).
- **HTTP behaviour (every block):** zero non-range GETs, zero non-200/206 statuses, zero repeated `(URL, range)` pairs, so no retries. Range sizes 4 KiB–2 MiB.
  - b3 has 2 HEADs because it touches one shard (shard 9); the other blocks span two shards.
- **Cumulative logged HTTP** including b1: 11,104,627,676 B, 73.8% of the 15,038,991,330 B ceiling. There were no failed or interrupted attempts, so nothing else counts toward it.
- **b4's sampled peak RSS** (1.36 GB) is 0.24 GB below its measured `ru_maxrss` (1.60 GB). This illustrates the documented once-per-second sampling limit. All values are far below the 4 GiB review limit.
- **Timing:** the driver started at 10:01:39 and finished at 10:15:10 UTC (13.5 min for b2–b6). Per-block validation took 9–14 s.
- **Events:** none of the following occurred: interruptions, limit breaches, failures, quarantine, temporary leftovers, subdivisions (`subdivisions.json` absent) or recovery/resume events.
- **Event log:** `events.jsonl` holds exactly 6 sessions, each with one `session_started`, `block_started`, `block_completed` and `session_finished`.
- **Completion:** after b6 the runner wrote `DATASET_COMPLETE.json` and reported `dataset_complete`. `status --verify` reports all six blocks `verified`.

### Artifact provenance (Git-excluded)

| Block | `source.parquet` size (B) | Parquet row groups | SHA-256 |
|---|---|---|---|
| b1 | 1,137,814,911 | 560 | `187095a5478ecc7fcc6ec7e82edd183b6305ca77d0ca57fc1bacd0af058cc5a1` |
| b2 | 664,898,139 | 332 | `b2d61bd22994103551bab434cbc20d17bb05d62cc2e102588a3925b35783e430` |
| b3 | 495,135,832 | 261 | `c1d6c9994fa206964c27794390af3829d1259853b817879d5e9f138d1b470773` |
| b4 | 428,388,840 | 223 | `28afee08204f2b6e2583b6134905741582cac58c2f4fcc5ed2a3dd1e76508de1` |
| b5 | 418,191,281 | 219 | `f86caa090abcdbb9bf4f27c1229978af636e1101f989ab23e2e3726df97f8c74` |
| b6 | 432,370,846 | 233 | `3611ee3461980b55b6448f26b0901e9742ca8f8bd5c477b7b5abb6a4c9b18f25` |
| **Total** | **3,576,799,849** | 1,828 | — |

- All files are under `outputs/step_5_round2_extract/round2_42day_20261206/blocks/<id>/`, each with `manifest.json`, `http_log.json`, `profile.json` and `COMPLETE.json`. The run directory also holds `run_identity.json`, `events.jsonl`, `run_status.json` and `DATASET_COMPLETE.json`.
- Total on-disk size is about 3.4 GiB. Launch logs are in `outputs/step_5_round2_extract/launch_b{2..6}.log`.
- All blocks are immutable and are reused as-is by later stages.

### Validation

- **Per block (runner):** all approved checks passed for b2–b6, as for b1:
  - exact 12-field schema; zero wrong-chute, wrong-round, out-of-interval or null-timestamp rows;
  - zero null or duplicate `invocation_id`s within the block;
  - exact semi-join against every earlier block (0 duplicates; ID ranges did not overlap);
  - zero invalid account rows;
  - token profiles that partition the rows exactly for `it`, `ot` and `ct`;
  - per-day sums equal to block totals;
  - every normalized day covered, with no zero-request day.
- **Full window (runner `DATASET_COMPLETE.json` plus local profile):**
  - **Coverage:** blocks are contiguous and nonoverlapping and exactly span `[1970-03-21, 1970-05-02)`; 42 of 42 days are covered and none has zero requests.
  - **Conservation:** one scan of all six files returned 224,919,899 rows, equal to the sum of block rows, the sum of per-day counts and the sum of manifest request counts. Valid `it` sum 1,986,395,760,354; valid `ot` sum 69,950,508,085.
  - **Duplicates:** none. Each block was semi-joined exactly against all earlier blocks. In addition, the six `invocation_id` ranges are strictly disjoint and ordered (20,477,508,274 → 40,151,010,008), so no cross-block duplicate is possible.
- **Exact distinct valid accounts across the 42 days: 133,168**, from one `COUNT(DISTINCT user_id)` over all six files. It was not a sum of per-block counts, and it covers round 2 only.
  - Weekly counts: 124,356 / 93,710 / 9,963 / 10,933 / 11,299 / 11,470.
  - Exact nested counts: first 14 days 130,118; first 28 days 132,093.
  - Zero invalid account rows. Every `user_id` has prefix `u2` and length 10.
- **Local descriptive profile:** `outputs/step_5_round2_extract/b1b_descriptive_profile.json` (SHA-256 `22a43426…9b93`), produced by `b1b_descriptive_profile.py` (SHA-256 `c794178e…74ff`, source embedded). It reads only the six local files, single-threaded with 2 GB memory, and took 80 s. It writes no derived dataset.
  - **Quantile-rule correction:** the first run stopped on its own self-check. My histogram-merge rule (⌊(n−1)q⌋) did not reproduce DuckDB `quantile_disc` for b1 `ot` p99.99.
  - A direct test (1..100 → p50 = 50; 1..101 → p50 = 51) shows `quantile_disc` returns x_(⌈nq⌉), the project's approved order-statistic rule.
  - The script was corrected to ⌈nq⌉ with exact fractions and rerun, and the self-check then passed for every block and both fields. The failed run wrote no output. B1a's reported b1 quantiles used `quantile_disc` directly and are unaffected.

### Source-quality profile (descriptive; no causal interpretation)

| Quantity | b1 | b2 | b3 | b4 | b5 | b6 | 42 days |
|---|---|---|---|---|---|---|---|
| Requests (offered) | 69,067,207 | 40,826,278 | 32,120,672 | 27,392,093 | 26,929,471 | 28,584,178 | **224,919,899** |
| Requests/day | 9.87M | 5.83M | 4.59M | 3.91M | 3.85M | 4.08M | 5.36M |
| Distinct valid accounts | 124,356 | 93,710 | 9,963 | 10,933 | 11,299 | 11,470 | **133,168** (exact) |
| Selected share of all-chute rows in block row groups | 46.9% | 34.0% | 27.2% | 23.4% | 23.2% | 25.0% | — |
| `it` and `ot` both null | 16.905% | 11.165% | 6.055% | 5.364% | 6.565% | 3.343% | **9.947%** (22,371,600) |
| Only one of `it`/`ot` null | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Negative / non-finite / non-integer `it` or `ot` | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Valid zero `it` / `ot` | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 2 | 0 / 8 | 0 / 10 |
| `ct` non-null | 0 | 0 | 0 | 0 | 0 | 0 | **0 (null in 100%)** |
| `ttft` null | 29.45% | 16.81% | 8.32% | 8.47% | 10.56% | 7.65% | 16.55% |
| `ttft` null among recorded-token rows | 8,662,680 | 2,305,828 | 727,399 | 849,891 | 1,076,527 | 1,232,118 | 14,854,443 |
| `completed_at` null | 7.17% | 6.97% | 4.58% | 4.75% | 5.76% | 2.59% | 5.72% |
| `completed_at` null among recorded-token rows | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Valid `it` p50 / p90 / p99 | 6,683 / 16,180 / 57,570 | 7,083 / 17,303 / 58,533 | 6,857 / 19,008 / 63,730 | 6,790 / 19,184 / 63,295 | 6,734 / 18,531 / 61,244 | 6,376 / 17,716 / 63,269 | 6,756 / 17,740 / 60,651 |
| Valid `it` p99.9 / p99.99 | 113,378 / 147,134 | 113,624 / 147,134 | 111,275 / 147,134 | 113,947 / 148,051 | 112,889 / 137,045 | 136,192 / 216,288 | 114,373 / 164,652 |
| Valid `ot` p50 / p90 / p99 / p99.9 | 299 / 500 / 921 / 1,750 | 312 / 525 / 1,103 / 2,866 | 313 / 562 / 1,247 / 2,974 | 313 / 571 / 1,110 / 2,433 | 317 / 592 / 1,292 / 4,013 | 318 / 600 / 1,323 / 3,377 | 310 / 547 / 1,123 / 2,829 |
| Mean valid `it` / `ot` | 9,517 / 316 | 9,979 / 348 | 10,123 / 355 | 10,064 / 351 | 9,820 / 368 | 9,585 / 366 | 9,807 / 345 |
| Max valid `it` | 4,967,930 | 6,121,824 | 827,938 | 616,442 | 679,455 | 1,114,283 | 6,121,824 |
| Valid `it` > 1M | 32 | 50 | 0 | 0 | 0 | 1 | 83 |
| Valid `it` > 128,000 / 131,072 / 163,840 / 256,000 | 18,592 / 17,916 / 487 / 209 | 12,851 / 12,380 / 306 / 154 | 7,953 / 7,380 / 135 / 24 | 5,729 / 5,165 / 630 / 13 | 3,639 / 3,259 / 208 / 23 | 29,558 / 28,944 / 19,414 / 96 | 78,322 / **75,044** / **21,180** / 519 |
| Share of valid `it` > 131,072 / > 163,840 | 0.031% / 0.0008% | 0.034% / 0.0008% | 0.024% / 0.0004% | 0.020% / 0.0024% | 0.013% / 0.0008% | 0.105% / 0.070% | 0.037% / 0.0105% |
| Max valid `ot` | 192,921 | 33,370 | 28,822 | 35,960 | **2,142,826** | 38,009 | 2,142,826 |
| Valid `ot` > 32,768 / > 131,072 | 37 / 20 | 1 / 0 | 0 / 0 | 1 / 0 | 8 / 8 | 1 / 0 | 48 / 28 |

- **Full-window function names:** `chat_stream` 207,848,308; `chat` 15,568,960; `completion_stream` 1,473,412; `completion` 28,721; `get_models` 498.
- **Missing-token rows have no `ttft`, and every row with null `completed_at` is a missing-token row**, in every block. The reverse does not hold: 14.85M recorded-token rows also lack `ttft`.
- **The first 14 days `[03-21, 04-04)`, the comparable replication window, have 14.77% joint `it`/`ot` missingness** (16,234,005 of 109,893,485), versus 4.47% in round-1 W1. The later 28 days have 5.34%.
- **The high-missingness days are concentrated in early round 2:** 03-22 (32.4%), 03-23 (27.2%), 03-30 (20.2%), 03-31 (16.7%) and 04-10 (12.8%). From 04-01 onward most days are 2.5–7.5%.

### Notable descriptive discontinuities and extremes (flagged; causes unknown)

1. **Account-population change at about 1970-03-31 12:00 (same rehash round).**
   - **Hourly figures:** distinct valid accounts fall from 16,681 in the 11:00 hour to 1,048 in the 12:00 hour. Requests per hour fall from 245,718–466,393 (03-31 00:00–11:59) to 111,000–143,321 (03-31 12:00 to the end of 04-01).
   - **Daily figures:** 60,691 accounts on 03-31, then 5,915 on 04-01, about 6.6–9.2k a day thereafter.
   - **Overlap:** 4,791 of the 5,915 accounts active on 04-01 (81.0%) were also active on 03-31. This is a same-round, identity-preserving comparison, not a cross-round match.
   - **Format:** the `user_id` format (`u2` prefix, length 10) and the `invocation_id` sequence are continuous across the change.
   - **Implications:** the first 14 days, and therefore the replication window, straddle the change. Weeks b3–b6 contain about 10–11k weekly accounts, versus 94–124k in b1–b2. The 42-day distinct count (133,168) is dominated by accounts seen before the change.
   - **What is not established:** these figures alone do not show whether the change reflects user behaviour, platform policy (for example access, pricing, free-tier or rate-limit changes), routing to other chutes, or trace construction, and none is inferred. It is a potential threat to comparability between the replication window and round 1, and to the interpretation of the longer-window robustness check.
2. **Selected-model share declined from 46.9% (b1) to 23–25% (b4–b6).** b3–b6 lie below the 30% low end of the B1a estimate range, so b2–b6 produced 155.9M requests versus the 176–410M estimate. This was an estimate miss, not a limit issue: transfer is fixed by the row groups read.
3. **An input-threshold spike in b6:** 15,415 valid inputs above 163,840 on 04-29 and 2,031 on 04-28, versus 1–312 a day elsewhere. b6's share above 163,840 is 0.070%, versus 0.0004–0.0024% in b1–b5. This affects the 131,072-versus-163,840 cap sensitivity in later stages; it is not acted on here.
4. **Extreme outputs in b5:** two `chat` requests with `ot = 2,142,826` (`it` = 434,257 and 434,188; `completed_at` present; `ttft` null), plus outputs of 1,238,037, 1,080,867 and 1,030,139.
   - b5 has 8 outputs above 131,072; the 42-day total above 131,072 is 28.
   - b1's 192,921 maximum (a `chat_stream` request with `it` = 4,312) is no longer the window maximum.
   - Per the approval, these are retained for later descriptive investigation. **No output-length cap is introduced.**
5. **`invocation_id` leading digit** changes from 2 to 3 on 03-22 and from 3 to 4 on 04-22 (ID jumps of about 9.5e9), with no gap in day coverage. This is recorded only, and no meaning is inferred.
6. **Cached tokens:** `ct` is null in all 224,919,899 rows. No cached-token measurement exists anywhere in the 42-day round-2 window, as in round 1.

### Comparison with documented round-1 W1 (descriptive; round-1 values from documentation only, not reread)

| Quantity | Round-1 W1 (14 days) | Round-2 42 days | Round-2 first 14 days |
|---|---|---|---|
| Offered requests | 103,445,671 (7.39M/day) | 224,919,899 (5.36M/day) | 109,893,485 (7.85M/day) |
| Distinct valid accounts | 64,007 | 133,168 | 130,118 |
| `it`/`ot` both null | 4.465% | 9.947% | 14.772% |
| Only one of `it`/`ot` null; invalid token values | 0; 0 | 0; 0 | 0; 0 |
| Valid zero `it` / `ot` | 2 / 227 | 0 / 10 | 0 / 0 |
| Valid `it` > 131,072 / > 163,840 | 66,123 / 52,965 | 75,044 / 21,180 | 30,296 / 793 |
| Maximum valid `it` / `ot` | 27,790,548 / 36,953 | 6,121,824 / 2,142,826 | 6,121,824 / 192,921 |
| Mean valid `it` / `ot` | 7,541 / 410 | 9,807 / 345 | ≈ 9,696 / ≈ 328 |
| `ct` | null in 100% | null in 100% | null in 100% |

- Round-1 and round-2 identity spaces are separate. Account counts are compared only as aggregates.
- Mean values for the first 14 days are b1+b2 sums divided by valid counts.
- Round-1 population percentiles were approximate (`approx_quantile`), so no percentile comparison is made.

### Pending diagnostic for B2 (recorded, not implemented)

Given the elevated and time-varying missingness, B2 must, before any recorded-token workload result is interpreted, examine:
- **concentration:** how missing-token requests are concentrated across accounts;
- **variation over time:** missingness across minutes, days and weeks, including across the 03-31 account-population change;
- **busy minutes:** missingness in high offered-request-volume and high recorded-token-demand minutes;
- **availability:** relationships with `completed_at` and `ttft` availability;
- **demand patterns:** differences between offered-demand and recorded-token-demand patterns.

The purpose is to assess selection effects in the recorded-token workload. Missing tokens will not be imputed, missing-token requests will not be assumed to be rate-limited, and the approved filtering rules are unchanged.

### Items for approval (no methodology change made)

- **Account-population change at 03-31 12:00 (item 1):**
  - It may affect whether `[03-21, 04-04)` is a comparable round-1 replication and how the 42-day robustness result is read.
  - Possible responses include reporting results before and after the change in addition to the approved windows, or a descriptive-only treatment. **None is adopted without approval.**
  - The approved windows were fixed before these data were seen and are not changed in response.
- **b6 inputs above 163,840 (item 3) and b5 extreme outputs (item 4):** relevant to cap sensitivity and to any later output-length treatment. Existing token rules are unchanged.
- **Next gate:** B2 (filtering and account-minute aggregation) remains pending, with the missingness diagnostic above recorded as a requirement. B3 remains pending.

## Step 5 B2: local token filtering, account-minute aggregation and descriptive diagnostics (December 6, 2026; approved; B3 pending approval)

### Scope and approvals

- Approved B2 scope: local filtering of the six validated round-2 block sources, account-minute aggregation into derivatives with the round-1 schemas, exact conservation, and focused descriptive diagnostics.
- Not done (not authorized): remote access, any further acquisition (including baseline), cross-round identity matching, randomization, cache estimation, throughput, GPU or economic calculations, contacting William Nixon, and fetching external sources.
- Window boundaries, filtering rules and the primary threshold are unchanged. All findings below are descriptive, and no cause is attributed.

### Provenance verified before launch

The following were verified before launch:
- **Plan:** SHA-256 `1db5e880…a3eb`.
- **Acquisition:** `DATASET_COMPLETE.json` (SHA-256 `e8be88b1…2329`) reports 224,919,899 requests. Acquisition status verifies all six block sources against their completion records.
- **Round 1:** round-1 artifacts, the Step 3 run `full_100_seed42_20261206` (`run_complete_verified`, 200 draws) and code fingerprints are unchanged (rotation `da7e62d5…b9e8`, block-wise `2f9876a6…a03f`).
- **Machine state:** memory pressure level 2 (warn), 2.9–3.6 GiB available, swap about 7.7–8.3 GB used, AC power, about 211 GB free disk.

### Token treatment (approved; unchanged from round 1)

- **Eligible request:** a valid account, and `it` and `ot` both present, finite, nonnegative and integer.
- **No filtering on `ct`, `ttft` or `completed_at`.** `ct` null is kept distinct from zero; nothing is imputed; there is no output cap.
- **Exclusion reasons** are mutually exclusive and applied in round-1 order: invalid_account, missing_it_or_ot, non_finite, negative, non_integer, input_above_cap.
- **Derivatives:**
  - **primary:** per-request input cap 131,072, applied as an exclusion, not clipping (`it > 131072` excluded);
  - **sensitivity:** cap 163,840;
  - **offered demand:** all valid-account requests, as a diagnostic.
- **"Recorded"** in the diagnostics means all valid token values, uncapped. **"Missing"** means `it` and `ot` both null; neither is ever null alone.

### Implementation (`src/round2_filtering.py`; launcher `scripts/run_step_5_b2_filtering.py`; commit 2feafe1)

**Processing:**
- Blocks are processed sequentially. Each source is scanned once per day into a combined account-minute file, from which the three derivatives are written with exactly the round-1 schemas. A complete 10,080-minute grid is also written per block.
- All sums are BIGINT, cast only after an integrality guard. DuckDB runs with a 2 GB memory limit, 1 thread and a 30 GB temp ceiling. A block must be subdivided if its projected temp exceeds 27 GB; none needed it.

**Monitoring and checkpoints:**
- A monitor thread samples RSS, temp and kernel memory pressure. There is a 4 GiB RSS review stop (checked after each block) and a 6 GiB hard stop, which interrupts DuckDB.
- Each block is written to a temporary directory, validated, then gets `manifest.json` and `COMPLETE.json` with file checksums and is renamed atomically. A restart reuses verified blocks and quarantines bad ones. An `flock` lock and a run-identity file guard the run directory.

**Preflight gate (`src/machine_state.py`; preserves the B1b driver logic):**
- critical pressure (level 4) stops the run;
- at least 2.5 GiB available memory;
- AC power;
- free disk of at least source rows × 40 B + 40 GB;
- no duplicate job interpreter. This check excludes the process itself and its ancestors, and only Python-named processes are matched.

**Invocation:**
```
.venv/bin/python scripts/run_step_5_b2_filtering.py run --run-dir outputs/step_5_round2_b2/<name> --confirm-approved-b2 [--blocks b1 ...]
.venv/bin/python scripts/run_step_5_b2_filtering.py status --run-dir outputs/step_5_round2_b2/<name> --verify
.venv/bin/python scripts/run_step_5_b2_diagnostics.py --run-dir outputs/step_5_round2_b2/<name> --output outputs/step_5_round2_b2/<file>.json [--boundary '1970-03-31 11:29:00']
.venv/bin/python scripts/profile_step_5_round2_source.py --run-dir outputs/step_5_round2_extract/round2_42day_20261206 --output outputs/step_5_round2_b2/<file>.json
```

**Quantile convention:** x_(⌈nq⌉), one-based, which equals DuckDB `quantile_disc`. Zero-workload minutes are included.

| Period | Minutes | p99 index | Busiest-1% set size |
|---|---|---|---|
| 7 days | 10,080 | x_(9980) | 101 minutes |
| 14 days | 20,160 | x_(19959) | 202 minutes |
| 42 days | 60,480 | x_(59876) | 605 minutes |

The busiest-1% set has ⌈n/100⌉ minutes, ranked by value descending, with ties going to the earlier minute.

**Reproducibility:**
- The B1b driver itself is not committed because it contains a machine-specific absolute path. Its preflight logic is preserved in `src/machine_state.py`.
- The B1b profiler is ported to `src/source_profile.py` plus `scripts/profile_step_5_round2_source.py`. Rerun locally (79 s), it reproduced every finding of `b1b_descriptive_profile.json`; the output JSON is identical apart from timestamps, script hashes and timings.
- Tests: 9 new; the full suite passes (65 tests).

### Execution and resources

- Run directory: `outputs/step_5_round2_b2/round2_42day_b2_20261206/` (Git-excluded).
- **Sessions:** three. They are all recorded in `events.jsonl`, and no data step failed.
  1. Stopped at the b1 preflight: the duplicate-process check matched the launching shell. Fixed by excluding ancestors.
  2. Completed b1, then stopped at the b2 preflight: the check matched a monitoring shell whose command line contained the job name. Fixed by matching only interpreter processes.
  3. Reused the verified b1, and completed b2–b6 (10:43:33–10:46:46 UTC).
- No quarantines. `B2_COMPLETE.json` SHA-256 `2f02e328…42ec`; `run_identity.json` `4fc9cb9e…47b7`; `status --verify` passes for all blocks.

| Block | Total (s) | Peak RSS (ru_maxrss / sampled) | Sampled peak temp | Peak pressure level |
|---|---|---|---|---|
| b1 | 276 (combined 214; accounting 22; validation 19) | 3.02 / 2.95 GB | 15.66 GB (projected 8.63 GB) | 2 |
| b2 | 85 | 3.22 / 3.11 GB | 4.54 GB | 2 |
| b3 | 26 | ≤ 3.22 GB (session peak) | 0.40 GB | 2 |
| b4 | 26 | ≤ 3.22 GB | 0.61 GB | 2 |
| b5 | 25 | ≤ 3.22 GB | 0.44 GB | 2 |
| b6 | 27 | ≤ 3.22 GB | 0.72 GB | 2 |

- ru_maxrss is the process lifetime peak; b3–b6 ran in the same session as b2. The b1 temp exceeded the per-row projection (1.8×) but stayed under the 27 GB subdivision threshold. Revise the projection coefficient before any larger job.
- Diagnostics: about 45 s, max RSS 1.58 GB.

### Artifacts (Git-excluded; checksums in each block's `manifest.json` and `COMPLETE.json`)

Each `blocks/<id>/` directory contains six files:
- `combined_account_minute.parquet`;
- `offered_account_minute_demand.parquet`, `primary_cap_131072_account_minute_tokens.parquet` and `sensitivity_cap_163840_account_minute_tokens.parquet` (round-1 schemas);
- `minute_grid.parquet` (10,080 rows);
- `accounting.json`.

The six blocks total 4,429,264,650 B.

| Block | Combined rows | Primary rows | Sensitivity rows | Block bytes | Combined SHA-256 | Primary SHA-256 |
|---|---|---|---|---|---|---|
| b1 | 48,028,745 | 45,295,295 | 45,300,739 | 2,220,543,489 | `8a5ff453…b141` | `b304a333…2733` |
| b2 | 22,697,347 | 21,297,789 | 21,300,958 | 1,057,549,002 | `a489cb00…6c0b` | `bb9aa80b…d0e0` |
| b3 | 5,785,952 | — | — | 271,430,665 | `8d03b332…707d` | `5a35f8d7…867d` |
| b4 | 6,232,951 | — | — | 291,619,855 | `7558a6c4…ec75` | `d6c465ac…aec1` |
| b5 | 6,065,836 | — | — | 280,699,101 | `bd70cca5…805c` | `9bfb92f9…4e2a` |
| b6 | 6,426,573 | — | — | 307,422,538 | `097dae2e…15e5` | `cd57aa23…713f` |

- Exact row counts for every file are in each manifest's `parquet_rows`.
- Combined rows total 95,237,404 over the 42 days; primary 90,577,882; sensitivity 90,591,206.
- **Diagnostics outputs:**
  - `outputs/step_5_round2_b2/b2_diagnostics_boundary_1200.json`: SHA-256 `3542a841…9ea0`; default boundary 1970-03-31 12:00.
  - `b2_diagnostics_boundary_1129.json`: `be259c46…c4bc`; minute-precise sensitivity boundary.
  - `b1b_profile_reproduction.json`: `ceb54e68…0a1f`.

### Validation and conservation (all passed)

- **Per block:** 42 checks, all passed. Every invocation is accounted for: offered = included + Σ exclusion reasons, per scenario and per day. Aggregate token sums, counts and maxima equal the request-level totals from the source. The cap is respected (the primary maximum included `it` is 131,071). Cap exclusions equal recorded minus included requests. The `ct` counters reconcile. Schemas equal round 1.
- **Across blocks:** the combined blocks equal the full-window request-level accounting. Distinct accounts are computed exactly over the union, never summed across blocks. All sums are exact integers.

**Full 42-day window [1970-03-21, 1970-05-02):**
- **Offered:** 224,919,899 requests; 133,168 distinct accounts; 132,890 accounts with any recorded tokens.
- **Primary (cap 131,072):**
  - included 202,473,255;
  - excluded 22,446,644 (missing `it`/`ot` 22,371,600; input above cap 75,044; other reasons 0);
  - input 1,974,075,717,312 tokens; output 69,930,038,679 tokens;
  - 132,880 eligible accounts; 288 accounts with no eligible workload.
- **Sensitivity (cap 163,840):**
  - included 202,527,119 (21,180 above the cap);
  - input 1,982,025,242,352; output 69,942,834,891;
  - 132,886 eligible accounts; 282 with no eligible workload.
- **Zero-workload minutes:** 125 minutes with zero offered requests; 129 with zero primary workload.

| Per-minute statistic (full window) | p99 = x_(59876) | Maximum |
|---|---|---|
| Offered requests | 12,571 | 41,362 |
| Recorded input tokens | 62,495,245 | 67,052,095 |
| Recorded output tokens | 2,083,631 | 3,381,451 |
| Primary requests | 8,313 | 10,239 |
| Primary input tokens | 62,205,253 | 66,572,698 (03-21 18:43) |
| Primary output tokens | 2,082,834 | 3,373,422 (04-29 01:10) |
| Sensitivity input tokens | 62,474,461 | 67,052,095 |
| Sensitivity output tokens | 2,083,492 | 3,381,451 (04-23 17:07) |

**14-day windows, primary scenario:**

| Window | Offered | Accounts | Included | Missing | Above cap | Eligible / no eligible | Sparse rows | Zero minutes | Input p99 / max | Output p99 |
|---|---|---|---|---|---|---|---|---|---|---|
| w1 [03-21, 04-04) | 109,893,485 | 130,118 | 93,629,184 | 16,234,005 | 30,296 | 129,828 / 290 | 66,593,084 | 8 | 63,315,683 / 66,572,698 | 2,118,478 |
| w2 [04-04, 04-18) | 59,512,765 | 11,470 | 56,086,045 | 3,414,175 | 12,545 | 11,464 / 6 | 11,748,024 | 8 | 34,498,527 / 37,485,956 | 1,217,415 |
| w3 [04-18, 05-02) | 55,513,649 | 12,295 | 52,758,026 | 2,723,420 | 32,203 | 12,287 / 8 | 12,236,774 | 113 | 29,303,717 / 33,475,193 | — |

- w1: input 903,434,928,966; output 30,752,749,847; output maximum 2,285,238; requests p99 8,782; sensitivity input p99 63,646,112.
- w2: input 564,468,761,647; requests p99 3,359.
- w3: input 506,172,026,699; output maximum 3,373,422; sensitivity input p99 29,944,699, maximum 35,976,456.

**Per block, primary scenario:**

| Block | Included | Above cap | Eligible accounts | Zero-workload minutes |
|---|---|---|---|---|
| b1 | 57,373,375 | 17,916 | 124,147 | 7 |
| b2 | 36,255,809 | 12,380 | 93,407 | 1 |
| b3 | 30,168,357 | 7,380 | 9,956 | 4 |
| b4 | 25,917,688 | 5,165 | 10,929 | 4 |
| b5 | 25,158,247 | 3,259 | 11,292 | 113 |
| b6 | 27,599,779 | 28,944 | 11,464 | 0 |

**Zero-request runs within days (newly observed; per-day coverage passed in B1b):**
- 03-24: 09:55 (1 minute), 10:39–10:40 (2), 11:33–11:36 (4);
- 04-01: 00:07 (1);
- 04-07: 14:45–14:47 (3);
- 04-15: 06:29 (1), 08:52 (1), 15:49–15:50 (2);
- **04-19: 12:37–13:59 (83)**;
- 04-20: 04:25–04:35 (11);
- 04-23: 06:27–06:28 (2), 06:30–06:41 (12), 06:46–06:47 (2).

That is 125 minutes in total. Whether these are service outages, collection gaps or true idleness is unknown. They enter the minute grids as zero-workload minutes, as the approved convention requires, and are not removed or imputed.

### The 1970-03-31 change (descriptive; cause unknown)

**Location:**
- The change is at minute level, between 11:28 and 11:29.
- Distinct accounts per minute were about 3,560–3,700 through 11:28, then 643 at 11:29 and 136–148 from 11:30. Offered requests fell from about 4,800 to about 1,550 per minute.
- It was immediately preceded by a missing-token burst from 11:23 to 11:28: 7,559–15,040 offered requests per minute, of which 3,644–11,312 were missing, with `ttft` missing and `completed_at` mostly present.
- At hour level there were 16,681 distinct accounts in the 11:00 hour and 1,048 in the 12:00 hour.

**Boundaries used:**
- The diagnostics use B = 12:00 (hour-aligned, as flagged in B1b) as the default and B = 11:29 as a minute-precise sensitivity. The 12:00 default misplaces about 31 transition minutes into the "before" side. Conclusions are the same under both.
- These are diagnostic boundaries only. No observation window was changed.

**Account groups (B = 11:29):**

| Group | Accounts | Offered before B (missing %) | Offered after B (missing %) |
|---|---|---|---|
| Before only | 119,347 | 76,699,126 (16.10%) | — |
| Both sides | 8,905 | 21,154,424 (16.72%) | 110,082,408 (5.00%) |
| After only | 4,916 | — | 16,983,941 (5.77%) |

- With B = 12:00, the groups are 119,830 / 8,434 / 4,904.
- With a balanced 7 days on each side of 11:29:
  - before only: 98,697;
  - both sides: 7,204 (missing 13.03% before, 3.59% after);
  - after only: 2,612 (3.89%).

**Continuation:**
- Of the 128,252 accounts active before B, 8,905 were active afterwards.
- Accounts from before B active in each later block: b3 7,069, b4 7,466, b5 7,526, b6 7,467.
- Of 74,804 accounts active in the last 24 h before B, 4,410 were active in the first 24 h after.
- 86.6% of post-change requests (110.08M of 127.07M) come from accounts also active before.

**Concentration of offered requests:**

| | Top-1 share | Top-100 / top-10 share | Accounts for share | HHI |
|---|---|---|---|---|
| Before B | 11.07% | top-100 12.9% | 17,231 for 50% | 0.012 |
| After B | 64.12% (64.34% of primary input) | top-10 72.9% | 3,169 for 90% | 0.415 |

**Dominant account `u2_0081968`:**
- It is active in about 99.7–99.99% of minutes in every block.
- Offered-request share by block: b1 10.3%, b2 30.8%, b3 71.5%, b4 62.1%, b5 63.0%, b6 55.0%. Over the full window it has 41.0% of offered requests and 43.1% of primary input.
- Its missing rate is 17.9% before B and 5.2% after.
- Other persistent accounts:
  - `u2_0123905`: after only, from 04-06; about 5.6% of post-change requests;
  - `u2_0057422`: present in all minutes, about 1%.

**Visible in both offered and filtered demand:** the change appears in offered requests and accounts, recorded demand and primary demand alike. Hourly and daily series are in the diagnostics JSON.

**Function names:**
- before B: `chat_stream` 88.0%, `chat` 11.6%;
- after B: `chat_stream` 95.8%, `chat` 3.3%.

**Token, `ttft` and `completed_at` availability:**

| Pattern | Before B | After B |
|---|---|---|
| Tokens recorded; `ttft` and `completed_at` present | 72.9% | 91.6% |
| Tokens recorded; `ttft` missing | 10.9% | 3.3% |
| Tokens missing; `ttft` missing; `completed_at` present | 8.6% | 0.9% |
| Tokens, `ttft` and `completed_at` all missing | 7.7% | 4.2% |

**Not inferred:**
- churn, bans, rate limiting, or any pricing, access-policy or serving cause;
- that the unchanged rehash round rules out a measurement, collection or routing change. A same-round identity continuity of 8,905 accounts is consistent with an unchanged identity hash, but it does not exclude a change in which requests were collected or routed to this chute.

### Candidate external hypothesis (unverified; recorded only)

**The hypothesis:**
- A secondary source, [rpwithai.com, "Chutes is no longer free"](https://rpwithai.com/chutes-is-no-longer-free/), dated July 12, 2025, reports that Chutes ended free access around July 10–12, 2025. Under the new terms, a $5 deposit gave access to up to 200 free messages per day.
- It was provided by the user. It was **not fetched or verified** during B2.

**Conditional date arithmetic:**
- If normalized 1970-01-01 corresponded to 2025-04-11, then 1970-03-31 (normalized day 89) would correspond to 2025-07-09.
- That calendar mapping is **unverified**. The dataset README says normalized timestamps do not identify original dates.

**Evidence that would strengthen it:**
- author confirmation of the timestamp-normalization procedure and calendar offset;
- independent primary verification of the policy change and its effective date;
- a matching discontinuity at the same normalized timestamp in other models plausibly affected by the policy;
- the absence of such a discontinuity in unaffected models or customer populations.

**Evidence that would weaken it:**
- a different calendar offset;
- no matching change in other affected models;
- evidence of a measurement, collection, routing or trace-construction change at that time.

**Limits:**
- A matching date would establish temporal correspondence, not causation.
- The hypothesis is **not** used to select boundaries, windows, thresholds, randomization methods or any other empirical assumption, and it was not investigated empirically.

### Missingness (selection diagnostic required by B1b; descriptive)

**Rates:**
- overall 9.95%; before B 16.24%, after B 5.10% (B = 11:29);
- by window: w1 14.77%, w2 5.74%, w3 4.91%;
- by block: 16.9 / 11.2 / 6.1 / 5.4 / 6.6 / 3.3%.

**Concentration across accounts:**
- 120,745 of 133,168 accounts have at least one missing-token request.
- Shares of missing requests: top-1 27.5% (`u2_0081968`, 6,160,818 missing, for a 6.7% own missing rate); top-10 31.5%; 4,837 accounts make up 50%. HHI 0.077.
- The top-10 accounts by missing requests account for 46.1% of offered requests.
- Missing rate per account (accounts with at least 100 requests): p50 10.9%, p90 28.4%, p99 49.8%.

**Variation over time:**
- Missing rate per minute (non-empty minutes): p50 4.9%, p90 10.5%, p99 65.1%, maximum 100%.
- By hour of day: about 5% overnight, peaking at 24.1% in the 12:00 hour and 21.3% at 13:00. Normalized hours are not wall-clock hours.

**Busiest-1% minutes**, ranked by each quantity, missing rate inside the set versus outside:

| Ranking quantity | Full window (605 min) | w1 (202 min) | w2 | w3 |
|---|---|---|---|---|
| Offered requests | 71.0% vs 7.0% | 77.1% vs 12.2% | 46.7% vs 5.0% | 18.1% vs 4.7% |
| Recorded input | 7.1% vs 10.0% | 6.8% vs 14.9% | — | — |
| Recorded output | 7.7% inside | — | — | — |

- In the full-window offered-request set, `ttft` is missing for 73.8% of requests inside and `completed_at` for 4.1%. All 605 minutes fall before B.
- Over the full window, the offered-request busiest set has **zero overlap** with the recorded-input, recorded-output and primary-input busiest sets. In w2 the overlap with the recorded-input set is 12 minutes.

**Interpretation:**
- The busiest minutes by offered requests are dominated by missing-token bursts. The busiest minutes by recorded tokens have *below-average* missingness.
- So the recorded-token capacity proxy and an offered-request proxy select entirely different peak minutes. This is a material selection caveat for interpreting the recorded-token workload.
- Not assumed: that missing-token requests were rate-limited, that they consumed or did not consume GPU work, or any imputation.

**Correlations (Pearson, per minute):**
- offered requests versus missing requests: full 0.78, w1 0.82, w3 0.30;
- offered versus recorded requests: full 0.78, w1 0.64, w3 0.89.

**Comparison with round 1** (definitions comparable; round-1 values from existing documentation): round-1 W1 missingness was 4.465%, with 7 zero-workload minutes, 63,883 eligible and 64,007 offered accounts.

### Extreme outputs (descriptive; no output threshold introduced)

**Counts of `ot` above each threshold:**

| Threshold | Requests | Accounts |
|---|---|---|
| > 16,384 | 566 | 51 |
| > 32,768 | 48 | 6 |
| > 131,072 | 28 | 3 |
| > 1,000,000 | 5 | 2 |

**Accounts with outputs above 1M:**
- `u2_0144376` (04-24, 15:04 and 15:06): two outputs of 2,142,826 with inputs of 434,257 and 434,188; `chat`, no `ttft`, durations 9.0 and 10.4 s.
- `u2_0099985` (04-23, 16:05–17:21):
  - outputs of 1,238,037, 1,080,867 and 1,030,139 with inputs of 190–229k;
  - plus three requests at 17:07 with output 790,835 and inputs of 152,546–152,547, lasting 3.4–8.0 s.

**Which survive the caps:**
- All requests with outputs above 1M are excluded by **both** caps, through their inputs.
- The three 790,835-output requests survive the 163,840 cap only. They drive the sensitivity-scenario output maximum (3,381,451 at 04-23 17:07), contributing about 70% of that minute.
- 20 of the 28 outputs above 131,072 come from `u2_0044043`, on 03-21/22 and 03-25. These are `chat_stream` requests with inputs of about 3.2–4.7k, outputs of 131–193k, TTFT 1.9–26 s and durations of 60–241 s. They survive the primary cap and each contributes about 6–9% of its minute's output.
- The multi-million outputs completing in seconds are implausible as generated tokens at normal decode rates. Their reliability is an open question for the author; it is not adjudicated here.

**Provisional descriptive diagnostic (not a derivative; the primary derivative is unchanged):**
- Excluding outputs above 131,072 moves the full-window primary output p99 from 2,082,834 to 2,081,295. The maximum is unchanged and the busiest-set overlap is 589/605.
- In w1 the p99 moves from 2,118,478 to 2,116,254.
- Excluding outputs above 1M changes nothing in the primary scenario.
- **Not material for the primary scenario.** It is potentially material for the sensitivity-scenario output maximum: any output-maximum result reported under the 163,840 sensitivity should note the 04-23 17:07 records.

### Threshold comparison: 131,072 (primary) versus 163,840 (sensitivity)

**Full window:**
- **Between the caps** (131,072 < `it` ≤ 163,840): 53,864 requests, 7,949,525,040 input and 12,796,212 output tokens. 176 accounts; top-1 share 55.2%; 15 accounts make up 90%.
- **Above 163,840:** 21,180 requests, 4,370,518,002 input tokens. 178 accounts; top-1 share 88.2%; HHI 0.78.
- **Effect of the higher cap:** input p99 +0.433% and maximum +0.72%.
- **Busiest-set overlap** between the scenarios: input 556/605, output 601/605, requests 604/605.

**Block b6 and 04-29:**
- In b6 the sensitivity input p99 is +3.41% and the maximum +7.47%; input busiest-set overlap is 44/101.
- 04-29 minutes in the primary versus sensitivity input busiest sets: b6 46 versus 86; w3 63 versus 139.

**Spike days:**
- 03-21: 3,051 between the caps;
- 04-28: 1,562 between, 2,031 above;
- 04-29: 4,741 between, 15,415 above;
- also 04-30 and 05-01.

**The 04-28/29 requests above 163,840:**
- Mostly one or two accounts per hour.
- `u2_0048357`: 16,479 requests, 3,227,522,704 input tokens; inputs 163,870–261,118; median output 1.
- `u2_0207680`: 817 requests (04-29, 09:24–11:35).
- On 04-29, input quantiles above 163,840 are p50 192,796, p90 225,807 and p99 246,315, with 876 distinct values.

**Threshold decision:** 131,072 remains primary; it was fixed before these results and is not selected by outcome. The w3 and b6 sensitivity differences are driven by one or two accounts and should be reported alongside the primary results.

### Uncertainties

- the cause of the 03-31 change, and whether it reflects users, policy, routing or collection;
- the meaning of missing-token requests, and the selection they induce in peak minutes;
- the reliability of the extreme outputs;
- the causes of the within-day zero-request runs;
- the dominance of a single near-always-on account after 03-31, which limits what account re-timing can change;
- the calendar mapping, which remains unknown.

### Questions for a future consolidated William Nixon follow-up (not contacted; no email drafted)

These add to the open question recorded in Step 2 about the historical context-length policy.
1. The timestamp-normalization procedure and the calendar offset of normalized 1970-01-01, if releasable.
2. Whether the discontinuity at normalized 1970-03-31 11:29 for this chute reflects a known collection, routing, trace-construction or service change.
3. Why the missing-token rate varies over time (16% versus 5%, and bursts of up to 100% of a minute) and whether its meaning changed.
4. Whether `ot` values above 1M with second-scale durations are reliable, and how `ot` is measured.
5. Whether the within-day zero-request runs (e.g. 04-19, 12:37–13:59) are collection gaps or service outages.

### Proposed B3 design (recommendation only; not implemented; requires approval)

**Retain all approved objectives unchanged:**
- the three 14-day replications w1–w3, each with the four existing counterfactual experiments: whole-day rotations, matched top-10-fixed rotations, coupled random-minute rotations, and independent within-week rotations;
- the full 42-day whole-day circular rotation;
- the full 42-day within-week rotation;
- the 163,840 sensitivity.

No window is replaced.

**Why w1 needs caution:**
- It straddles the 03-31 change. A whole-day circular rotation within w1 moves pre-change accounts (about 128k, low concentration) into post-change days and vice versa. The counterfactual therefore mixes the two regimes in ways the observed trace never did.
- The same applies to the 42-day rotations.

**Proposed minimal addition: one regime-preserving sensitivity.** It would be reported alongside, not instead of, the approved experiments.
- Rotations are restricted to within each regime: [03-21 00:00, 03-31 11:29) and [03-31 11:29, 05-02).
- 11:29 is the minute-precise location observed in B2. Using it would be a diagnostic choice made after seeing the data, and must be labelled as such.
- **The noon-versus-midnight boundary:** whole-day rotation needs day-aligned domains, but the change occurs mid-day. Options:
  - (a) treat 03-31 as a mixed transition day, held fixed in place and excluded from the rotation domains;
  - (b) use within-regime minute-offset circular rotation over each regime's exact minutes.
  - Either way, the boundary is never silently relabelled from 11:29 to 00:00 or 12:00. Option (a) is recommended for the whole-day experiments and (b) for the coupled-minute experiment.
- **Applied to:** w1 (the only straddling 14-day window) and the 42-day designs. w2 and w3 lie wholly after the change, so they are unaffected.

**Optional further proposal:** a sensitivity that holds `u2_0081968` fixed, because it is active in about 99.7–99.99% of minutes and supplies up to 71.5% of a block's requests. This is a proposal only.

**Pending approval:** the random seeds, the number of draws and the convergence criterion. No randomization has been implemented or run.

## Step 5 B3a: expanded-window randomization methodology, implementation and synthetic validation (December 6, 2026; approved; empirical runs pending approval)

### Scope

**Approved in B3a:**
- finalize, implement and synthetically validate the expanded-window randomization;
- verify the B2 inputs;
- run a read-only missingness check;
- estimate resources and propose a pilot.

**Not done (not authorized):** empirical randomization or pilot draws, filtering reruns, acquisition, remote access, cache, throughput, GPU or economic work, or contacting William Nixon.

The observation windows, the token treatment, 131,072 as the primary cap and 163,840 as the required sensitivity are all unchanged.

### Verified inputs (read-only)

**B2 run:**
- `status --verify` passes for all six blocks: file checksums match the B2 manifests and `B2_COMPLETE.json` (`2f02e328…42ec`) is present.

**Recomputed independently from the B2 derivative files:**
- **Offered:** 224,919,899 requests across 133,168 accounts; 22,371,600 missing-token requests; 95,237,404 rows.
- **Primary:** 202,473,255 included requests across 132,880 eligible accounts; 1,974,075,717,312 input and 69,930,038,679 output tokens; 90,577,882 rows.
- **Full-window per-minute input, primary:** p99 = x_(59876) = 62,205,253; maximum 66,572,698.
- **Sensitivity:** 202,527,119 requests across 132,886 accounts.
- **Nested populations:** an anti-join confirms primary accounts ⊆ sensitivity accounts ⊆ offered accounts.

**Schemas:** the primary and sensitivity derivatives keep the round-1 token schema. The offered derivative carries `offered_request_count` and `jointly_missing_it_ot_requests`.

**Round 1 is unchanged:**
- derivative SHA-256 `5fe7a634…6e91`;
- the run `full_100_seed42_20261206` verifies (`run_complete_verified`; 200 of 200 draws valid);
- the runner implementation fingerprint is still `da7e62d5…b9e8` after the refactor, and a regression test now asserts it.

### Experimental design (approved; implemented; not executed)

**Windows and master seeds** (fixed before any B3 outcome; hard-coded in the launcher):

| Window | Interval | Seed | Experiments |
|---|---|---|---|
| W1 | [1970-03-21, 1970-04-04) | 5201 | whole_day, top10_fixed, random_minute, within_week, **regime_whole_day**, whole_day_cap163840 |
| W2 | [1970-04-04, 1970-04-18) | 5202 | whole_day, top10_fixed, random_minute, within_week, whole_day_cap163840 |
| W3 | [1970-04-18, 1970-05-02) | 5203 | same as W2 |
| full_42d | [1970-03-21, 1970-05-02) | 5242 | whole_day, within_week (six weeks), regime_whole_day, dominant_fixed_whole_day, dominant_fixed_regime_whole_day, whole_day_cap163840, regime_whole_day_cap163840 |

**Transformations.** Every account's request count, input tokens, output tokens, offered requests and missing-token requests move together under one offset.
- **Whole-day:** offset U{0..days−1} × 1440, circular over the window.
- **Top-10-fixed:** the whole-day offsets, with the window's top 10 accounts by primary included input held at zero. Ranking: input descending, then `user_id`. Identities are fixed across draws.
- **Random-minute:** the whole-day offset plus an independent U{0..1439}.
- **Within-week:** an independent U{0..6} × 1440 inside each consecutive seven-day block; nothing moves between blocks. Outcomes are reported for the combined vector and for each block: `first_half` and `second_half` for 14 days (round-1 names), `week_1`…`week_6` for 42 days.
- **Regime-preserving whole-day** (W1 and full_42d):
  - Partition: pre-transition complete days [03-21, 03-31), 10 days; the mixed transition day [03-31, 04-01), held fixed; post-transition complete days [04-01, window end), 3 days in W1 and 31 in full_42d.
  - Offsets: U{0..9} × 1440 within the pre interval and U{0..post_days−1} × 1440 within the post interval.
  - Nothing crosses an interval boundary, and per-account request and token totals are preserved within each interval.
- **Dominant-account-fixed** (full_42d): the same draw's offsets, with `u2_0081968` held at its original timestamps. Applied to both the unrestricted and the regime-preserving whole-day rotations, so they are matched draws.
- **163,840-cap sensitivity:** the same draw's offsets applied to the sensitivity derivative (matched draws). It covers whole-day in W1–W3, and whole-day and regime-preserving in full_42d.

For 14-day windows, the first four transformations reproduce round 1 exactly. The synthetic test compares vectors and metrics against `compute_account_rotation_draw`, and the offset streams against `make_account_rotation_offsets`.

**The regime boundary:**
- It is data-derived. B2 located the account-population discontinuity between 1970-03-31 11:28 and 11:29. It is neither a midnight nor a noon change, and it is not described as one.
- Holding the whole mixed day fixed is an implementation choice. It keeps every rotation a whole-day rotation, which preserves time-of-day patterns. The cost is that this day's workload, about 1/42 of the minutes, is never re-timed.
- Every regime-experiment draw records whether the fixed day contributes to the tail:
  - the transition-day maximum of input, output and offered demand;
  - the number of busiest-1% minutes (input, output, offered) that fall within it.
  The real vector records the same.
- The regime-versus-unrestricted contrast is a descriptive sensitivity, not an independently identified causal effect.
- The unverified free-access hypothesis plays no role in this boundary or in any randomization choice.
- Minute-offset regime-preserving variants are deferred as possible later sensitivities, needing approval.

**Why W1 needs caution:**
- Unrestricted W1 rotations move the about 128k mostly pre-change, low-concentration accounts into post-change days, and the post-change accounts into pre-change days. That produces account mixtures the observed trace never contained.
- W1 is retained unchanged as a replication. The regime-preserving W1 experiment shows how much of the W1 result depends on that mixing.

**The dominant account `u2_0081968`.** Its exact concentration in the primary filtered workload, verified read-only with the engine's query:

| Interval | Included requests | Input tokens | Output tokens |
|---|---|---|---|
| Full 42 days | 42.54% | 43.11% | 44.47% |
| Pre-transition days | 10.65% | 11.13% | 11.54% |
| Transition day | 35.59% | 35.26% | 36.20% |
| Post-transition days | 63.92% | 64.19% | 64.31% |

- It ranks first by primary input over the 42 days, with 851,017,698,104 input tokens and 60,324 active minutes.
- Its offered-request share is 41.04% and its missing-token share 27.54%. The offered share is close to, but not equal to, the token-demand share.
- **How this differs from top-10-fixed:**
  - Top-10-fixed (14-day windows) holds a window-specific set of 10 accounts, chosen by a predeclared ranking, and is part of the original replication design.
  - Dominant-fixed (42 days) holds one named account that B2 identified descriptively. It isolates how much of the 42-day result comes from re-timing that one near-always-on account.
- Neither is a complete decomposition of interactions between large and small accounts, and neither shows that large-account interactions are irrelevant.

### Offered-request companion analysis

- Every primary experiment also produces an offered-request vector and a missing-token request-count vector. Both come from the B2 offered derivative, moved by the same account offsets as the filtered workload.
- The offered and missing values are stored as separate columns; included-request counts are never substituted for them. Sensitivity experiments store null offered columns, because the offered vector of the matched primary experiment is identical.
- Offered p99 and maximum (`offered_request_count_p99`, `_max`) are reported separately from included-request outcomes.
- **Shared account order (the seed mapping).** Random streams are consumed sequentially in a fixed order, as in round 1:
  1. tier 0: accounts with primary workload in the window, ascending;
  2. tier 1: further accounts with sensitivity workload, ascending;
  3. tier 2: offered-only accounts, ascending.
- Tier 0 alone is exactly the round-1 ordering, so adding sensitivity-only or offered-only accounts cannot change any eligible account's offsets. The approved filtered-workload randomization is therefore unchanged; a test confirms identical draws with and without offered-only accounts.
- Every shared account receives the same offset in every scenario. A test confirms that offered minus missing equals the matched 163,840-cap request vector, minute for minute.
- **Population differences, from B2 window summaries:**

  | Window | Primary eligible | 163,840 eligible (sensitivity-only) | Offered (offered-only) |
  |---|---|---|---|
  | W1 | 129,828 | 129,834 (+6) | 130,118 (284) |
  | W2 | 11,464 | 11,464 (0) | 11,470 (6) |
  | W3 | 12,287 | 12,287 (0) | 12,295 (8) |
  | full_42d | 132,880 | 132,886 (+6) | 133,168 (282) |

- **Exact totals:** global and per-period totals of offered and missing requests are conserved exactly. Per-account totals are preserved by construction, as the synthetic tests verify.
- This analysis measures invocation-count alignment. It does not measure latent compute demand or GPU capacity. No token requirements are imputed for missing-token requests, and no GPU work is inferred for them.

### Read-only missingness check (existing B2 diagnostics; explicit denominators)

**Concentration across accounts:**
- 120,745 of 133,168 accounts (90.7%) have at least one missing-token request.
- Of the 22,371,600 missing-token requests:
  - `u2_0081968` holds 27.54% (6,160,818);
  - the top 10 accounts hold 31.45%, and the top 100 hold 32.82%;
  - the top 1% of accounts (1,208) hold 39.18%;
  - 4,837 accounts (3.6%) make up 50%, and 45,329 (34.0%) make up 90%;
  - HHI 0.076.
- So missingness is partly concentrated in one account, with a broad tail.
- Per-account missing rate, among the 109,539 accounts with at least 100 requests: p50 10.9%, p90 28.4%, p99 49.8%.

**TTFT and completion-timestamp availability:**

| Requests | Denominator | TTFT missing | `completed_at` missing |
|---|---|---|---|
| Missing tokens | 22,371,600 | 22,371,600 (100%) | 12,862,379 (57.49%) |
| Recorded tokens | 202,548,299 | 14,854,443 (7.33%) | 0 (0%) |

**Before and after 11:29:**

| Group | Before 11:29 | After 11:29 |
|---|---|---|
| Missing-token requests with `completed_at` missing | 7,491,266 / 15,887,196 (47.15%) | 5,371,113 / 6,484,404 (82.83%) |
| Recorded-token requests with TTFT missing | 10,662,470 / 81,966,354 (13.01%) | 4,191,973 / 120,581,945 (3.48%) |

Descriptive only. No failure cause is inferred, and the workload definitions are unchanged.

### Implementation (code commit separate from this documentation)

**`src/checkpointed_rotation.py`:**
- **Draw engines:** the runner now takes a pluggable draw engine. The default `Round1Engine` wraps the unchanged round-1 functions, so the fingerprint is unchanged. Validators can be passed to `validate_draw_checkpoint` and `read_run_status`.
- **Optional safeguards,** all off by default, so round-1 behavior is unchanged:
  - RSS review stop after a draw;
  - RSS hard stop, which interrupts the running DuckDB query;
  - critical memory pressure, polled at heartbeat and interrupting the same way;
  - preflight before each draw.
  Each stop is recorded as a resumable state with an event.
- **Retained:** deterministic resumption, atomic per-draw checkpoints, read-back validation, run-identity checks, quarantine, durable completion markers, telemetry and the hard per-draw watchdog.

**`src/expanded_rotation.py`:**
- `WindowSpec`, `RegimePartition`, `SourceFiles` and the minute layout; tiered account ordering; named-stream offsets; SQL mapped-index expressions; one aggregation per experiment (the token derivative plus, for primary experiments, the offered derivative); statistics and tables; identity; identity-driven validation.
- **Identity:**
  - source checksums, verified against the B2 manifests;
  - window derivative summaries, with integrality checks (token sums must be integer-valued, nonnegative and below 2^53, so float64 sums are exact);
  - tier counts and digests, the top-10 set, and the dominant-account concentration;
  - the regime partition;
  - real (unshifted) statistics and per-period totals, plus transition-day hashes;
  - the projected-temp check (27 GB subdivision threshold), schemas and the implementation fingerprint.
- **Per-draw validation** happens on read-back, before the completion marker. It checks:
  - exact schema and minute grid, with statistics recomputed from the stored vectors;
  - global conservation of included, offered and missing counts and tokens;
  - weekly blocks recombining to the full vector, with per-week totals equal to the real totals;
  - per-interval totals of regime experiments equal to the real totals;
  - the transition day exactly equal to the real day, by hash;
  - null patterns of the companion columns.
- **Limit of aggregate validation:** a move inside one period that leaves every statistic unchanged cannot be detected from aggregates, as in round 1. Committed files are protected by SHA-256.
- **Per-draw outputs:** aggregate minute vectors only, with joint columns `request_count`, `it_tokens_sum`, `ot_tokens_sum`, `offered_request_count`, `missing_token_request_count`. The real vectors go to `real_vectors.parquet`. No shifted account-minute data are written.

**`src/b3_convergence.py`:** the prospective criterion, described in the next section.

**`scripts/run_step_5_b3_randomization.py`:**
- Subcommands: `describe` (reads no data), `status [--verify]`, and `run`.
- `run` requires `--confirm-approved-empirical-run`. It checks `B2_COMPLETE.json` and accepts research run directories only under `outputs/step_5_round2_b3/`.
- `--pilot` requires `outputs/step_5_round2_b3_pilot/` and uses master seed + 1,000,000, so a pilot draw is never a research draw and cannot be combined with one.
- Resource settings: DuckDB 2 GB, 1 thread, 30 GB temp; RSS review 4 GiB and hard stop 6 GiB; pressure polling; a preflight gate before each draw (pressure, available memory of at least 2.5 GiB, swap recorded, AC power, disk headroom, no duplicate job); a per-draw watchdog of 1,800 s.
- Both new run roots are Git-excluded.

### Seeds and prospective convergence criterion

**Seeds and draws:**
- Seeds as listed above: W1 5201, W2 5202, W3 5203, full_42d 5242. Matched sensitivity experiments share each window's draws.
- Proposed initial draws: 100 per experiment.

**Monitored (gating) outcomes:** for every experiment, the full-period p99 and maximum of input tokens, output tokens and included requests. For experiments with the offered companion, also the p99 and maximum of offered requests.

**Rules** (`src/b3_convergence.py`), each against a fixed scale R, the real outcome:
- **Stability:** |mean₁₀₀ − mean₇₅| ≤ 0.01·|R|.
- **Precision:** MCSE₁₀₀ = sd/√100 ≤ 0.002·|R|.
- Sensitivity outcomes use the 163,840-cap real value as R.

**Gating paired contrasts** (same draw index; d = A − B):
- top10_fixed − whole_day; random_minute − whole_day; within_week − whole_day; regime_whole_day − whole_day;
- dominant_fixed_whole_day − whole_day; dominant_fixed_regime_whole_day − regime_whole_day;
- whole_day_cap163840 − whole_day; regime_whole_day_cap163840 − regime_whole_day.

The same two rules apply to d, with scale equal to the primary real value of the same metric. The contrast itself is never the denominator, because it can be near zero.

**Zero scale:** if R = 0, the outcome counts as met only if every draw is exactly zero; otherwise it is `undefined_scale` and counts as not met.

**Reporting:** mean and MCSE at 25, 50, 75 and 100 draws. Weekly and half-period outcomes are reported but do not gate.

**If the criterion is not met:**
- The recommended draw count is the maximum, over failing outcomes, of n·(MCSE / limit)² for precision failures and 2n for stability failures, rounded up to a multiple of 25.
- The run stops for approval and is never extended automatically.
- Seeds and rules are not changed in response to observed effects.

**Retrospective check, planning only, not a B3 outcome:** applied to the existing round-1 100-draw results, the criterion would pass every p99 outcome. Output-token maxima would narrowly fail (MCSE 0.21–0.23% of the real value against the 0.2% limit, recommending 125–150 draws), so round-2 maxima may need more draws.

**Scope of Monte Carlo precision:** it describes the randomization of this trace only. It does not capture uncertainty across historical periods, workload regimes, token treatment, trace measurement or future traffic.

### Synthetic validation (`tests/test_expanded_rotation.py`; 27 new tests; full suite 92 passed in 9.4 s)

The tests cover:
- **Round 1:** the fingerprint is unchanged; 14-day vectors, metrics and offset streams are reproduced exactly; a hand-checkable toy mapping (whole-day wrap, regime intervals, a fixed transition day, a held dominant row).
- **Windows and quantiles:**
  - window lengths of 3, 14, 21 and 42 days, with offsets restricted to whole days;
  - six-week within-week rotation, where every row stays in its week and weekly totals are exact;
  - the p99 order statistic x_(9980), x_(19959), x_(59876) and busiest-set sizes 101, 202, 605;
  - a real-size 42-day payload of 181,440 rows for two experiments, with zero-workload minutes retained.
- **Regime experiments:**
  - partition validation (missing, non-aligned, non-one-day and empty-interval partitions are rejected);
  - 14- and 42-day regime rotations with the transition day held exactly;
  - no account-minute crossing an interval, and exact per-account, per-interval totals.
- **Dominant account:**
  - it is held, and every other account keeps the unrestricted offsets;
  - the difference vector equals the dominant account's own real-minus-rotated vector.
- **Offered and sensitivity matching:**
  - offered-only accounts leave filtered draws unchanged;
  - shared offsets across offered, missing and sensitivity vectors;
  - non-nested populations are rejected.
- **Integrity:**
  - tampered values and across-interval moves are rejected;
  - integer-precision guards (fractional sums, sums at or above 2^53);
  - checksum and projected-temp guards.
- **Runner behavior:**
  - deterministic, order-independent and batched resumption, byte-identical to an uninterrupted run;
  - tampered checkpoints are rejected by `status --verify`, quarantined on resume and recomputed identically;
  - a changed seed is refused;
  - RSS review, preflight failure and hard stop are each resumable;
  - critical pressure interrupts a running DuckDB query, leaving no false completion.
- **Criterion and launcher:**
  - the convergence criterion (met, precision failure and recommendation, stability failure, zero and undefined scale, contrast scales);
  - the launcher's fixed windows, seeds, experiments, partition and pilot separation.

### Resource estimates (from measured B2 sizes and round-1 timing; unmeasured until a pilot)

**Basis:**
- Round 1 took 5.08 s per four-experiment draw over 50.0M rows, about 25 ns per row scanned and including per-draw overhead. Peak sampled RSS was 2.35 GB.
- Round 2 scans the token derivative and, for primary experiments, the offered derivative.
- Generating offsets for 130–133k accounts adds about 0.5–1 s per draw in Python.

| Run | Rows (primary / offered) | Row-scans per draw | Estimated s/draw | 100 draws | Output per 100 draws |
|---|---|---|---|---|---|
| W1 | 66.6M / 70.7M | ≈753M | ≈20 (15–45) | ≈35 min (25–75) | ≈0.25 GB |
| W2 | 11.7M / 12.0M | ≈107M | ≈3–6 | ≈5–10 min | ≈0.2 GB |
| W3 | 12.2M / 12.5M | ≈111M | ≈3–6 | ≈5–10 min | ≈0.2 GB |
| full_42d | 90.6M / 95.2M | ≈1,110M | ≈30 (25–75) | ≈55 min (40–125) | ≈0.85 GB |

- **Total for the four windows at 100 draws:** about 1.7 h nominal, at most about 4 h, sequential. Each session also rebuilds the identity in about 1–3 minutes (checksums of up to about 2.9 GB, plus about 14 aggregate scans).
- **Early versus late windows:** W1 and full_42d have about 6–9 times W2's rows and about 11 times its accounts, so their run times differ by roughly an order of magnitude.
- **Memory:** DuckDB at 2 GB, plus up to about 0.3 GB of per-draw Python vectors for full_42d (484k vector rows). Expected peak RSS is about 2.5–3.5 GB, below the 4 GiB review threshold. This is unverified.
- **Temp:** rotation queries hash-join a small offset table and aggregate to at most 60,480 groups, so little or no spill is expected. This is unmeasured; the 30 GB cap applies.
- **Persistent outputs:** about 1.5 GB for all research runs. Free disk was about 211 GB.

### Proposed performance pilot (not executed; requires approval)

**Purpose:** measure the generalized engine on real data (seconds per draw, RSS, temp, output bytes, identity time). Pilot outcome values would not be inspected or reported.

**Isolation:**
- runs go under `outputs/step_5_round2_b3_pilot/` with `--pilot`;
- seeds are the approved seed + 1,000,000, so pilot draws differ from every research draw, and the run identity prevents combining them;
- pilot artifacts are kept apart from research artifacts and can be deleted after the report.

**Sequence:**
1. **P1, W2, 2 draws:** the smallest window, an end-to-end check. Includes the identity build, which verifies the real vectors against the B2 window summaries. About 1–2 min.
2. **P2, W1, 2 draws:** the largest account population; tests whether per-row cost grows with about 130k accounts. About 2–4 min.
3. **P3, full_42d, 2 draws:** the largest payload and all regime and dominant-account paths. About 3–5 min.

W3 is structurally identical to W2, so it is omitted. Stop and report after each stage if any resource threshold is crossed.

### Recommended empirical execution sequence (after pilot approval and results)

1. Run W2, W3, W1 and then full_42d at 100 draws each: smallest to largest, one process at a time, in batches of 25 using `--max-new-draws`.
2. After each window, produce the convergence report at 25, 50, 75 and 100 draws.
3. If a gating outcome or contrast fails, stop and ask for approval of the recommended draw count.
4. Interpretation and reporting are a separate stage.

### Interpretation constraints (carried forward)

- Offered invocation demand is not recorded-token workload.
- Missing-token requests have unknown token requirements and unknown GPU-work implications.
- The 03-31 discontinuity is observed; its cause is unknown.
- The free-access policy change and the calendar mapping are unverified hypotheses.
- Regime-preserving rotation addresses one source of nonstationarity. It does not remove all trends, and it does not identify a causal effect.
- Dominant-account-fixed results do not show that large-account interactions are irrelevant.
- The 125 zero-request minutes remain part of the observed workload; their causes are unknown.
- W1–W3 are replication evidence. They are not automatically independent samples and do not form a confidence interval.
- Token-demand contrasts are not GPU capacity, cost or power premiums.

### Outstanding questions for William Nixon (preserved; not contacted)

1. The timestamp-normalization procedure and calendar offset.
2. The cause of the account-population discontinuity at normalized 1970-03-31 11:29.
3. The meaning and measurement of missing `it`/`ot`, and why missingness varies over time.
4. The historical context limit and `max_model_len` for the chute, and whether `it` is measured before or after truncation (Step 2).
5. The reliability of extreme `ot` values.
6. Within-day zero-request runs.

## Step 5 B3b: empirical performance pilot (December 6, 2026; approved; research runs pending approval)

### Scope and seeds

- **Approved pilot seed convention:** pilot master seed = research master seed + 1,000,000.

  | Window | Research seed | Pilot seed |
  |---|---|---|
  | W1 | 5201 | 1005201 |
  | W2 | 5202 | 1005202 |
  | W3 | 5203 | 1005203 |
  | Full 42 days | 5242 | 1005242 |

- Pilot draws are never research draws. They are not part of any research estimate. Because the seeds differ, the run identities differ, and the runner refuses to combine them.
- **Executed:** exactly the three authorized stages, run sequentially: W2, W1 and full_42d, two draws each, each with its complete approved experiment configuration. W3 was not run.
- **Inputs:** only the validated local B2 derivatives (plus, for validation only, the B2 minute grids and diagnostics). No remote access, no request-level source access, no filtering rerun, and no research-run directory.
- **Purpose:** implementation validation and resource measurement only. Pilot real-versus-shifted values, including the transition-day contribution statistics, were not inspected, reported or used for any choice.
- **Code:** commit `ce3039f`, unchanged, with a clean working tree. Engine fingerprint `7fd8bbb4…`; round-1 fingerprint `da7e62d5…b9e8`.

### Preflight before each stage (all passed)

- **Round 1:** derivative SHA-256 `5fe7a634…6e91`; the round-1 run verified 200 of 200 draws; fingerprint unchanged.
- **B2:** `B2_COMPLETE.json` `2f02e328…42ec`; `status --verify` passed for all blocks before the pilot. Each run identity re-verified every source checksum against the B2 block manifests.
- **Design:** the window, pilot seed, experiments, streams and partition were confirmed with `describe`.
- **Machine gate:** AC power on; pressure level 2 (the baseline); 3.20, 3.42 and 3.38 GB available; swap 6.7–7.1 of 8.2 GB used; about 209 GB free; no duplicate or incompatible job.
- **Initial blocker:** the first gate check failed because the machine was on battery. No stage was launched until AC power was connected.
- **Settings:** the launcher's approved configuration: DuckDB 2 GB, 1 thread, 30 GB temp; 27 GB projected-temp threshold; RSS review 4 GiB and hard stop 6 GiB; critical-pressure stop; preflight before each draw; 1,800 s per-draw watchdog.
- **Launch:** detached with `nohup`, tracked by PID. An external sampler (`outputs/step_5_round2_b3_pilot/tools/sample_process.py`, Git-excluded) recorded RSS, pressure, available memory, swap and temp every 2 s.

### Executed configuration and measurements

| | W2 | W1 | full_42d |
|---|---|---|---|
| Experiments | whole_day, top10_fixed, random_minute, within_week, whole_day_cap163840 | the W2 set plus regime_whole_day | whole_day, within_week (6 weeks), regime_whole_day, dominant_fixed_whole_day, dominant_fixed_regime_whole_day, whole_day_cap163840, regime_whole_day_cap163840 |
| Rows: primary / sensitivity / offered | 11,748,024 / 11,750,380 / 12,018,903 | 66,593,084 / 66,601,697 / 70,726,092 | 90,577,882 / 90,591,206 / 95,237,404 |
| Accounts: primary / sensitivity-only / offered-only | 11,464 / 0 / 6 | 129,828 / 6 / 284 | 132,880 / 6 / 282 |
| Draws completed; groups per draw; vector rows per draw | 2; 7; 120,960 | 2; 8; 141,120 | 2; 13; 483,840 |
| Preparation (identity build, including checksums and real vectors) | 2.0 s | 15.9 s | 27.5 s |
| Compute per draw | 2.43, 2.43 s | 15.78, 15.64 s | 25.01, 24.86 s |
| Checkpoint write and validation per draw | 0.12, 0.08 s | 0.20, 0.16 s | 0.59, 0.57 s |
| Total process wall time (launch to exit) | ≈8 s | ≈49 s | ≈83 s |
| Peak RSS, `ru_maxrss` | 0.73 GB | 2.13 GB | 2.10 GB |
| Sampled RSS, in-process / external peak | 0.73 / 0.72 GB | 1.30 / 1.94 GB | 1.25 / 2.10 GB |
| Memory-pressure level (sampled) | 2 throughout | 2 throughout | 2 throughout |
| Minimum available memory (sampled) | 2.79 GiB | 2.47 GiB | 2.47 GiB |
| Temp peak, in-draw / external, whole process | 0 / 0 | 0 / 0.54 GB | 0 / 1.21 GB |
| Persistent output (run directory) | 4.5 MB (vectors 1.83 MB per draw) | 5.9 MB (2.28 MB per draw) | 17.4 MB (6.78 MB per draw; real vectors 4.2 MB) |
| Stops, failures, interruptions, quarantines | none | none | none |

- The lifetime RSS peak occurs during the identity build (distinct-account ordering and real vectors), not during draws.
- The non-zero temp occurred only during that same build. The engine's fixed projection (0.27 GB) underestimates it but stays far below the 27 GB threshold.
- Available memory briefly fell to 2.47 GiB, below the 2.5 GiB pre-draw gate, during the W1 and full_42d runs. The gate is checked only before each draw, so nothing stopped.

### Empirical validation

Two layers ran on each window:
1. the runner's own read-back validation, before each completion marker;
2. an independent validator, `outputs/step_5_round2_b3_pilot/tools/validate_pilot.py` (Git-excluded pilot tooling), writing `pilot_validation.json` in each run directory.

Every check passed: W2 27, W1 29, full_42d 33. The validator took 2.2, 6.8 and 10.8 s, with peak RSS of 0.28–0.86 GB.

**Basis of each check:**
- **Runner and identity verification:**
  - window, pilot seed, experiment list and partition minutes;
  - source checksums equal the B2 manifests;
  - `status --verify` (every file checksum, recomputed statistics, run-completion manifest);
  - the account order recomputed from the derivatives equals the identity digest;
  - complete experiment-draw-period coverage.
- **Saved vectors versus B2's minute grids and window totals** (computed by different B2 code from the same data):
  - the real primary, sensitivity, offered and missing vectors equal the B2 minute grid minute for minute, so input, output, request and offered alignment is exact;
  - zero-demand minutes match B2: W2 8 primary, 7 offered; W1 8 primary, 8 offered; full_42d 129 primary, 125 offered;
  - complete minute grids;
  - global included, offered and missing totals equal B2 for every full vector;
  - weekly totals equal B2 for every within-week block;
  - for regime experiments, the transition day equals B2's grid exactly, and pre- and post-interval totals equal B2.
- **Independent statistics:** totals, p99 (x_(⌈0.99n⌉)) and maxima recomputed with numpy for every group equal the stored statistics.
- **Saved vector differences versus an independent numpy implementation of each transformation,** applied only to the account rows that should explain each difference, using the same offsets:
  - **Offered and filtered share offsets** (every primary experiment, both draws): offered − missing − included equals the rotation of the rows whose valid-token requests exceed the 131,072 cap. These are 20, 266 and 295 accounts, and their 12,545, 30,296 and 75,044 requests equal B2's above-cap counts.
  - **Primary and 163,840 matching:** the cap experiment minus the primary experiment equals the rotated difference rows (18, 154 and 176 accounts), for whole-day and, in full_42d, for regime-preserving.
  - **Fixed-account behavior:** top-10-fixed (W1, W2) and both dominant-fixed experiments (full_42d) behave as specified. The base minus the fixed experiment equals the fixed accounts' rotated-minus-real rows, for all five columns. The dominant account contributes 60,324 primary and 60,332 offered rows.
- **Established by the algorithm and synthetic tests, not by aggregates:**
  - per-account conservation for every account;
  - per-account non-crossing of regime and week boundaries.
  Aggregate vectors give only necessary conditions: exact totals per period and interval, and the exact fixed day. They establish these properties directly only for the subset accounts checked above.
- **Scope of the pilot:** the pilot used different seeds from the research runs, so its draws cannot be compared with research draws. Reproducibility of draw content was established in synthetic tests: byte-identical resumed runs.

### Refined full-experiment estimates (measured pilot rates)

**Per draw, including checkpoint overhead:**

| Window | Seconds per draw | Basis |
|---|---|---|
| W2 | 2.55 | measured |
| W3 | ≈2.7 | W2 rate × 1.04 row ratio; W3 not piloted |
| W1 | 15.9 | measured |
| full_42d | 25.5 | measured |
| All four windows | 46.6 | sum |

**Fixed overheads:**
- Each session rebuilds the identity: about 2–28 s. Batches of 25 mean 4 sessions per 100 draws.
- Finalization re-validates every draw: about 0.1–0.6 s each.

**Projected totals by draw count:**

| Draws per window | Compute | Persistent output |
|---|---|---|
| 100 | ≈78 min (≈82 min with overheads) | ≈1.3 GB (W2 0.18, W3 ≈0.19, W1 0.23, full 0.68 GB) |
| 125 | ≈97 min | ≈1.6 GB |
| 150 | ≈117 min | ≈1.9 GB |
| 200 | ≈156 min | ≈2.6 GB |

**Memory and temp:**
- Expected peak RSS is about 2.1 GB, set during identity builds. Draws stayed at 0.7–1.3 GB in-process. The 4 GiB review threshold is not expected to be reached.
- Temp is about 1.2 GB at most, during identity builds, and zero during draws.

**Uncertainty in extrapolating from two draws:**
- Per-draw times varied by under 1% because each draw repeats the same deterministic scans.
- Not observed in a 2-draw pilot:
  - effects of longer runs: thermal throttling, page-cache churn and competing user activity, with swap already about 86% used;
  - RSS growth over 25 or more consecutive draws;
  - the chance that available memory is below the 2.5 GiB pre-draw gate at some draw boundary. That would be a resumable `stopped_preflight`, not a failure.
- A 1.5–2× slowdown allowance gives about 2–2.6 h for 100 draws per window.

### Recommended research execution

- The sequence W2, W3, W1, then full_42d remains appropriate: smallest first, one process at a time, detached, with the external sampler.
- Run in batches of 25 draws (`--max-new-draws 25`) to a target of 100, with a convergence report at 25, 50, 75 and 100 under the unchanged prospective criterion and predeclared outcomes. If the criterion is not met, stop and request approval of the recommended draw count.
- Intermediate batches are execution and reporting checkpoints only. They are not occasions to select or change methods, seeds, windows, rules or reporting based on observed effects.
- Recommended housekeeping:
  - free memory (close heavy applications) and keep AC power connected before each run;
  - commit the pilot validator (currently Git-excluded tooling) as reusable code, and run it on every research window. This needs approval.

### Remaining risks

- Low memory headroom and high swap on this 16 GB machine.
- The projected-temp coefficient does not model identity-stage temp, which was observed at up to 1.2 GB.
- Aggregate-level checks cannot independently establish per-account properties for all accounts.
- All interpretation constraints from B3a still apply.

## Step 5 B3c: research-seed randomization (December 6, 2026; approved; four windows complete; awaiting review)

### Reproducibility tooling preserved before the research runs

- **Independent validator** (`src/b3_validation.py`, CLI `scripts/validate_step_5_b3_run.py`). Generalized from the Git-excluded B3b pilot validator to research seeds and any draw count; no machine-specific paths or outputs.
  - Invocation: `.venv/bin/python scripts/validate_step_5_b3_run.py --window w2 --run-dir outputs/step_5_round2_b3/<name> --draws 100 --reproduce-draws 0 99`. Add `--pilot` for pilot seeds. The report goes to `<run-dir>/independent_validation.json` (or `--output`).
  - Reference: the B2 minute grids and B2 diagnostics (different code from the same derivatives).
  - Every check records its basis: `identity`, `runner_verification`, `saved_vectors_vs_reference`, `independent_statistics`, `saved_vectors_vs_independent_subset_rotation`, or `algorithm_and_synthetic_tests`.
  - **Directly verified from saved vectors:** real vectors equal the B2 grid; zero-demand minutes; global request, token, offered and missing-token totals; complete minute grids and experiment–draw–period coverage; p99/max/totals recomputed in numpy; weekly totals; the exact transition day and pre/post interval totals; and, using an independent numpy rotation of the small row sets that should explain each difference, shared offered/filtered offsets, matched 131072/163840 offsets, top-10-fixed and dominant-fixed behavior.
  - **Established only by the algorithm and synthetic tests:** per-account conservation for all accounts, and no account-minute row crossing a week or regime boundary.
  - `--reproduce-draws` recomputes selected draws from scratch through the approved runner and requires byte-identical checkpoint files.
  - Re-run read-only on the three B3b pilot runs (reports written outside the pilot directories): all passed, with the same subset sizes as the pilot tool (residual requests 12,545, 30,296 and 75,044).
- **External sampler** (`src/process_sampler.py`, `python -m src.process_sampler <pid> <run_dir> <out_csv> [interval]`), with `summarize()` for peaks and minima.
- **Temp planning estimate:** the launcher now passes a fixed projected-temp estimate of 1.25 GB (the observed 1.21 GB setup-phase peak, rounded up) instead of the 0.27 GB engine default. The 27 GB review threshold, 30 GB limit and all other safeguards are unchanged. The engine module is unchanged (fingerprint `7fd8bbb4…`); the round-1 fingerprint `da7e62d5…b9e8` is unchanged.
- **Tests:** `tests/test_b3_validation.py` (5 synthetic tests, including that wrong offsets fail only the subset-rotation checks). Full suite 97 passed.

### Execution (100 research-seed draws per window; no pilot draws)

Order W2 → W3 → W1 → full 42 days; batches of 25 through a detached driver (`outputs/step_5_round2_b3/tools/run_window.sh`, Git-excluded). Every safeguard was unchanged: AC power, 2.5 GiB available-memory gate before each draw, pressure, swap, disk, duplicate-process check, DuckDB 2 GB / 1 thread / 30 GB temp, 27 GB projected-temp review, RSS review 4 GiB / hard stop 6 GiB, critical-pressure stop.

| Window | Seed | Wall time | Compute s/draw (mean) | Checkpoint overhead s/draw | Identity build s | Sessions | Peak RSS (ru_maxrss) | Peak temp (sampler) | Min available during draws | Max pressure | Output |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| W2 | 5202 | 12:05:46–12:10:33Z | 2.47 | 0.08 | 1.9 | 4 | 0.81 GB | 0 | 2.55 GiB | 2 | 186 MB |
| W3 | 5203 | 12:11:09–12:23:22Z | 2.55 | 0.08 | 2.1 | 11 | 0.82 GB | 0 | 2.45 GiB | 2 | 184 MB |
| W1 | 5201 | 12:24:05–15:03:46Z | 15.47 | 0.17 | 14.5 | 105 | 2.21 GB | 0.56 GB | 2.39 GiB | 2 | 231 MB |
| full 42 d | 5242 | 15:05:38–15:52:06Z | 24.94 | 0.58 | 27.3 | 4 | 2.40 GB | 1.23 GB | 2.42 GiB | 2 | 682 MB |

- **Interruptions (all resumable, no quarantine, no recomputation, no draw failures).**
  - W3: 6 `stopped_preflight` stops (available memory 2.48–2.50 GiB < 2.5 GiB gate; the first coincided with concurrent analysis work, after which nothing heavy was run alongside a window). The driver was revised at 12:11:47Z to wait 60 s and resume after a preflight stop; the gate was not changed.
  - W1: the machine went to battery power at about 12:26Z after draw 9. The runner stopped at the draw boundary; 100 consecutive retries (12:27–14:34Z) failed only the AC-power check, and the driver halted on its retry cap. A watcher waited for AC (restored 14:38:01Z) and resumed; draws 10–99 ran 14:38–15:03Z without stops. Compute time was ≈26 min of a 2 h 40 min wall interval.
  - **Provenance gap (tooling logs only):** the resumed W1 driver reused attempt numbers 1–4 and overwrote the first invocation's `batch_1..4.log` and `telemetry_batch_1..4.csv` (the original attempt 1 covered draws 0–9; attempts 2–4 were preflight stops). `events.jsonl`, per-draw `diagnostics.json`, `run_status.json` and the driver log are unaffected and remain authoritative. The driver now tags attempt logs per invocation.
- Available memory fell below 2.5 GiB *during* some draws (minimum 2.39 GiB). The approved gate applies before each draw, so this is not a breach; it is recorded because the margin is small.
- The W1 per-draw cost (≈15.5 s vs ≈2.5 s for W2/W3) matches the B3b pilot (15.9 s). W1 has one more experiment (regime-preserving) than W2/W3; the cost difference has not been profiled further.

### Validation (tracked validator, `--draws 100 --reproduce-draws 0 99`)

| Window | Checks passed | Residual accounts / rows / requests | Between-cap accounts / rows | Validator `top10_rows` | Validator `dominant_rows` |
|---|---|---|---|---|---|
| W1 | 24 / 24 | 266 / 14,967 / 30,296 | 154 / 14,388 | 69,341 / 71,886 | — |
| W2 | 23 / 23 | 20 / 6,871 / 12,545 | 18 / 6,689 | 88,506 / 89,468 | — |
| W3 | 23 / 23 | 29 / 6,586 / 32,203 | 24 / 6,043 | 97,805 / 99,433 | — |
| full 42 d | 26 / 26 | 295 / 28,424 / 75,044 | 176 / 27,120 | 236,567 / 239,348 | 60,324 / 60,332 |

(Subset sizes as recorded in each `independent_validation.json`; W1 and full 42 d match the B3b pilot validator. Residual requests for W2, W1 and 42 d equal the pilot values 12,545, 30,296 and 75,044.)

- **Directly verified from saved vectors, for every draw:** run identity and seeds; real vectors equal the B2 minute grids; complete minute grids and experiment–draw–period coverage; the 125 zero-request minutes; global request, token, offered and missing-token totals (conservation); p99, max and weekly totals recomputed independently in numpy; window and partition boundaries; transition-day equality with B2 and pre/post interval totals (W1, full); shared offered/filtered offsets, matched 131072/163840 offsets, top-10-fixed and dominant-fixed behavior via independent rotation of the small row sets that should explain each difference; offered-only and sensitivity-only account handling.
- **Reproducibility:** draws 0 and 99 of every window were recomputed from scratch through the approved runner and are byte-identical.
- **Resting on the algorithm and synthetic tests only:** per-account conservation for all accounts, and no account-minute row crossing a week or regime boundary.
- Engine fingerprint `7fd8bbb4…` and round-1 fingerprint `da7e62d5…b9e8` unchanged. No shifted account-minute datasets were materialized; only aggregate vectors were kept.

### Results (excess = (real − mean)/mean; reduction = (real − mean)/real; full analysis period)

Full tables, including medians, SDs, P5/P95, MCSEs, absolute differences, both conventions and every measure: `outputs/step_5_round2_b3/analysis_20261206/result_tables.md` and `summary_by_experiment.csv`.

**Input and output tokens, excess %**

| Experiment | W1 in p99 | W2 in p99 | W3 in p99 | 42 d in p99 | W1 out p99 | W2 out p99 | W3 out p99 | 42 d out p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| whole_day | 8.30 | −2.17 | −1.62 | 41.55 | 3.61 | −3.86 | −2.96 | 30.43 |
| top10_fixed | 8.87 | −0.59 | 0.68 | — | 3.62 | −0.56 | −1.30 | — |
| random_minute | 9.25 | −1.48 | −0.58 | — | 3.48 | −3.57 | −2.88 | — |
| within_week | 8.63 | 0.29 | −0.89 | 9.13 | 9.91 | −1.32 | −1.64 | 9.80 |
| regime_whole_day | 11.37 | — | — | 11.77 | 12.07 | — | — | 11.68 |
| dominant_fixed_whole_day | — | — | — | 42.01 | — | — | — | 31.10 |
| dominant_fixed_regime_whole_day | — | — | — | 11.78 | — | — | — | 11.67 |
| whole_day_cap163840 | 8.48 | −2.28 | −0.97 | 41.58 | 3.60 | −3.87 | −3.00 | 30.45 |

| Experiment | W1 in max | W2 in max | W3 in max | 42 d in max | W1 out max | W2 out max | W3 out max | 42 d out max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| whole_day | 6.22 | −1.67 | −2.38 | 33.44 | 1.65 | −0.14 | 0.57 | −8.08 |
| within_week | −1.04 | 0.68 | −1.68 | −1.18 | 9.52 | 2.19 | −0.56 | −0.19 |
| regime_whole_day | −0.04 | — | — | −0.03 | 12.23 | — | — | −0.74 |

Real values (M tokens/min): input p99 W1 63.32, W2 34.50, W3 29.30, 42 d 62.21; output p99 W1 2.118, W2 1.217, W3 1.450, 42 d 2.083. W2 and W3 input p99: 97 and 86 of 100 draws are at or above the real value.

**Request counts, excess % (p99 / max)**

| Window / experiment | Included | Offered | Missing-token |
|---|---|---|---|
| W1 whole_day | 43.3 / 50.8 | 112.7 / 244.6 | 236.7 / 365.9 |
| W2 whole_day | −3.7 / 1.7 | −3.8 / 20.5 | 7.7 / 29.5 |
| W3 whole_day | −0.5 / −4.8 | 1.9 / 12.6 | 30.6 / 34.4 |
| 42 d whole_day | 85.3 / 41.4 | 143.0 / 273.4 | 402.7 / 315.2 |
| 42 d regime_whole_day | 34.6 / 55.8 | 42.6 / 94.0 | 105.2 / 85.1 |

**Paired contrasts (mean paired difference, % of the primary real value; draws positive/negative)**

- Top-10 fixed − whole-day, input p99: W1 −0.49 (32/68), W2 −1.62 (15/85), W3 −2.32 (6/94).
- Random-minute − whole-day, input p99: W1 −0.81 (2/98), W2 −0.71, W3 −1.07. Missing-token p99: W1 −12.7, W2 −6.9, W3 −2.2 (nearly all draws negative).
- Within-week − whole-day, input p99: W1 −0.28, W2 −2.50, W3 −0.75; 42 d +20.99 (100/0).
- Regime − whole-day, input p99: W1 −2.55 (0/100); 42 d +18.82 (100/0).
- Dominant-fixed − whole-day (42 d), input p99 −0.23, max −0.90; within the regime-preserving pair −0.01 / −0.02.
- 163840 − 131072 cap, input p99: +0.28 to +1.54 (all draws positive); W3 input max +6.17; output p99 ≤ +0.11.

**Round-1 comparison (14-day round-1 window, 200 draws, different account namespace; not pooled):** whole-day input p99 excess 24.56% (output 25.96%); top-10 fixed 24.15%; random-minute 30.56%; within-week 13.00%. Round 2 reproduces a positive effect of similar size only when rotations span the early high-demand weeks and the later low-demand weeks (42 d), and a smaller one in W1; W2 and W3 show none.

### Interpretation (descriptive contrasts only)

1. **Replication across W1–W3 does not hold.** W1 shows a modest positive excess (input p99 +8.3%, output +3.6%); W2 and W3, the two complete post-transition windows, show small negative excess (−1.6% to −3.9%), with most draws at or above the real value. Within W2 and W3 the observed alignment of accounts' daily patterns is no more peaked than random whole-day re-timing. The windows are replication evidence about this trace, not independent samples, and their spread is not a confidence interval.
2. **Regime and population change dominate the 42-day result.** Real input p99 falls from about 64 M (week 1) and 56 M (week 2) to 29–35 M in weeks 3–6. Unrestricted 42-day whole-day rotation mixes these levels and gives +41.6%; rotating only within the pre- and post-transition intervals gives +11.8%, and within weeks +9.1%. Most of the unrestricted 42-day excess therefore reflects the level change across the data-derived boundary rather than coincident bursts. Unrestricted rotation removes trends as well as coincident bursts, so the +41.6% must not be read as burst alignment. The boundary is derived from the data and is not causal; the cause of the March 31 change is not inferred, and the free-access explanation and date mapping remain unverified.
3. **Transition day.** No real top-1% input or output minute falls on the March 31 transition day (real transition-day input max 53.1 M vs window max 66.6 M); 4 (W1) and 22 (42 d) real top-1% offered-request minutes do. The regime experiments hold that day fixed, so any alignment on it is preserved by construction; for p99 tokens it does not drive the regime results.
4. **Within-week effects and growth.** The within-week excess comes from week 2 (input p99 +17.2%) and week 1 (+2.1%); weeks 3–6 are within ±1.7% (input) and ±2.9% (output). The early period carries the effect; it is absent after the transition.
5. **Account concentration.** Holding the top 10 fixed changes input p99 by −0.5 to −2.3 points of real, and holding `u2_0081968` fixed by about −0.2 (regime-preserving: −0.01). These accounts' own timing contributes little to the measured excess as measured by these contrasts. This does not show that large-account interactions are unimportant: the excess is measured with those accounts' volumes in place, and they set the level on which the others' timing acts.
6. **Random-minute rotation.** For tokens it gives nearly the same result as whole-day rotation (paired differences ≤ about 1 point of real), unlike round 1 (+30.6% vs +24.6%). For request counts it moves the excess down further, most strongly for missing-token requests.
7. **Offered vs recorded demand and missingness.** Offered and especially missing-token request counts show much larger excess than included requests in every window (W1 missing-token max +366%, W2 +29.5%, W3 +34.4%), with real maxima far above real p99 (W1 missing-token 37,291 vs 12,171 per minute). Missing-token invocations have unknown GPU work; these are invocation-count alignments, not compute demand, and no failure cause is inferred. The 125 zero-request minutes are kept, with unknown causes.
8. **163840 cap and extreme outputs.** Raising the cap increases real and shifted values almost equally; excess changes by ≤0.7 points for p99 and by up to about 1.4 points for maxima (W3 input max: −2.38% → −1.05%). The 42-day output max shows negative excess (−8.1%) at either cap, ; the real 42-day output maximum (3.37 M) is a W3 minute, and rotation can combine large output minutes with other accounts' higher early-period demand. This mechanism is plausible but not separately verified.

**Safeguards on reading these numbers.** Monte Carlo uncertainty covers only the randomization. These are not GPU capacity, cost or power premiums, and not upper or lower bounds.

### Convergence (prospective criterion unchanged; reported at 25/50/75/100)

Every gating stability check is met in all four windows. Precision (MCSE_100 ≤ 0.2% of real) fails for:

| Window | Failing / gating | Failing outcomes (largest MCSE % of real) | Recommended total draws |
|---|---|---|---:|
| W1 | 7 / 84 | all input-token maxima and their contrasts (0.25–0.40%) | 400 |
| W2 | 28 / 68 | request-count, offered and token maxima, two output-p99 contrasts (up to 0.41%, within-week − whole-day request max) | 425 |
| W3 | 36 / 68 | input/output maxima, output p99s and their contrasts (up to 0.48%, within-week − whole-day input max) | 600 |
| full 42 d | 30 / 96 | output and input maxima, dominant-fixed and regime contrasts, output p99s (up to 0.87%, dominant − whole-day output max) | 1,900 |

Whole-day input p99 meets the criterion in every window. No window was extended; extensions require approval.

### Artifacts (Git-excluded; checksums SHA-256)

- Runs: `outputs/step_5_round2_b3/{w1,w2,w3,full_42d}_research_20261206/` — RUN_COMPLETE `141dd955…`, `6e7d9220…`, `80201dc2…`, `58d1c86c…`; run identity `2371dbe0…`, `ed00189…`, `e5b5c01c…`, `0a0096dd…`; real vectors `f479609c…`, `5d9bec51…`, `5f08db27…`, `3997a00c…`. Each run directory holds `independent_validation.json` and `validation_reproduction/`; driver and telemetry logs sit beside each run directory.
- Analysis: `outputs/step_5_round2_b3/analysis_20261206/` (produced by `scripts/analyze_step_5_b3_results.py`); `analysis_manifest.json` `160073b7…` lists every output checksum, e.g. `summary_by_experiment.csv` `6ae39c93…`, `paired_contrasts.csv` `1b10bf2b…`, `convergence.json` `1fb4381f…`, `all_draw_statistics.parquet` `18cd1f73…`. Round-1 input summary `e7cfef1c…`.
- B3b pilot runs and all earlier artifacts are unchanged.

## Step 6: diversified-model screening in later rehash rounds — Gate A preparation (December 6, 2026; local implementation approved; Gate A execution authorized once prerequisites pass)

### Motivation and status

- In the completed DeepSeek-V3-0324 experiments, demand-alignment contrasts were large in round 1 (whole-day input-p99 excess ≈ +24.6%), smaller in round-2 W1 (+8.3%; +11.4% regime-preserving) and about zero or slightly negative in W2/W3. W1 spans the March 31 account-population discontinuity, after which the observed active population contracts and `u2_0081968` carries ≈64% of primary input demand.
- Hypothesis (not established causally or statistically): substantial cross-account alignment effects may be associated with large, diversified active-account populations. Population, concentration, demand level, missingness, observation period and possibly other platform conditions change together.
- Purpose: identify candidate workloads in later rounds that could support a future replication under a different observed population structure. This is screening, not a randomization experiment. Observed accounts are not verified distinct customers or independent demand sources.
- **Rounds 3 and 4 are unverified.** No local source establishes their existence, boundaries or duration. The only hint is an unconfirmed reference note ("~4 rounds (confirm)", IDs reset about every 3 months), and observed round lengths (round 1 ≈51 days in the data, round 2 ≥75 days) do not fit a 3-month cycle.

### Starting position (verified from existing local metadata)

- Footers of shards 2–12 are held in the Gate A/A2/A3 manifests, re-verified by SHA-256 (`45cc8ece…`, `b7b7b9e0…`, `7ad5a633…`). They show no ordering, overlap or round anomaly, and every row group from shard 3 RG 86 through shard 12 RG 135 is round 2/2. Round 2 is therefore established through `1970-05-06 03:15:11.035681` (shard 12, last row group). Round 3 cannot begin earlier; inspection starts at shard 13. Shards 0–1 were inspected in Step 1 but are not needed as anchors.
- Shards 13–44 (32 shards, ≈4.35 billion rows) are uninspected. At the observed 11.4–21.1M rows per normalized day they span roughly 206–382 days (estimate).
- Rule regression: applied to the local shard 2–12 metadata, the new complete-day rule reproduces the earlier approved round-2 choice (first qualifying day 02-21; baseline `[02-21, 03-21)`).

### Implementation (local; no remote request made)

- `src/round_discovery.py` (pure): validation of ordering assumptions (missing statistics or null counts, null round values, unordered minima, overlap, round decrease, skipped round within or between row groups); maximal pure-round segments; the conservative complete-day rule; round observations (first/last shard and row group, metadata ranges, pure segments, mixed row groups, unresolved start/end transitions, dataset endpoint versus round end); the earliest-valid-window rule; exact four-field (`user_id`, `chute_id`, `rehash_round`, `started_at`) projections over conservatively overlapping row groups.
- `src/gate_a_inspection.py`: a budgeted transport passed to the **unchanged** validated reader (`read_remote_parquet_metadata`, `map_shard_row_groups`); sequential inspection with the stop rule; a durable fsynced HTTP journal and events log; checksummed per-shard records written atomically; resumption from durable records; a run lock; locked-plan identity (plan SHA-256, code fingerprints, anchor manifest hashes).
- `scripts/run_gate_a_round_discovery.py`: `build-plan` (local), `run` (remote; requires `--confirm-approved-metadata-access`), `analyze` (local). `scripts/inspect_trace_footers.py` is reused for its pinned constants and kept byte-identical (`115e878c…`), because its hash is embedded in earlier provenance.
- **Correction to earlier Gate A records:** those runs followed redirects through urllib, which reads and discards each redirect body. Their reported body totals therefore omitted a few small redirect bodies; the earlier notes' "redirect bodies were not read" was inaccurate. The new transport follows redirects manually and never reads a redirect body.

### Network accounting conventions and limits (approved; locked in the plan)

- **Application request:** one logical request issued by this code, either the single pinned-revision `paths-info` `POST` or one Parquet range `GET` to the pinned `resolve` URL. It is counted against the 65-request limit before it is sent. 65 = 1 + 2 × 32 shards, as originally derived.
- **Redirect hop:** a follow-up `GET` to a 3xx `Location`. Hops are counted separately: at most 1 per application request and 64 overall, only to `us.aws.cdn.hf.co`, and redirect bodies are never read. A `paths-info` redirect is an anomaly.
- **Response-body bytes:** bytes actually returned by `read()` on final responses, against the 8,000,000-byte cumulative budget. The declared `Content-Length` is checked against the remaining budget before any body byte is read, and each read is capped, so the budget can be exceeded by at most one byte, after which the run stops. Declared lengths are not treated as proof of transfer.
- **Range reads:** a request longer than 262,144 bytes (the footer review threshold) is not sent. Responses must be 206 with `Content-Length` equal to the requested range; the reader additionally checks the exact `Content-Range`, and a 200 full-file response is rejected without reading its body. The 1 MiB absolute footer cap is unchanged. The `paths-info` response must be 200, at most 65,536 bytes, and list every planned shard.
- **Not measured by this accounting:** headers, TLS, redirect transport and unrelated machine traffic. A machine-wide received-bytes delta is recorded for context only.
- **No automatic retries.** A stopped session cannot resume without an explicit acknowledgment flag. An interrupted session resumes from durable records, and any exchange without a completion record is charged at its declared or requested size.
- **Expected use (estimate from observed footer sizes):** 7,171,296 body bytes, 65 application requests and 64 redirect hops if all 32 shards are needed.

### Stop rule

Shards are inspected in ascending order. The run stops after the shard containing the first row group whose `rehash_round` minimum exceeds 4, which establishes that round 4 has ended. A mixed row group with minimum ≤ 4 is not a stop. Otherwise the run stops after shard 44, where the dataset endpoint is not a round end. It also stops on any anomaly: metadata, schema, network, reader rejection, missing shard or budget.

### Locked window rule

- A day `[D, D+1)` qualifies only inside a run of consecutive pure row groups for the target round (min = max = round, zero round nulls). The run's first inclusive minimum must be ≤ D and its last inclusive maximum ≥ D+1.
- Mixed row groups and the open interval between a pure-round row group and an adjacent row group of any other round are unresolved. No day touching them qualifies.
- From the first qualifying day: the first 28 days are a reserved baseline (never acquired), and the next 7 days are the ranking window. The window is exactly 10,080 minutes, all 35 days must qualify, and intervals are half-open.
- An adjacent row-group gap over one hour inside the 35 days stops for review. A gap does not establish an outage or zero demand, and footer coverage does not establish activity in every minute. A round that cannot hold 28 + 7 days is reported; it is never shortened or moved.

### Prospective Gate B definitions (approved; Gate B not implemented or authorized)

- **Fields:** `user_id`, `chute_id`, `rehash_round`, `started_at` only.
- **Aggregation:** exact request counts by chute, valid within-round account and normalized hour, with separate invalid-account chute-hour buckets and no invalid raw identifiers kept.
- **Denominators:** total and valid-account invocation-row counts are kept separately. Concentration uses the valid-account denominator and complete window-level per-account counts; daily or hourly distinct counts are never summed.
- **Ranking:** distinct valid accounts (descending), then **total observed invocation rows** (descending), then `chute_id` (ascending). Step 1.4c used valid-account requests as its secondary key.
- **Primary:** ≥ 10,000 accounts, largest-account share ≤ 20%, top-10 share ≤ 50%, median daily active accounts ≥ 2,000, and valid-account rows on all seven days.
- **Secondary:** ≥ 5,000 accounts and median daily active accounts ≥ 1,000, with the other criteria identical. A primary chute is not also counted as secondary.
- **Near-threshold:** fails exactly one quantitative criterion of the category, within 10% relative of its threshold, and meets every other criterion including coverage.
- **Validity flag:** invalid-account rows above 1% of a chute's rows, reported separately from qualification status.
- **Shortlist:** the top 10 plus all primary, secondary and near-threshold chutes.
- **Shortlist diagnostics:** daily median, minimum and maximum active accounts; hourly midpoint median (plus the order-statistic median), maximum and distribution over all 168 hours including zero hours; zero-activity hours; the share of requests in the 24 busiest individual hours (ties broken by timestamp; not a contiguous interval); and the max/median hourly ratio, undefined when the median is zero.
- **Retention (approved in principle):** Git-excluded chute-account-hour counts, invalid buckets, chute-day/chute-hour summaries, rankings, classifications, validation records and telemetry, with schemas, row counts and checksums. The 20–150 MB per round size is provisional.
- **Model metadata:** the only local copy is a non-durable 3-column derivative in `/private/tmp` (SHA-256 `42c8c32c…`, never recorded by Step 1.4c). The paper repository's `chute_models.csv` is not the pinned dataset table. A pinned retrieval of `chute_models.parquet` is accepted in principle but awaits Gate B approval. The table has no service-category field, so text-generation eligibility stays unverified wherever evidence is insufficient.

### Round-1 calibration (approved; read-only; thresholds unchanged)

- **Source:** the existing offered-demand account-minute derivative (SHA-256 `ab2661e7…`; one chute, round 1, 103,445,671 offered invocation rows, 64,007 accounts, no invalid IDs). Script `scripts/calibrate_round1_screen.py`; report `outputs/step_6_round1_calibration/round1_screen_calibration.json` (SHA-256 `c19e7938…`, Git-excluded).

| Half | Offered rows | Accounts | Largest share | Top-10 share | HHI | Effective accounts | Daily active accounts (median; min–max) | Hourly median / max | Busiest-24-h share | Status |
|---|---:|---:|---:|---:|---:|---:|---|---|---:|---|
| `[01-29, 02-05)` | 43,637,365 | 48,650 | 10.11% | 14.71% | 0.01093 | 91.5 | 33,486; 29,655–36,472 | 9,711 / 11,832 | 16.5% | primary |
| `[02-05, 02-12)` | 59,808,306 | 58,029 | 8.22% | 12.87% | 0.00786 | 127.3 | 40,102; 36,595–42,019 | 11,677.5 / 13,801 | 16.7% | primary |

- Both halves have valid-account rows on all seven days and no zero-activity hours, and both pass every primary criterion by wide margins. The screen therefore admits a workload resembling the original motivating one. This is a single-workload check, not a test of discrimination, and it says nothing about token or GPU-work diversity. Invalid accounts cannot be represented in the derivative; the source validation found zero.

### Tests

44 new synthetic Gate A tests:
- 26 for the rules, including the regression on local round-2 metadata;
- 18 for the transport and runner, using synthetic Parquet shards with real footers behind a fake redirecting server. They cover budget and request limits, streaming caps, full-file, bad-range and bad-redirect rejection, oversized footers, missing shards, sequential stopping, resumption, locks and plan identity.

5 hand-checkable calibration-metric tests. Full suite: 146 passed.

### Locked plan and execution command

- Plan: `plans/step_6_gate_a_rounds34_plan.json`, SHA-256 `9d00f39fb17bc280b3f6b613a90e8f6db5b4a66fdd315f6cd570464dd3e2b73b`. It fixes the revision, shards 13–44, the stop rule, limits, expected schema, anchor hashes, window rule and code fingerprints.
- Run directory (Git-excluded): `outputs/step_6_gate_a_rounds34/`.
- Command: `.venv/bin/python scripts/run_gate_a_round_discovery.py run --plan-sha256 9d00f39fb17bc280b3f6b613a90e8f6db5b4a66fdd315f6cd570464dd3e2b73b --confirm-approved-metadata-access`, then `analyze --plan-sha256 …`.

## Step 6 Gate A: footer-only execution and locked ranking windows (December 6, 2026; executed under the authorization update; Gate B pending approval)

### Execution

- **Prerequisites:** 146 tests passed; plan locked and committed (`b223641`; SHA-256 `9d00f39f…b73b`); code fingerprints matched. The machine was on battery power; AC power is a Gate B resource safeguard, not a Gate A network safeguard.
- **Run:** 16:31:09–16:31:47Z, one session, no stop and no interruption. Shards 13–41 were inspected in order. The run stopped after shard 41 because row group 75 is the first row group wholly above round 4 (min round 5), which establishes that round 4 ended. Shards 42–44 were not needed and not requested.
- **HTTP:**
  - **Requests:** 59 application requests against a limit of 65 (1 `paths-info` `POST` → 200, plus 58 range `GET`s → 206) and 58 redirect hops (all 302 to `us.aws.cdn.hf.co`, bodies not read).
  - **Response-body bytes:** 6,483,002 against a budget of 8,000,000. This is the `paths-info` body of 10,433 bytes, 29 trailers of 8 bytes (232 bytes total) and 29 footers of 222,178–226,794 bytes (6,472,337 bytes total).
  - **Checks:** every completed body equalled its declared length. No failed, incomplete or retried exchange and no full-file response occurred, and no footer reached the 262,144-byte review threshold.
  - **Cumulative metadata over all footer gates:** 2,456,931 bytes before this run, plus 6,483,002 = 8,939,933 bytes (application-level response bodies only).
  - **Machine-wide received-bytes delta:** 11,863,040 bytes. This is context only; it includes headers, TLS and any unrelated traffic.
- **Artifacts (Git-excluded, `outputs/step_6_gate_a_rounds34/`, 3.8 MB):**
  - `shards/shard_13…41.json`: checksummed per-shard footer records;
  - `http_journal.jsonl` `f8abaa8e…`, `events.jsonl` `78fdd0cc…`, `paths_info.json` `c5557761…`, `COMPLETE.json` `b6dc331b…`;
  - `analysis.json` `bf0d8690bbebf5dcbe8573ece389f803af6cefb89e26a14e81e2438aa18663d3`.

### Footer facts (metadata only; writer-produced statistics)

- Every inspected shard has 136 row groups and the approved 12-field schema, with complete timestamp and round statistics. There are no overlaps and no anomaly of any kind; the largest adjacent row-group gap is 0.043 s. Footers report zero nulls for `user_id`, `chute_id`, `rehash_round` and `started_at` (blank IDs cannot be seen in footers).
- All-chute density varies: about 19.5M rows per normalized day (shard 13), rising to 28–30M (shards 16–18), then falling to 13.4–17.9M (shards 32–40). Four-field compressed size is 3.56–4.22 bytes per row.
- Rounds observed: 1–5. Round values never decrease or skip.

| Round | Mixed row group at start (transition unresolved within it) | Pure interval by metadata (inclusive) | Mixed row group at end | End established? |
|---|---|---|---|---|
| 2 | s03 RG 85 `[02-20 19:36:14.224, 21:26:10.887]` | `02-20 21:26:10.889931` → `05-23 19:25:40.144959` (s03 RG 86 – s15 RG 120) | s15 RG 121 `[05-23 19:25:40.146, 20:19:47.700]`, 1,001,225 rows | yes (s15 RG 122 min round 3) |
| 3 | s15 RG 121 | `05-23 20:19:47.700740` → `08-22 19:33:02.181673` (s15 RG 122 – s30 RG 88; 2,007 row groups) | s30 RG 89 `[08-22 19:33:02.182, 20:48:32.993]`, 1,000,706 rows | yes (s30 RG 90 min round 4) |
| 4 | s30 RG 89 | `08-22 20:48:32.993728` → `11-20 18:31:58.438950` (s30 RG 90 – s41 RG 73; 1,480 row groups) | s41 RG 74 `[11-20 18:31:58.444, 20:23:16.991]`, 1,000,984 rows | yes (s41 RG 75 min round 5) |
| 5 | s41 RG 74 | `11-20 20:23:16.995279` → at least `11-24 21:57:17.833825` (end of shard 41) | — | no: inspection stopped at the end of shard 41 (shards 42–44 not inspected); this is not the round's end |

- **Rounds 3 and 4 exist.** Each transition lies inside a single mixed row group spanning about 54–112 minutes. Footers cannot place the exact transition timestamp or show whether rounds interleave within those row groups. The complete round boundaries are therefore established only to within those intervals.
- **Pure-interval lengths:** about 92 days (round 2), 91 days (round 3) and 90 days (round 4). This is a descriptive regularity in normalized time, not evidence of calendar dates or of a policy. (The round-1 row in `analysis.json` begins at shard 2 only because shards 0–1 are not anchors.)

### Locked ranking windows (prospective rule; no traffic, account or model information used)

| Round | First qualifying day | Reserved baseline (not acquired) | Ranking window (10,080 min) | Overlapping row groups | Rows in those row groups (upper bound for in-window rows) | Exact four-field compressed bytes |
|---|---|---|---|---|---|---|
| 3 | `1970-05-24` | `[1970-05-24, 1970-06-21)` (s15 RG 126 – s21 RG 73; 764 row groups) | `[1970-06-21 00:00, 1970-06-28 00:00)` | s21 RG 73–135, s22 RG 0–97 (161) | 161,236,903 | 619,118,172 (`user_id` 130,910,576; `chute_id` 96,832,047; `started_at` 391,035,034; `rehash_round` 340,515) |
| 4 | `1970-08-23` | `[1970-08-23, 1970-09-20)` (s30 RG 92 – s34 RG 66; 519 row groups) | `[1970-09-20 00:00, 1970-09-27 00:00)` | s34 RG 66–135, s35 RG 0–40 (111) | 111,163,184 | 431,192,859 (`user_id` 100,067,388; `chute_id` 55,630,194; `started_at` 275,260,512; `rehash_round` 234,765) |

- Every row group overlapping either window (and its baseline) is pure in the target round, so no mixed-round row group is needed. The largest adjacent gap inside each 35-day span is 0.035 s (round 3) and 0.036 s (round 4), so no gap review is triggered. Round 3 has 90 and round 4 has 89 consecutive qualifying days from the first.
- **Boundary row groups read whole:** s21 RG 73 and s22 RG 97 (round 3), s34 RG 66 and s35 RG 40 (round 4). Their out-of-window rows would be transferred, filtered by exact predicates and never retained. The predicates are `started_at >= start AND started_at < end AND rehash_round = r` with a four-field projection.

### Revised Gate B estimates (from actual Gate A metadata; Gate B not implemented or authorized)

| Quantity | Round 3 window | Round 4 window | Basis |
|---|---|---|---|
| Exact four-field compressed bytes | 619,118,172 | 431,192,859 | footers |
| Estimated HTTP | 0.62–0.79 GB | 0.43–0.55 GB | 1.00–1.28× (largest ratio observed in Step 1.4c), plus about 0.5 MB footer/HEAD reads by the scan engine |
| In-window rows | ≤ 161.2M | ≤ 111.2M | overlapping row groups (upper bound) |
| Peak process memory | 0.5–2 GB | 0.5–2 GB | Step 1.4c 473 MB RSS for 147.7M rows plus an hour-keyed aggregate (estimate) |
| Temporary disk | ≤ a few GB (only if spilling past 2 GB) | same | estimate |
| Runtime | about 1.5–4 min | about 1–3 min | Step 1.4c 96 s for 0.87 GB; network-dependent |
| Persistent aggregates | 20–150 MB (provisional) | 20–150 MB (provisional) | cardinality unknown until scanned |

- **Model metadata retrieval (pending approval):** `data/chute_models.parquet` at the pinned revision, previously 199,541 bytes. Step 1.4c used one `HEAD` and one range `GET`.
- **Proposed budgets** (1.5× exact bytes, above the largest observed ratio): round 3 window 0.95 GB, round 4 window 0.70 GB, metadata 0.25 MB; cumulative 1.65 GB. These are below the provisional 1.3 GB per window and 2.6 GB cumulative.
- The machine-wide received-bytes interruption monitor counts unrelated traffic and can overshoot while transfers are in flight. It is not an exact HTTP byte cap.

## Step 6 Gate B: four-field screening of the locked round-3 and round-4 windows (December 6, 2026; Gate A results approved; executed under the Gate B authorization)

### Decisions recorded with this authorization

- **Gate A is approved and complete; it was not repeated.** That covers rounds 3 and 4, the observed start of round 5, the boundaries, the locked windows, the round-1 calibration and the revised estimates.
- **B3c extensions are deferred.** No W1–W3 extension (400 / 425 / 600 draws) and no full-window extension (1,900 draws). The existing 100-draw round-2 and 200-draw round-1 results stand unchanged. The convergence reports and their outstanding p99 precision failures are kept as they are. The convergence criterion is not loosened, and convergence of all outcomes is not claimed. Any future targeted draws need a p99-precision justification and separate approval. B3d is unchanged.
- **Screening criteria are unchanged from the prospective definitions** (primary / secondary / near-threshold / 1% invalid-account flag / ranking / shortlist). The round-1 calibration (both seven-day DeepSeek-V3-0324 halves primary) is the reference profile. The criteria are operational screening thresholds, not scientific boundaries.

### Implementation (commit `e091121`)

- **`src/gate_b_screening.py`** (local computation only):
  - Exact metrics from retained aggregates, computed two independent ways: DuckDB SQL (primary) and PyArrow/NumPy (validation).
  - Weekly distinct accounts come from full-window per-account counts, never from sums of daily or hourly counts.
  - Concentration uses valid-account invocation rows as the denominator. Top-10 uses all accounts when a chute has fewer than ten. HHI is Σc²/V², and effective accounts are 1/HHI. Concentration is undefined (not qualifying) when V = 0.
  - Full 7-day and 168-hour grids, zero periods included. Daily median is the ordinary median of 7 values. Hourly median is the midpoint median, with the order statistic also reported. Busiest 24 individual hours are ranked by observed rows, with ties broken by earlier timestamp.
  - Thresholds and near-threshold limits are compared with exact integer/`Fraction` arithmetic. Primary candidates are not counted again as secondary. A coverage failure is never a near miss.
  - Metadata matching keeps unmatched and duplicate-key chutes (reported as ambiguous, not joined). It lists other chutes that share a model name, and never merges them.
  - Service type is labelled from prior Step 1.4d evidence only when the chute_id **and** the pinned metadata name both match. Otherwise it is `unverified`; nothing is inferred from names.
- **`src/gate_b_execution.py` + `scripts/run_gate_b_screening.py`**:
  - **Locked plan:** reproduced from the hash-verified Gate A metadata on every load.
  - **Metadata retrieval:** through the Gate A budgeted transport.
  - **Scans:** one detached sequential process (metadata → round 3 → round 4 → report).
  - **Durable state:** markers `STARTED` / `SCAN_COMPLETE` / `COMPLETE` / `STOPPED`. A verified scan is reused and never repeated. An incomplete remote attempt stops for review, because no retries are authorized.
  - **Before each scan:** machine gate, footer source-identity check of every planned column chunk, DuckDB HTTP log, profile, internal monitor and external sampler.
  - **Scan query:** a single `COPY` of the exact aggregate `count(*)` grouped by valid `chute_id` × valid `user_id` × `date_trunc('hour', started_at)`. Invalid identifiers are replaced by status codes (`null` / `blank`). The predicate is `started_at >= start AND started_at < end AND rehash_round = r`. The raw aggregate is split locally into three retained artifacts and then deleted. No request-level relation, raw invalid identifier or individual timestamp is persisted.
- **Tests:** 33 synthetic tests in `tests/test_gate_b_screening.py`:
  - **Fixture:** a hand-checked 12-field, two-shard trace.
  - **Window and projection:** half-open window and round filtering, and a four-field projection verified from the DuckDB profile.
  - **Accounting:** validity buckets with no raw invalid values retained; cross-shard, cross-hour and cross-day account de-duplication; conservation.
  - **Metrics:** concentration with fewer than ten accounts, HHI and effective accounts, undefined concentration, grids, both median conventions, zero periods and busiest-hour tie-breaking.
  - **Classification:** primary and secondary boundaries, the near-threshold rule, the invalid flag, ranking ties and the shortlist.
  - **Metadata:** unmatched, ambiguous and shared-name chutes.
  - **Subdivision merge.**
  - **Safeguards:** transfer, RSS and pressure interruption; budget overrun and full-file reads stopping for review; the machine gate waiting without relaxing; marker tamper detection.
  - **Metadata retrieval:** range, LFS and Git identity, schema and budget, with discrepancies stopping the run.
  - **End-to-end run and resumption:** completion, then no remote repeat; an incomplete attempt or a previous stop requires review.
  - **Regressions:** the plan reproducing the approved windows from Gate A metadata, and both round-1 halves remaining primary under the exact classifier.
  - Full suite: **179 passed** (three consecutive runs).
- **Locked plan:** `plans/step_6_gate_b_screening_plan.json`, SHA-256 `b1417e98b8cabf875f2b08ae0b89f40f3295d7cce005c7166b846904c202e4e8`.
  - **Windows:** row groups, exact bytes, baselines (reserved, never acquired) and footer row bounds.
  - **Budgets:** round 3 950,000,000; round 4 700,000,000; metadata 250,000; total 1,650,250,000 bytes.
  - **Safety margin:** each scan is interrupted when machine-wide received bytes exceed budget − 50,000,000 (900,000,000 / 650,000,000). Planned high transfer was 794,471,261 / 553,926,860 bytes (exact projection × 1.28 + 2 MB). The margin allows for sampling delay (0.5 s) and an in-flight request. B1 showed machine-wide received bytes running about 5% above logged HTTP bytes.
  - **Resources:** AC power; at least 2.5 GiB available memory; pressure not critical; free disk at least 40 GB; no duplicate processes; background traffic at most 2 MB/s (waits of up to 6 h, never relaxed); DuckDB 2 GB / 1 thread / 30 GB temp; RSS review at 4 GiB and hard stop at 6 GiB; critical-pressure stop; 1 h timeout.
  - **Identity:** criteria, artifact identities, code fingerprints, and a size + SHA-256 snapshot of 3,069 preserved files (`preservation_snapshot_before.json`, SHA-256 `7fc87514…b262`).

### Execution (16:56:52–16:59:24Z, one detached session, no stop, no retry, no review item)

- **Pre-scan machine state** (both scans): AC power; available memory 3.05 / 2.89 GB; pressure level 2 (warn); swap 6.09 GB used of 7 GB (recorded, not a gate); background traffic 34–38 KB/s; no duplicate processes.
- **Model metadata:** `data/chute_models.parquet` at revision `85722e69…`.
  - **Requests:** one `paths-info` POST plus one range GET `bytes=0-199540`, which returned 206 with `Content-Range: bytes 0-199540/199541` after one 302 hop to `us.aws.cdn.hf.co`.
  - **Transfer:** response bodies totalled **199,846 bytes** (budget 250,000), including the 199,541-byte artifact.
  - **Identity:** SHA-256 `13a15bcfaf3603fe75cfe559e823a5dabd1255b1122eb241cbf4a888a92b2637` equals the repository's LFS object ID.
  - **Contents:** schema and 4,558 rows / 1 row group match the earlier footer review. There are no duplicate or null `chute_id` keys.
  - Stored Git-excluded at `outputs/step_6_gate_b/metadata/`. This is the pinned dataset table, not the paper-code CSV.

| | Round 3 | Round 4 |
|---|---:|---:|
| Window (10,080 min) | `[1970-06-21, 1970-06-28)` | `[1970-09-20, 1970-09-27)` |
| Footer identity check | 644 column chunks (shards 21, 22) | 444 column chunks (shards 34, 35) |
| DuckDB row groups scanned / planned | 161 / 161 | 111 / 111 |
| In-window invocation rows (aggregate = DuckDB rows scanned) | **159,739,734** | **109,699,784** |
| Footer bounds [interior, overlapping] | [159,233,959, 161,236,903] | [109,160,240, 111,163,184] |
| Logged HTTP (GET `Content-Length`; 554 / 446 range GETs, all 206; 4 HEADs; 0 full-file GETs) | **802,326,316** | **551,039,981** |
| Exact projection; ratio | 619,118,172; 1.296 | 431,192,859; 1.278 |
| Budget; interruption threshold | 950,000,000; 900,000,000 | 700,000,000; 650,000,000 |
| Machine-wide received bytes (context; includes TLS, headers, other traffic) | 850,210,816 | 585,468,928 |
| Query / scan unit time | 69 s / 70.9 s | 60 s / 62.4 s |
| Peak RSS (sampled; ru_maxrss) | 722 MB; 722 MB | 1.215 GB; 1.234 GB |
| DuckDB temp peak; max pressure | 0; 2 | 0; 2 |
| Retained aggregates (account-hour rows; bytes) | 1,081,560; 2,002,414 | 1,270,658; 2,171,572 |
| Invalid-account rows; invalid-chute rows | 0; 0 | 0; 0 |
| Distinct valid accounts across all chutes | 25,699 | 23,089 |

- **Total newly logged Gate B transfer: 1,353,566,143 bytes**, against 1,650,250,000 authorized. Round 3's ratio (1.296) slightly exceeded the 1.28 planning ratio, so its logged HTTP was 7.9 MB above the planned high. It stayed 147.7 MB below budget, and machine-wide bytes peaked 49.8 MB below the interruption threshold.
- **Independent validation** (DuckDB versus PyArrow from the retained aggregates, no remote access): identical metrics for every chute, identical ranking, classification and metadata matching. Totals equal the scan manifest, and there are zero duplicate account-hour keys. The validation verifies conservation, distinct counts, invalid accounting, concentration and denominators, classification and ranking. It relies on the one remote scan for the projection, the predicates and the validity coding, which are supported by footer bounds, DuckDB scan counts and the footer identity check. It cannot verify unique invocations (`invocation_id` not read) or missing-token status.
- **Preservation:** all 3,069 snapshotted files are unchanged. The only addition is the new plan file.

### Screening results

| | Round 3 | Round 4 |
|---|---:|---:|
| Observed chute_ids (all kept in the ranking) | 261 | 491 |
| Primary / secondary / near-threshold | **1** / 0 / 0 | **1** / 0 / 0 |
| Uncertain account validity (> 1% invalid) | 0 | 0 |
| Unmatched / ambiguous metadata | 139 / 0 | 183 / 0 |

**Primary candidates** (each the rank-1 chute of its round):

| | Round 1 first half | Round 1 second half | **Round 3: `154ad01c…` DeepSeek-V3-0324** | **Round 4: `0df3133d…` DeepSeek-V3-0324-TEE** |
|---|---:|---:|---:|---:|
| Distinct valid accounts | 48,650 | 58,029 | 14,261 | 13,664 |
| Valid-account rows (denominator) | 43,637,365 | 59,808,306 | 13,392,992 | 6,888,313 |
| Largest-account share | 10.11% | 8.22% | **19.75%** (2,644,648 rows) | 6.54% (450,516) |
| Top-10 share | 14.71% | 12.87% | 32.31% | 8.42% |
| HHI / effective accounts | 0.01093 / 91.5 | 0.00786 / 127.3 | 0.04333 / 23.1 | 0.00448 / 223.1 |
| Median (min–max) daily accounts | 33,486 (29,655–36,472) | 40,102 (36,595–42,019) | 11,100 (10,855–11,245) | 10,166 (9,815–10,409) |
| Hourly median / max accounts | 9,711 / 11,832 | 11,677.5 / 13,801 | 3,148 / 4,059 | 2,787 / 3,391 |
| Busiest-24-hour share; zero hours | 16.5%; 0 | 16.7%; 0 | 16.3%; 0 | 16.5%; 0 |
| Metadata / `supported_gpus` | — | — | matched / `['h200']` | matched / `['h200']` |
| Service type | verified (Step 1.4d) | verified | **verified text generation** (same chute_id and name as Step 1.4d) | **unverified** (new chute_id; no prior evidence) |

- **Round 3, DeepSeek-V3-0324** (the same chute_id as the motivating workload): primary, but close to the line. The largest account holds 19.75% of valid-account rows; the exact threshold is ≤ 2,678,598 rows, a margin of 33,950 rows. Its effective-account count (23.1) is about 4–5× lower than round 1's (91.5 / 127.3), and it has about a quarter of the accounts. The population is large and sustained (no zero hours; daily accounts 10.9–11.2k), but concentration is materially higher than in the original workload.
- **Round 4, DeepSeek-V3-0324-TEE:** primary with wide margins. Its concentration is lower than round 1's: effective accounts 223 (1.75–2.44× round 1) and top-10 share 8.4%. Accounts are about a quarter of round 1's. Chute `154ad01c…` is **not observed** in the round-4 window, and no round-4 chute carries the exact name `deepseek-ai/DeepSeek-V3-0324`. The shared name stem does not establish the same model, deployment or service type; this chute's service type remains unverified.
- **No secondary or near-threshold chutes.**
  - Round 3 rank 2 (`zai-org/GLM-4.5-Air`, 5,013 accounts) fails the top-10 share (65.2%, beyond the 55% near limit).
  - Round 4 ranks 2–3 (`DeepSeek-V3.2-TEE` 4,241; `DeepSeek-R1-0528-TEE` 3,791) fail only on account count, and by more than 10% (secondary threshold 5,000).
- **Concentration across chutes (descriptive):** round 3's most active account (`u3_…`, within-round pseudonym) contributes about 54M rows across 57 chutes, about 34% of all round-3 rows. This is not linked to any account in another round.
- **Artifacts** (Git-excluded, `outputs/step_6_gate_b/`, 9.1 MB). SHA-256:

  | File | SHA-256 |
  |---|---|
  | `round_3/account_hour.parquet` | `ab616ad6…7a27` |
  | `round_4/account_hour.parquet` | `180db092…74c0ef` |
  | `round_3/screening.json` | `5197bad2…e9f6` |
  | `round_4/screening.json` | `0a39504e…044b` |
  | `round_3/scan_manifest.json` | `45636411…a1` |
  | `round_4/scan_manifest.json` | `3cef3f8a…2e6e` |
  | `report/screening_report.json` | `954be098…618a7f` |
  | `report/ranking_round_3.parquet` | `4cc4479b…b6009` |
  | `report/ranking_round_4.parquet` | `01cde22f…a1dec1a13` |
  | `metadata/chute_models.parquet` | `13a15bcf…2b2637` |

  The four invalid-bucket files are empty (0 rows). Each unit's `COMPLETE.json` holds the full sizes and hashes.

### Interpretation and recommended next step (requires separate approval)

- **Answer to the screening question:** yes, narrowly. Each predefined later-round window contains exactly one chute with a large, sustained, diversified observed account population under the unchanged criteria. This does not show that the rush-overlap effect replicates.
- **Limitations that remain:**
  - Accounts are within-round pseudonyms, not verified customers. They are not independent demand sources and are not linked across rounds.
  - Weekly distinct accounts do not measure simultaneous activity.
  - Invocation-row diversity is not token-demand or GPU-work diversity. Rows may include failed or rate-limited requests, and missing-token status is not identified by the four fields.
  - The March 31 discontinuity's cause remains unknown. Account diversity is not established as a causal driver of the alignment contrast.
  - The negative result for every other chute applies only to these windows and criteria.
- **Proposed minimal candidate set for any subsequent investigation:**
  1. Round 3 `154ad01c…` (DeepSeek-V3-0324): the same chute_id as the original workload and verified text generation, which reduces model-identity differences. It is near the largest-share threshold and markedly more concentrated than round 1, and other workload and platform conditions are uncontrolled.
  2. Round 4 `0df3133d…` (DeepSeek-V3-0324-TEE): the most diversified candidate, but its service type and relation to the original chute are unverified. Verification from reliable sources would be needed before using it as a text-generation workload.

  The choice is based only on screening metrics and metadata reliability, not on any anticipated alignment outcome.
- **Not authorized and not done:** service-type verification, token-field acquisition, baseline acquisition, filtering, further aggregation, randomization and any further round inspection.

## Step 6 Gate C: candidate locking, TEE verification and 14-day acquisition planning (December 6, 2026)

**Outcome:** acquisition **not started**, for either candidate. Every Section 14 condition holds except one: the round-4 chute's service type (text generation) could not be verified for the exact historical chute. The user's rule forbids acquiring a single candidate alone, so the round-3 candidate was not acquired either. No dataset request was made in Gate C. Gate B was not repeated.

### Implementation (local only)

- **Code:**
  - [gate_c_planning.py](src/gate_c_planning.py): candidate locking; window verification; plan construction; estimates; combined budget; comparison; Section 14 check.
  - [plan_gate_c.py](scripts/plan_gate_c.py): driver for the above.
  - [test_gate_c_planning.py](tests/test_gate_c_planning.py): 9 synthetic tests.
  - The full suite passes (188 tests).
- **Plan builder:** `blockwise_extraction.build_acquisition_plan` / `verify_plan` is reused **unchanged** (two seven-day blocks). The only Gate C-specific value is the plan's `cumulative_http_hard_bytes`, set to 1.35 × the candidate's exact block projection and re-verified. A future run would reuse `run_blockwise_extraction` with a plan path and SHA. The round-2 launcher hard-codes its own plan, so a thin launcher would be needed; that launcher has not been written.
- **Inputs (all hash-verified):**
  - Gate A plan and artifacts, plus shard records 21–23 and 34–36.
  - Gate B plan, per-round `COMPLETE.json` file hashes, screening report and pinned metadata.
  - The round-2 plan.
  - The round-1 calibration.
  - The round-2 B2 accounting files (read-only).
- **Report:** `outputs/step_6_gate_c/planning_report.json`, SHA-256 `bb0b2226…7e4bac`, Git-excluded.
- **Preservation:** 3,113 files under `outputs/`, `plans/` and `reference/` were unchanged before and after the run.

### 1–3. Locked candidates (separate services, separate account spaces)

| | Round 3 | Round 4 |
|---|---|---|
| chute_id | `154ad01c-a431-5744-83c8-651215124360` | `0df3133d-c477-56d2-b4db-f2093bb150a1` |
| Metadata name | `deepseek-ai/DeepSeek-V3-0324` | `deepseek-ai/DeepSeek-V3-0324-TEE` |
| Pinned metadata row | invocation_count 1,472,222; price 22.0; `['h200']` | invocation_count 1,476,390; price 22.0; `['h200']` |
| Provenance | `data/chute_models.parquet` @ `85722e69…`, SHA-256 `13a15bcf…2b2637` | same |
| Same chute as round-1/round-2 extracts | **yes** (exact chute_id) | no |
| Present in the other screened round | no | no |
| Service type | verified text generation (Step 1.4d) | **unverified** (see 4) |
| Gate B rank / status | 1 / primary | 1 / primary |

- The seven-day screening statistics are those recorded under Gate B. They are copied into the report without recomputation.
- `supported_gpus` is catalogue metadata, not serving hardware.
- No other candidate was introduced.

### 4. Round-4 TEE service-type verification (retrieved December 6, 2026)

**Evidence about the exact historical chute: none found.**

- **Pinned metadata:** contains only the name, `invocation_count`, price and `supported_gpus`. It has no template, model revision, context limit or TEE flag.
- **Live API:** `https://api.chutes.ai/chutes/0df3133d-…` and `https://chutes.ai/app/chute/0df3133d-…` return 404. The current public listing has no chute named DeepSeek-V3-0324 or DeepSeek-V3-0324-TEE. The same 404 result applies to `154ad01c`.
- **Internet Archive:** the availability API reports no snapshot of the `api.chutes.ai` chute record. CDX queries for the chute record, app page, chute subdomain and `llm.chutes.ai/v1/models` could not be run, because `web.archive.org` is not reachable by the fetch tool. That search is therefore **incomplete**, not negative.
- **Platform documentation (current, not historical):**
  - `https://chutes.ai/tee` is undated ("© 2026"). `https://chutes.ai/docs/core-concepts/security-architecture` covers the same ground.
  - TEE means Intel TDX confidential VMs with NVIDIA confidential-computing GPU passthrough, plus remote attestation and end-to-end encryption.
  - The docs advise identifying TEE chutes by the `confidential_compute` flag, not the `-TEE` suffix.
- **chutes-api public code** (commit `3b5609f`, after the trace period):
  - `confidential_compute = chute.tee` in the model listing.
  - A `<repo>-TEE` lookup fallback.
  - Invocation-router rewrites of some base models to `-TEE` variants. V3-0324 is not among them.
  - `migrate_to_tee.py` sets `tee=True` on existing chutes.
  - The code contains no occurrence of `0df3133d` or `DeepSeek-V3-0324-TEE`.
- **Analogue only:**
  - The current `deepseek-ai/DeepSeek-V3.2-TEE` chute `398651e1-…` is a vLLM-template, `tee: true` text-generation chute, created 2025-12-16.
  - The same chute_id appears at rank 2 of the round-4 Gate B ranking. This suggests dataset chute IDs are platform chute IDs.
  - It says nothing about `0df3133d`. It is recorded as an observation and was **not** used for selection or for any calendar mapping.
- **Model-level vs exact-chute evidence:** the DeepSeek-V3-0324 model is a text-generation LLM. Nothing establishes which weights, revision, tokenizer, context limit, engine or request type the historical `-TEE` chute served.
- **Conclusion: unresolved.**
  - It is plausibly a confidential-compute deployment of DeepSeek-V3-0324 serving text generation. That rests on the name and on analogues, which the protocol forbids relying on.
  - **Missing evidence:**
    1. A historical record of chute `0df3133d`: template, model name and revision, engine args, `tee` flag, dates.
    2. An archived `/v1/models` entry with its context length.
    3. Confirmation that it served the same request type and tokenizer as `154ad01c`.
  - **Possible sources, not attempted:**
    - The CDX API, run from a client that can reach `web.archive.org`.
    - The Chutes authenticated `/chutes/<id>/evidence` endpoint, which needs an API key.
    - The dataset authors. They are not to be contacted at this stage.

### 5. 14-day windows (Gate A footer metadata only, no new requests)

| | Round 3 [06-21, 07-05) | Round 4 [09-20, 10-04) |
|---|---|---|
| Minutes | 20,160 | 20,160 |
| Containing pure-round segment | `s15:rg122`–`s30:rg088` (05-23 20:19 → 08-22 19:33) | `s30:rg090`–`s41:rg073` (08-22 20:48 → 11-20 18:31) |
| Margin after window end | 48.8 days | 47.8 days |
| Mixed/other-round row groups overlapping | 0 | 0 |
| Metadata anomalies | 0 | 0 |
| Largest adjacent gap in window | 0.038 s | 0.043 s |
| Overlapping row groups | 286 (s21 73–135, s22 0–135, s23 0–86) | 219 (s34 66–135, s35 0–135, s36 0–12) |
| Boundary row groups extending outside | `s21:rg073`, `s23:rg086` | `s34:rg066`, `s36:rg012` |

- Both windows are **contained**.
- Preserved baselines were not acquired: round 3 [05-24, 06-21) and round 4 [08-23, 09-20).
- No second-week traffic was inspected.

### 6. Candidate comparison (Gate B aggregates; round-1 calibration; round-2 B2 accounting)

| Seven-day metric | R3 `154ad01c` | R4 `0df3133d` | R1 first half | R1 second half |
|---|---:|---:|---:|---:|
| Invocation rows | 13,392,992 | 6,888,313 | 43,637,365 | 59,808,306 |
| Share of all in-window rows | 8.38% | 6.28% | — | — |
| Nominal distinct accounts | 14,261 | 13,664 | 48,650 | 58,029 |
| Largest-account share | 19.75% | 6.54% | 10.11% | 8.22% |
| Top-10 share | 32.31% | 8.42% | 14.71% | 12.87% |
| HHI / effective accounts (1/HHI) | 0.0433 / 23.1 | 0.00448 / 223.1 | 0.0109 / 91.5 | 0.00786 / 127.3 |
| Rows per account (mean) | 939 | 504 | 897 | 1,031 |
| Median daily accounts (min–max) | 11,100 (10,855–11,245) | 10,166 (9,815–10,409) | 33,486 | 40,102 |
| Daily accounts OLS slope (relative to mean) | −0.28%/day | −0.15%/day | — | — |
| Daily rows, second-half / first-half ratio | 1.003 | 1.014 | — | — |
| Hourly median accounts (midpoint / order stat) / max | 3,148 / 3,144 / 4,059 | 2,787 / 2,785 / 3,391 | 9,711 | 11,677.5 |
| Hourly max / median | 1.29 | 1.22 | — | — |
| Hourly accounts, second-half / first-half ratio | 0.998 | 1.060 | — | — |
| Zero days / zero hours | 0 / 0 | 0 / 0 | 0 / — | 0 / — |
| Busiest-24-hours share | 16.27% | 16.49% | 16.55% | 16.74% |
| Invalid-account rate | 0 | 0 | 0 | 0 |

- **Round-2 context.** Validated B2 accounting gives offered rows / distinct offered valid accounts for each week:

  | Week | Offered rows | Distinct accounts |
  |---|---:|---:|
  | b1 | 69.1 M | 124,356 |
  | b2 | 40.8 M | 93,710 |
  | b3 | 32.1 M | 9,963 |
  | b4 | 27.4 M | 10,933 |
  | b5 | 26.9 M | 11,299 |
  | b6 | 28.6 M | 11,470 |

  - Concentration measures are not available without reprocessing, so none were computed.
  - Both candidates' nominal account counts (13.7–14.3k) are close to round-2 weeks b3–b6. They are about one quarter of round 1's.
- **Nominal vs effective accounts.**
  - Nominal accounts count within-round identifiers that have at least one valid row.
  - Inverse-HHI counts how many equal-share accounts would give the same concentration of **invocation-row shares**. It is not a count of independent demand sources.
  - Round 3's rows are dominated by one account with about 20% of rows and a top 10 holding 32%, giving 23 effective accounts. Round 4 is about ten times less concentrated, at 223 effective accounts.
  - Neither measure says whether accounts are distinct users, customers or independent workloads.
- **Trends.** Both candidates are flat within the week: daily slopes are under 0.3% per day, and there are no zero days or hours. Seven days cannot show second-week behaviour.

### 7. Acquisition estimates (12-field schema)

| Block | Shards / row groups | EXACT projected bytes | EXACT reread | EXACT all-chute row upper bound | Candidate rows |
|---|---|---:|---:|---:|---|
| R3 b1 [06-21, 06-28) | 21 73–135, 22 0–97 / 161 | 2,425,534,871 | 0 | 161,236,903 | **13,392,992 exact (Gate B)** |
| R3 b2 [06-28, 07-05) | 22 97–135, 23 0–86 / 126 | 1,934,133,383 | 15,670,342 (`s22:rg097`) | 126,185,472 | ≈10.48 M (est. range 5.24–20.96 M) |
| R4 b1 [09-20, 09-27) | 34 66–135, 35 0–40 / 111 | 1,649,111,484 | 0 | 111,163,184 | **6,888,313 exact (Gate B)** |
| R4 b2 [09-27, 10-04) | 35 40–135, 36 0–12 / 109 | 1,632,249,030 | 15,038,548 (`s35:rg040`) | 109,160,448 | ≈6.76 M (est. range 3.38–13.53 M) |

- **Single-pass projection (exact):**
  - Round 3: 4,343,997,912.
  - Round 4: 3,266,321,966.
  - Combined: **7,610,319,878**.
- **Block totals including rereads (exact):**
  - Round 3: 4,359,668,254. Round 4: 3,281,360,514.
  - Combined: **7,641,028,768**, which is **≤ 12,000,000,000**.
  - Rereads total 30,708,890.
- **Second-week estimates (labelled ESTIMATES):** first-week exact count × (second-week ÷ first-week all-chute rows in the overlapping row groups), with a 0.5×–2× range.
- **Storage and resources (estimates):**
  - Selected-chute source parquet: ≤ 0.57 GB for round 3 and ≤ 0.34 GB for round 4. The basis is 16.5 B per row, from round-2 B1.
  - Validation temp per block: ≤ 6.2 GB (R3 b1), using the conservative W1 rate of 230 B per row. Round 2 measured 0 B. The 27 GB subdivision trigger is never approached.
  - Peak RSS: 1.4–2.0 GB.
  - Time: about 2–3 min transfer per block plus validation, under 30 min in total.
  - Remote transfer covers **all chutes'** 12 column chunks. Local storage holds the selected chute only.

### 8. Budgets and checkpointed design (proposed)

| Block | Review (1.28×) | Hard (1.5×) | In-flight interrupt (1.6× + 256 MiB) |
|---|---:|---:|---:|
| R3 b1 | 3,104,684,635 | 3,638,302,307 | 4,149,291,250 |
| R3 b2 | 2,475,690,731 | 2,901,200,075 | 3,363,048,869 |
| R4 b1 | 2,110,862,700 | 2,473,667,226 | 2,907,013,831 |
| R4 b2 | 2,089,278,759 | 2,448,373,545 | 2,880,033,904 |

- **Per-candidate cumulative hard limit** (1.35 × block projection): R3 5,885,552,142; R4 4,429,836,693.
- **Combined budget:**
  - Combined cumulative hard cap: **10,373,777,445**. This is 1.35 × combined projection, plus 1 MiB per shard per block for footers, plus 50 MB for metadata and redirects.
  - Expected high: 9,838,905,432 (1.28×).
  - Worst case including one failed attempt of the largest block at its hard limit: 14,012,079,752.
  - All are **≤ 15,040,000,000**.
  - The driver would refuse any block for which measured cumulative logged HTTP plus that block's hard limit exceeds the combined cap.
- **Order and checkpoints:**
  - Blocks run strictly sequentially: R3 b1 → R3 b2 → R4 b1 → R4 b2.
  - Durable STARTED / COMPLETE markers are kept per block.
  - A STARTED marker without COMPLETE needs approval before any retry.
- **Safeguards (unchanged):**
  - Machine: AC power; available memory ≥ 2.5 GiB; memory pressure below critical; swap review; free disk ≥ 10 GB plus the projected need; no duplicate processes; no competing downloads.
  - DuckDB and process: DuckDB 2 GB, 1 thread; RSS review at 4 GiB, hard stop at 6 GiB; temp hard limit 30 GB; subdivision trigger 27 GB; per-block timeout 7,200 s.
  - The plans record these limits with approval status "PROPOSED – not approved for execution".
- **Plans (locked, fingerprinted, in `plans/`):**
  - `step_6_gate_c_round3_14day_extract_plan.json`, SHA-256 `8f3bf6e2b16a4ce1e53973287ec786555e1ba584ae76f1a0a717e4c0c26fbc78`.
  - `step_6_gate_c_round4_14day_extract_plan.json`, SHA-256 `a0c02e658fe75d605f247f1d07201d11df432b1c905c355c8fd915dbda568e78`.

### 9. Validation plan (proposed)

- **Existing extractor validation, per block:**
  - Schema and the 12 Arrow types.
  - Scope: chute, round and half-open bounds.
  - Exact duplicate `invocation_id` checks, within and across blocks.
  - Per-day coverage.
  - Token profiles, including the 131072 and 163840 counts (diagnostic only).
  - Source identity: the footer of every planned row group.
  - HTTP log and profile row counts.
- **New per-candidate checks:**
  - b1 scoped rows must equal the Gate B observed invocation rows **exactly**: 13,392,992 for R3 and 6,888,313 for R4. The b1 distinct valid accounts must equal 14,261 and 13,664, and the b1 daily rows must equal the Gate B daily arrays. Any mismatch stops the run before b2 and must be explained.
  - Distinct accounts for the full 14 days are computed by one `COUNT(DISTINCT user_id)` over both block files, never by summing blocks.
- **Preservation and stop conditions:**
  - Missing, anomalous and over-cap records are preserved. No filtering is applied.
  - A day with zero candidate rows is a stop condition. This is already enforced by the extractor.

### 10. Future filtering and replication design (proposal only; nothing executed)

- **Token caps:**
  - Round 3 keeps the 131072 primary cap and the 163840 required sensitivity. This is the same chute as round 1.
  - Round 4: the caps rest on the context limit of the serving deployment, which is unknown for the TEE chute. If it is ever approved, apply the same definitions as a pre-specified rule. Report the share of rows above 131072 and 163840 as diagnostics. Treat applicability as an assumption, not a verified fact.
- **Experiments:** the four original 14-day experiments (whole-day, top-10-fixed, random-minute, within-week), each over the exact 20,160-minute grid including zero minutes. The p99 is `x_(19959)` (exact order statistic).
- **Draws:** 100 per experiment, under the same convergence criterion.
- **Seeds:** proposed prospective master seeds **5301** (round 3) and **5401** (round 4). They follow the round-2 5201–5242 convention and must be fixed before any outcome is seen. No draw has been made.

### 11. Neutrality and confounders

Both candidates are kept. Their differences are confounded with:
- round and identity space;
- platform conditions and time period;
- concentration (R3 has one dominant account, with 23 vs 223 effective accounts);
- service type and deployment (TEE confidential VMs; potentially different engine, limits or pricing behaviour);
- population size (about a quarter of round 1);
- mean rows per account;
- the unknown cause of the March 31 round-2 discontinuity;
- missing-token rates (unknown until acquisition);
- the round-3 largest-account share, which sits at the 20% threshold.

A contrast between the candidates cannot be attributed to any single factor.

### 12. Unchanged

- B3c extensions remain deferred.
- B3d work is unchanged.
- No Gate B repeat, baselines, extra models, windows or rounds.

### Decisions needed from the user

1. **Round-4 eligibility.** Options:
   - (a) authorize a further narrow historical search through a client that can reach the Internet Archive CDX;
   - (b) accept the chute provisionally as a text-generation workload, documented as an assumption;
   - (c) drop it.
2. **Round 3 alone.** Whether to acquire the round-3 candidate alone, which the current authorization forbids.
3. **Approval of the proposed limits, combined cap, seeds and launcher** before any execution.

## Step 6 Gate C acquisition: round-3 and round-4 14-day request-level sources (December 6, 2026)

**Outcome:** both authorized candidates were acquired in full and validated, with no stops, retries or failures. The four blocks ran sequentially, R3 b1 → R3 b2 → R4 b1 → R4 b2. Each first week reconciles **exactly** with Gate B. No filtering, account-minute aggregation or randomization was done. The reserved baselines were not acquired. Gate A and Gate B were not repeated.

### Round-4 service-type evidence (updated)

- **New evidence (supplied by Kat, relayed by the user on December 6, 2026; not independently verified):**
  - The official page `https://chutes.ai/app/chute/0df3133d-c477-56d2-b4db-f2093bb150a1` reportedly shows the exact chute ID `0df3133d-c477-56d2-b4db-f2093bb150a1`.
  - Category: **Language Model**.
  - Description: **DeepSeek V3 0324 TEE fp8**.
  - Endpoint: **`/v1/chat/completions`**.
- **My retrieval on December 6, 2026:**
  - A plain HTTP fetch returned **404**.
  - A rendered fetch in the built-in browser also returned HTTP 404, with the page "Model Not Found – The model you're looking for doesn't exist or may have been removed."
  - The page content could therefore **not** be retrieved programmatically.
  - The evidence is recorded as reported in `outputs/step_6_gate_c/evidence/round4_chute_page_evidence.json` (SHA-256 `f2fa5f6a…`, Git-excluded).
  - A removed page is absence of evidence, not contradiction. No affirmative contradicting evidence was found.
- **Earlier findings retained:**
  - The exact historical chute record was unavailable.
  - The API endpoint returned 404.
  - The Internet Archive search was incomplete because the CDX API was unreachable.
  - The current TEE documentation does not establish the historical configuration.
- **Decision (user, December 6, 2026):** the exact chute-ID match, the Language Model category and the chat-completions endpoint are accepted as sufficient for **text-generation eligibility in recorded-token workload analysis**. This overrides the earlier requirement for definitive historical service-type verification.
- **Not established:**
  - the historical model revision;
  - whether FP8 was used;
  - the historical TEE implementation or attestation status;
  - the historical GPU hardware;
  - the historical inference engine;
  - historical context-length enforcement;
  - whether the historical configuration matched the current one.

  These questions are retained for the eventual consolidated follow-up with William Nixon, who has not been contacted.
- **Evidence standards:** recorded-token alignment analysis needs only a text-generation workload with recorded token measurements. Hardware, serving-capacity, TEE-performance or cost modelling would need the stronger historical evidence above. None of those is claimed.

### Launcher (commit `7dbd01a`)

- **Files:**
  - [gate_c_acquisition.py](src/gate_c_acquisition.py) is a thin, candidate-locked wrapper. It calls the **unchanged** `blockwise_extraction.run_blockwise_extraction`, one block per extractor session. The implementation fingerprint is `2f9876a6…`, identical for both runs.
  - [run_gate_c_acquisition.py](scripts/run_gate_c_acquisition.py) provides the subcommands `verify`, `run`, `reconcile`, `record-service-decision` and `status`.
  - The round-2 plan and launcher are untouched.
- **Checks before every block:**
  - Locked plan SHA-256, exact chute ID, model name, round, 20,160-minute window, block intervals, 12-field schema and Arrow types, dataset revision, all approved limits, and the per-candidate cumulative limit.
  - The fixed global order; unresolved failed, quarantined or temporary attempts (which stop for review); and the combined cap.
  - The combined-cap check is measured logged HTTP of completed blocks plus that block's hard limit, which must be ≤ 10,373,777,445.
  - A machine gate: AC power; available memory ≥ 2.5 GiB; memory pressure below critical; swap recorded; free disk ≥ projected need plus 30 GB plus a 10 GB margin; no duplicate processes; background traffic ≤ 2 MB/s.
- **Gates between blocks:**
  - Exact first-week reconciliation with Gate B is required before any second week.
  - For round 4, a recorded service-characterization decision is required before b2.
- **Extractor safeguards (unchanged):**
  - Per-block review and hard ratios, and the in-flight machine-wide interrupt.
  - RSS 4 GiB review / 6 GiB hard; DuckDB 2 GB, 1 thread; 30 GB temp; 27 GB subdivision trigger.
  - Atomic markers, checksums, quarantine and compatible resume.
- **Tests:** 16 new synthetic tests in [test_gate_c_acquisition.py](tests/test_gate_c_acquisition.py). They cover:
  - identity mismatches for chute, round, SHA, window, cumulative limit, a limit value and an unapproved round;
  - the full four-block sequence and reuse without re-extraction;
  - a reconciliation mismatch stopping before b2;
  - the service-decision gate;
  - the combined cap, the machine gate, unresolved attempts and out-of-order refusal.
  - The full suite passes (204 tests).
- **Locked plans used unchanged:**
  - round 3 `8f3bf6e2b16a4ce1e53973287ec786555e1ba584ae76f1a0a717e4c0c26fbc78`;
  - round 4 `a0c02e658fe75d605f247f1d07201d11df432b1c905c355c8fd915dbda568e78`.

### Execution (detached `nohup caffeinate`; durable records in `outputs/step_6_gate_c/acquisition/`)

| Block | Logged HTTP | Exact projection | Ratio | Machine-wide received | HTTP requests | Wall time | Sampled / lifetime peak RSS | Temp |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| R3 b1 [06-21, 06-28) | 2,409,932,588 | 2,425,534,871 | 0.9936 | 2,534,158,336 | 1,364 ranged GET 206 + 4 HEAD | 183 s | 1.02 / 1.02 GB | 0 |
| R3 b2 [06-28, 07-05) | 1,923,042,706 | 1,934,133,383 | 0.9943 | 2,038,810,624 | 1,041 GET 206 + 4 HEAD | 135 s | 1.32 / 1.34 GB | 0 |
| R4 b1 [09-20, 09-27) | 1,637,426,157 | 1,649,111,484 | 0.9929 | 1,728,964,608 | 950 GET 206 + 4 HEAD | 119 s | 1.65 / 1.66 GB | 0 |
| R4 b2 [09-27, 10-04) | 1,628,455,792 | 1,632,249,030 | 0.9977 | 1,725,040,640 | 947 GET 206 + 4 HEAD | 102 s | 2.11 / 2.11 GB | 0 |
| **Total** | **7,598,857,243** | 7,641,028,768 | 0.9945 | 8,026,974,208 | 4,318 | — | max 2.11 GB | 0 |

- **Transfer:**
  - There were no non-range full-file GETs, no retries, no failures and no quarantine.
  - Logged HTTP is the sum of GET Content-Length values, the extractor's measure. Machine-wide received bytes cover all host traffic and TLS overhead; they are an interruption safeguard, not an exact cap.
  - Remaining active budget: 2,774,920,202 bytes of 10,373,777,445.
- **Machine gate readings at the four checks:**
  - memory pressure 2 (warn; never critical);
  - available memory 3.04–4.45 GB;
  - swap used 6.35–7.65 GB, recorded but not a gate (it was already high before the run);
  - free disk at least 206.8 GB;
  - background traffic at most 94 kB/s.
- **Timeline:** run 1 went from 17:29:39 to 17:37:12 UTC and stopped as designed for the round-4 service review. Run 2 went from 17:37:31 to 17:39:19.
- **Validation time:** about 5 s per block, included in the wall times above.

### Reconciliation, coverage and counts

| | R3 b1 | R3 b2 | R3 14 days | R4 b1 | R4 b2 | R4 14 days |
|---|---:|---:|---:|---:|---:|---:|
| Offered requests | 13,392,992 | 12,904,201 | **26,297,193** | 6,888,313 | 7,091,545 | **13,979,858** |
| Distinct valid accounts | 14,261 | 14,730 | **15,808** | 13,664 | 13,436 | **14,939** |
| Invalid-account rows | 0 | 0 | 0 | 0 | 0 | 0 |
| Duplicate invocation_id (within / across) | 0 | 0 / 0 | 0 | 0 | 0 / 0 | 0 |
| Minimum daily requests | 1,868,334 | 1,761,029 | 1,761,029 | 875,944 | 947,688 | 875,944 |
| Distinct instance_id | 378 | 280 | 628 | 55 | 73 | 112 |
| Source parquet (bytes) | 210,683,015 | 204,171,468 | — | 114,132,072 | 118,214,578 | — |
| Source SHA-256 | `20b3dab3…1422` | `c1bea5c1…7ae7` | — | `111e0af9…0124` | `e72feabc…7695` | — |

- **First-week reconciliation:** each first week equals Gate B **exactly** on total rows, valid-account rows, distinct accounts, the 7 daily row counts and the 7 daily account counts. Records: `round_3_first_week_reconciliation.json` (`28599646…`) and `round_4_first_week_reconciliation.json` (`68410832…`).
- **Full-window accounts:** 14-day distinct accounts come from one `COUNT(DISTINCT user_id)` over both files, never from a sum of blocks.
- **Coverage:** blocks are contiguous and non-overlapping. They cover exactly [06-21, 07-05) and [09-20, 10-04), with `DATASET_COMPLETE.json` recorded (`96e5c109…`, `c4d45374…`). All 28 days have requests.
- **Preservation:** all 3,113 files under `outputs/`, `plans/` and `reference/`, excluding Gate C outputs, are unchanged. This was checked by size and SHA-256 snapshots before and after.

### Source-quality profiles (full 14-day windows; `outputs/step_6_gate_c/profiles/`, exact `quantile_disc`)

| | R3 `154ad01c` | R4 `0df3133d` | R1 W1 (documented) | R2 b1 (documented) |
|---|---:|---:|---:|---:|
| `it` and `ot` both null | 1,153,061 (4.38%) | 87,136 (0.62%) | 4,618,643 (4.47%) | 11,675,916 (16.9%) |
| Only one of `it`/`ot` null | 0 | 0 | 0 | 0 |
| Negative / non-finite / fractional `it` or `ot` | 0 | 0 | 0 | 0 |
| Valid zero `it` / `ot` | 0 / 0 | 0 / 1 | 2 / 227 | 0 / 0 |
| Valid `it` p50 / p90 / p99 / p99.9 | 6,602 / 18,714 / 68,377 / 117,988 | 7,639 / 20,286 / 67,789 / 117,844 | — | 6,683 / 16,180 / 57,570 / 113,378 |
| Valid `ot` p50 / p90 / p99 / p99.9 | 313 / 577 / 1,065 / 1,921 | 325 / 573 / 1,021 / 1,891 | — | 299 / 500 / 921 / 1,750 |
| Mean valid `it` / `ot` | 10,036 / 346.7 | 10,891 / 357.2 | 7,541 / 410 | 9,517 / 316 |
| Max valid `it` / `ot` | 428,904 / 27,655 | 1,595,801 / 65,536 | 27,790,548 / 36,953 | 4,967,930 / 192,921 |
| Valid `it` > 131,072 / > 163,840 | 5,233 / 553 | 2,136 / 297 | 66,123 / 52,965 | 17,916 / 487 |
| Share of valid > 131,072 / > 163,840 | 0.0208% / 0.0022% | 0.0154% / 0.0021% | 0.0669% / 0.0536% | 0.0312% / 0.00085% |
| Exact recorded `it` / `ot` totals | 252,351,915,776 / 8,716,630,972 | 151,304,394,279 / 4,962,331,140 | — | — |
| `ct` non-null | 0 (100% null) | 0 (100% null) | 0 | 0 |
| `ttft` null | 3,616,241 (13.75%) | 1,780,095 (12.73%) | — | 29.45% |
| `completed_at` null | 652,112 (2.48%) | 0 | — | 7.17% |
| Negative duration | 0 | 0 | — | 0 |
| Duration p50 / p90 / p99 / max (s) | 7.98 / 17.2 / 38.1 / 754 | 22.3 / 46.2 / 100.0 / 2,907 | — | — |
| Function names | chat_stream 89.7%, chat 9.4%, completion_stream 0.84%, completion 0.06% | chat_stream 87.2%, chat 12.5%, completion_stream 0.30%, completion 0.015%, get_models 10 rows | — | chat_stream 86.3%, chat 13.4%, completion_stream 0.36%, completion 0.02%, get_models 468 |

- **Per-block profiles** are in the same directory: `round_{3,4}_{b1,b2}.json`.
- **Weekly stability:** within each candidate the second week matches the first. Joint missingness was 4.65% → 4.11% (R3) and 0.67% → 0.58% (R4). Medians are essentially unchanged.
- **TTFT pattern:** in all rounds, non-streaming `chat`/`completion` rows have null TTFT, and streaming rows have TTFT except when tokens are missing.
- **Cautions:**
  - Null `ct` means no cached-token measurement; it does not mean zero cached tokens.
  - Missing-token rows are not assumed to be rate-limited or zero-work.
  - The 1,595,801-token round-4 input has `ot = 1`. The round-4 maximum output of 65,536 (= 2¹⁶) is a single `chat` row.
  - These observations are descriptive only.

### Round-4 service characterization (first week, reviewed before b2)

- **Consistent with text generation:**
  - It uses the same function-name set as the original chute in rounds 2–3 (chat_stream 87.6%, chat 12.1%, completion_stream 0.29%, completion 0.02%).
  - Token distributions are close to round 3: `it` median 7,683 vs 6,602 and p99 66,282 vs 68,377; `ot` median 327 vs 313 and p99 1,000 vs 1,065.
  - There are no invalid token values and no valid zero outputs.
  - TTFT is present for streaming rows (16,165 null, all of them missing-token rows) and null for non-streaming rows, as in round 3.
- **Differences, which do not contradict that reading:**
  - much lower joint missingness (0.67% vs 4.65%);
  - no null `completed_at`;
  - longer durations (median 22.3 s vs 8.0 s);
  - higher TTFT (median 1.74 s vs 1.11 s);
  - far fewer instance IDs (55 vs 378).
- **What this does not establish:** the exact model, revision, quantization, TEE status, hardware or engine. Duration and TTFT differences are not interpreted as TEE performance.
- **Decision record:** `round_4_service_characterization_decision.json` (`20cfd9db…`), stating "consistent". Second-week acquisition proceeded.
- **Recommendation:** the evidence is adequate for **exploratory recorded-token alignment analysis** of round 4, treated as a separate service with its own account space. Uncertainty remains about the historical serving configuration. Any capacity, hardware or TEE-specific claim would need the missing historical evidence.

### Prospective seeds (approved December 6, 2026; recorded before any draw)

- Round-3 replication window: master seed **5301**. Round-4 replication window: master seed **5401**.
- No draws were made.
- The filtering definitions, experimental configuration, draw count and sensitivities still need separate approval.
- B3c extensions stay deferred: no extension of W1 to 400, W2 to 425, W3 to 600 or the full 42-day window to 1,900 draws. The existing convergence reports and their outstanding precision failures are preserved, and the criterion is unchanged.

### Recommended subsequent filtering and replication design (proposal only; requires approval)

- **Inclusion:** the existing request-level rule, unchanged. An account must be nonblank. Both `it` and `ot` must be non-null, finite, non-negative and integer. The `it` cap is **131,072** (primary), with **163,840** as the required sensitivity. Missing-token rows are retained in offered-demand counts and reported. `ct`, `ttft` and `completed_at` are not filters.
- **Round 4:** the cap's applicability depends on the deployment's unknown context limit. Apply it as a pre-specified definition and report the above-cap counts (2,136 / 297) and the extreme inputs as diagnostics. Introduce no new rule.
- **Experiments:** the four original 14-day experiments (whole-day, top-10-fixed, random-minute, within-week). Each uses the full 20,160-minute grid including zero minutes, the exact p99 `x_(19959)`, seeds 5301 and 5401, and the existing convergence criterion.
- **Expectations and interpretation:**
  - No assumption that either candidate will show a positive alignment contrast.
  - Round 3 gives a same-chute comparison with the original workload.
  - Round 4 gives a contrasting invocation-concentration profile: about 223.1 effective accounts vs 23.1 in round 3, from the Gate B seven-day screen. These are invocation-count diversity statistics, not token-demand or GPU-work diversity.
  - The rounds stay separate identity spaces. Results must never be linked or pooled at the account level.

## Step 6 Gate D: filtering, diagnostics and 100-draw replication of the Gate C candidates (December 6, 2026; approved; awaiting review)

Scope as approved: R3 = DeepSeek-V3-0324, chute `154ad01c-…`, round 3, normalized [1970-06-21, 1970-07-05), seed 5301; R4 = DeepSeek-V3-0324-TEE, chute `0df3133d-…`, round 4, [1970-09-20, 1970-10-04), seed 5401. Local only; no remote access; no round-1/round-2 request-level source was read; accounts are never matched across rounds (identifiers `u3_*`/`u4_*` are used only inside their own window). R4 remains exploratory recorded-token evidence: Kat's chute-page observation is recorded as reported, not verified; model revision, FP8, TEE/attestation, GPU, engine, context-length enforcement and historical-vs-current configuration are unresolved. Nothing below is a TEE-vs-GPU comparison or evidence of TEE overhead. Caps (131072 primary, 163840 sensitivity) are prespecified comparative definitions for R4, not documented historical limits.

Code: `src/gate_d.py` (provenance, preservation, B2 configuration), `src/gate_d_reports.py` (exact concentration, conservation, predeclared rule; pure functions), `src/gate_d_diagnostics.py` (DuckDB diagnostics), `scripts/run_gate_d.py` (`verify`, `filter`, `status`, `conservation`, `diagnostics`, `cross-round`), `scripts/run_gate_d_randomization.py` (`describe`, `run`, `status`, `validate`, `analyze`), `tests/test_gate_d.py` (10 synthetic tests). Outputs (Git-excluded) under `outputs/step_6_gate_d/`.

### Provenance and preservation (`outputs/step_6_gate_d/provenance.json`, sha256 `1d273bdb…`)

- Both candidates passed every check (R3 24, R4 25): locked plan identity (`8f3bf6e2…`, `a0c02e65…`); `DATASET_COMPLETE.json` (`96e5c109…`, `c4d45374…`), its plan, window, totals, zero invalid accounts and 14 fully covered days; re-hashed block sources equal to the approved checksums, completion records and manifests; exact row counts (R3 13,392,992 + 12,904,201 = 26,297,193; R4 6,888,313 + 7,091,545 = 13,979,858); the 12-field schema; zero wrong-chute, wrong-round and outside-block rows; contiguous non-overlapping blocks; passed first-week Gate B reconciliation; the recorded R4 service-characterization decision; and full-window distinct valid accounts recomputed in one `COUNT DISTINCT` (R3 15,808; R4 14,939; invocation IDs unique).
- All 3,113 files in the pre-acquisition preservation snapshot are present and unchanged: 3,082 re-hashed; 31 files under the round-1/round-2 request-level source paths were compared by size only because the authorization forbids rereading them.

### Filtering (unchanged B2 implementation; `outputs/step_6_gate_d/filtering/round_{3,4}/`)

- `run_b2` was reused unchanged through a configuration wrapper (`gate_d.build_b2_config`): 7-day blocks, both caps, sequential R3 then R4, all B2 safeguards (AC power, ≥2.5 GiB available, pressure, disk, duplicate processes, DuckDB 2 GB / 1 thread, RSS 4/6 GiB, 30 GB temp, 27 GB subdivision review, durable checkpoints). The B2 run-identity `kind` label still says "round2" because the module is unchanged; `rehash_round` and `chute_id` identify each candidate. Each block took ≈14–22 s; peak RSS 2.43 GB (R3) and 2.30 GB (R4); peak DuckDB temp 0.88 GB; no stop, quarantine or restart. Swap was high (≈7 GB, recorded only); pressure level 2.
- **Exact conservation** (`reports/round_{3,4}_conservation.json`; every check passed): blocks and days sum exactly to 14-day totals; included + excluded = offered under both caps; distinct counts come from the combined files (never summed); p99 indices 9,980 (7 days) and 19,959 (14 days).

| | R3 | R4 |
|---|---:|---:|
| Offered requests / distinct offered accounts | 26,297,193 / 15,808 | 13,979,858 / 14,939 |
| Excluded: missing it or ot (joint) | 1,153,061 | 87,136 |
| Excluded: input above 131072 / above 163840 | 5,233 / 553 | 2,136 / 297 |
| Other exclusion reasons (invalid account, non-finite, negative, non-integer) | 0 | 0 |
| Included requests, primary / sensitivity | 25,138,899 / 25,143,579 | 13,890,586 / 13,892,425 |
| Eligible accounts, primary / sensitivity (accounts with no eligible workload) | 15,791 / 15,792 (17 / 16) | 14,932 / 14,936 (7 / 3) |
| Sparse account-minute rows, primary / sensitivity | 13,374,889 / 13,378,529 | 10,516,873 / 10,518,507 |
| Primary included it / ot tokens | 251,562,343,213 / 8,714,211,285 | 150,857,800,548 / 4,961,317,177 |
| Zero-offered minutes / zero-included minutes (both caps) | 0 / 0 | 0 / 0 |
| Primary minute p99 / max: it | 15,939,230 / 18,430,050 | 10,057,404 / 11,032,892 |
| Primary minute p99 / max: ot | 527,251 / 642,166 | 314,152 / 343,346 |

### Predeclared discontinuity / anomaly rule (fixed in code before any Gate D diagnostic was viewed)

`gate_d_reports.RULE`: a flag is raised by any consecutive-day ratio of distinct offered accounts or primary included it outside [0.5, 2]; a second-half/first-half distinct-account ratio outside [0.67, 1.5]; an absolute day-over-day change >0.25 in the largest account's primary-it share; a 24-h-after / 24-h-before mean hourly distinct-account ratio outside [0.5, 2] at any hour boundary; an absolute day-over-day change >0.10 in the jointly-missing rate (anomaly); a zero-offered run >60 minutes (anomaly); any conservation failure (anomaly). **Result: no flag for either candidate.** Half ratios 1.033 (R3) and 0.983 (R4); hourly step ratios in [0.963, 1.075] (R3) and [0.906, 1.153] (R4); no zero-offered minutes. There is nothing comparable to the round-2 1970-03-31 population discontinuity (round-2 weekly accounts 124,356 → 93,710 → 9,963). Under the user's conditional authorization the 100-draw experiments were therefore run.

Sub-threshold changes reported for review (not discontinuities under the rule; no cause inferred): (i) R4's largest primary-it account `u4_0011476` rises gradually from a 0.036–0.044 daily share (Sep 20–26) to 0.053–0.062 (Sep 27 – Oct 3); because effective accounts are dominated by the top share, daily effective accounts fall from ≈500–585 to ≈230–310, and the second-week effective accounts are about half the first week's (primary it 547.9 → 280.9; offered 223.1 → 90.0). (ii) R3's largest account `u3_0017035` falls from 0.096–0.110 to 0.085–0.089 from Jun 30, raising daily effective accounts from ≈70–80 to ≈107–113; its second account `u3_0051824` falls from ≈0.053 to ≈0.033 from Jun 26. Volumes and account counts are stable through both changes. No constrained counterfactual is proposed for these.

### Account concentration (complete per-account totals; offered-account denominator population; zeros explicit)

Full 14 days (`reports/round_{3,4}_diagnostics.json` → `concentration`):

| Measure | R3 top1 / top5 / top10 / top100 | R3 HHI (effective) | R4 top1 / top5 / top10 / top100 | R4 HHI (effective) |
|---|---|---|---|---|
| Offered requests | 0.182 / 0.287 / 0.302 / 0.345 | 0.0366 (27.3) | 0.085 / 0.100 / 0.109 / 0.156 | 0.0074 (134.6) |
| Primary included requests | 0.171 / 0.278 / 0.295 / 0.337 | 0.0330 (30.3) | 0.085 / 0.099 / 0.106 / 0.154 | 0.0075 (133.7) |
| Primary it | 0.098 / 0.160 / 0.172 / 0.251 | 0.0116 (86.2) | 0.048 / 0.060 / 0.069 / 0.152 | 0.0026 (386.2) |
| Primary ot | 0.126 / 0.233 / 0.253 / 0.301 | 0.0202 (49.5) | 0.061 / 0.079 / 0.085 / 0.136 | 0.0040 (252.3) |
| Sensitivity it / ot | 0.098 / 0.125 top1 (86.4 / 49.5) | | 0.048 / 0.061 top1 (385.7 / 252.4) | |

- **Is R4 still more diversified when measured by tokens? Yes**, and more so than by requests: effective accounts R4/R3 are 4.9× (offered), 4.5× (primary requests), 4.5× (primary it) and 5.1× (primary ot). In both candidates token concentration is *lower* than request concentration (the largest request accounts send shorter requests). Halves: R3 b1/b2 primary-it effective 75.8 / 97.9; R4 548 / 281 (see above). Sensitivity results differ from primary only in the third decimal.
- Median daily / hourly active offered accounts: R3 11,207.5 / 3,162; R4 10,160 / 2,800.5 (included-workload medians differ by ≤14).
- Within-candidate identity comparison (top 10): R3 offered vs primary it share 5 of 10 (same top 3 `u3_0017035`, `u3_0051824`, `u3_0005321`); offered vs primary ot 9. R4 offered vs primary it 3 of 10 and vs primary ot 5; `u4_0011476` is first on every measure. Primary vs sensitivity top-10 it lists are identical in both.
- Positive-total distribution: R3 primary-it per-account median 5.46M, p99 117M tokens; R4 3.98M and 83.5M.

### Cross-round 14-day table (`reports/cross_round_14day_comparison.json`; existing validated derivatives only; no alignment contrasts computed)

| Window | Offered requests | Accounts | Joint-missing rate | Offered effective (top1) | Primary-it effective (top1) | Primary-ot effective | Primary-it p99 / max | Zero-offered minutes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R1 [01-29, 02-12) | 103,445,671 | 64,007 | 4.46% | 112.6 (0.090) | 65.2 (0.123) | 121.5 | 50.81M / 55.85M | 7 |
| R2 W1 [03-21, 04-04) | 109,893,485 | 130,118 | 14.77% | 31.2 (0.179) | 27.6 (0.190) | 24.1 | 63.32M / 66.57M | 8 |
| R2 W2 [04-04, 04-18) | 59,512,765 | 11,470 | 5.74% | 2.2 (0.672) | 2.2 (0.674) | 2.1 | 34.50M / 37.49M | 7 |
| R2 W3 [04-18, 05-02) | 55,513,649 | 12,295 | 4.91% | 2.8 (0.588) | 2.9 (0.590) | 2.9 | 29.30M / 33.48M | 110 |
| R3 | 26,297,193 | 15,808 | 4.38% | 27.3 (0.182) | 86.2 (0.098) | 49.5 | 15.94M / 18.43M | 0 |
| R4 | 13,979,858 | 14,939 | 0.62% | 134.6 (0.085) | 386.2 (0.048) | 252.3 | 10.06M / 11.03M | 0 |

Definitions are comparable (same eligibility, cap-exclusion, zero-filled 20,160-minute series, p99 = x_(19959)). Gaps: R1 uses the Step 2 derivatives (no TTFT/`completed_at` minute grid, so R1 TTFT and completion missingness are not in this table); R2 W1 straddles the 1970-03-31 discontinuity; the 42-day round-2 window is complementary and excluded. R1 is the only window where token concentration exceeds offered concentration.

### Temporal structure

- Daily offered requests R3 1.76–2.01M, R4 0.88–1.06M; daily distinct accounts R3 10,855–11,463, R4 9,815–10,409. Half-vs-half (b2/b1): R3 offered 0.964, primary it 0.984, ot 0.976, accounts 1.033; R4 1.030, 1.023, 1.017, 0.983.
- Continuity (within candidate only): R3 13,183 accounts active in both weeks, 1,078 b1-only, 1,547 b2-only; 97.4% of b2 offered requests come from accounts also active in b1. R4 12,161 / 1,503 / 1,275; 97.7%. New first-seen accounts decline smoothly after day 1 (R3 1,165 on day 2 to 165–305/day; R4 1,432 to 142–233/day).
- Hourly series, hour-of-day profiles (full and per half) are saved; no zero-offered or zero-included minute exists in either window.

### Missingness (offered requests; request-level from the Gate C sources)

| | R3 | R4 |
|---|---:|---:|
| Jointly missing it+ot | 1,153,061 (4.38%; b1 4.65%, b2 4.11%) | 87,136 (0.62%; b1 0.67%, b2 0.58%) |
| it-only / ot-only missing | 0 / 0 | 0 / 0 |
| TTFT missing / `completed_at` missing | 13.75% / 2.48% | 12.73% / 0.00% |
| Daily joint-missing range | 2.68–7.64% | 0.31–1.81% |
| Accounts with any missing request | 13,418 (84.9%) | 5,753 (38.5%) |
| Top-1 / top-10 share of missing requests | 0.417 / 0.487 | 0.508 / 0.691 |
| `completed_at` missing given tokens jointly missing / present | 56.6% / 0% | 0% / 0% |
| TTFT missing given tokens present | 9.80% | 12.19% |
| Joint-missing rate inside / outside busiest-1% offered minutes | 18.47% / 4.19% | 2.86% / 0.59% |
| … inside / outside busiest-1% recorded-it minutes | 3.87% / 4.39% | 0.27% / 0.63% |

- By function: TTFT is null for every non-streaming `chat`/`completion` request in both rounds (structural); for streaming functions TTFT-null coincides with token-missing. R4 `chat` has a 3.18% joint-missing rate vs `chat_stream` 0.26%; R4 contains 10 `get_models` requests, all token-missing. R3 `chat_stream` 4.80%.
- Busiest-1% set overlaps (202 minutes, deterministic earlier-minute tie-break): offered vs primary-it 70 (R3) / 55 (R4); offered vs primary-ot 100 / 116; primary it vs ot 94 / 69; recorded vs primary it 190 / 196.
- Comparison: R1 4.46% joint missing; R2 W1 14.77%, W2 5.74%, W3 4.91%; R3 4.38%; R4 0.62% (the lowest observed). As in rounds 1 and 2, missingness is concentrated in a few accounts and elevated in the busiest offered minutes but not in the busiest token minutes. No interpretation as rate limiting, rejection or GPU work is made.

### Threshold sensitivity (no new threshold; no output cap)

- 131073–163840 band: R3 4,680 requests, 672.8M it tokens, 71 accounts (top-10 share 0.82); R4 1,839 requests, 268.4M tokens, 66 accounts (0.85). Above 163840: R3 553 requests (116.8M tokens; 48 accounts; top account 0.73); R4 297 requests (178.2M; 9 accounts; top account 0.45, top 10 = 1.00), of which 206 occur on 1970-09-21.
- Minute p99 / max differences (sensitivity − primary): R3 it +31,032 (+0.19%) / +324,558 (+1.76%); R4 it +5,730 (+0.06%) / 0. ot p99 +7 / +196; ot max unchanged. Busiest-1% overlap primary vs sensitivity: R3 it 191, ot 202, requests 201; R4 196, 199, 202.
- Extremes: R4 max it 1,595,801 (`u4_0038602`, `chat_stream`, ot 1, ttft 12.7 s, duration 8.5 s) and the next four (648,847–648,949, `u4_0033484`, ot 1) are excluded by both caps and enter neither capped series. R3's largest it (428,904; ot 1; `u3_0046888`) likewise. R4 max ot 65,536 (`u4_0008620`, `chat`, it 16,615, duration 1,323 s) is included by both caps; R4 has 2 requests with ot >32,768, R3 none (max 27,655). Leave-out influence of the five largest included requests: p99 unchanged except R4 primary ot (314,152 → 314,137); maxima unchanged; busiest sets overlap 201–202 of 202. The extremes do not drive p99 or max.

### Replication: 100-draw experiments (`outputs/step_6_gate_d/randomization/`)

- Design: the unchanged B3 engine with the round-2 14-day experiment set: `whole_day`, `top10_fixed` (top ten primary-it accounts over the 14 days: R3 share 0.172, R4 0.069), `random_minute`, `within_week`, plus the matched `whole_day_cap163840` sensitivity. It shares the whole-day draw offsets and account order, so it must be in the same run. This matches round-2 W2/W3. Offered and missing-token companion outcomes for every primary experiment. Seeds 5301 (R3) and 5401 (R4); exactly 100 draws each; the launcher refuses any other target.
- Execution: one session each, no quarantine or failure; mean compute 2.80 s/draw (R3) and 2.13 s/draw (R4); wall time 300 s / 233 s; ru_maxrss 0.85 / 0.78 GB; temp 0; minimum preflight available memory 3.17 GB; pressure ≤2. Run identities `387e9f9e…` (R3) and `b66b79b7…` (R4).
- **Independent validation**: 23/23 checks for each run. The reference was built from the Gate D minute grids and conservation report, independent of the engine. Draws 0 and 99 were recomputed from scratch and are byte-identical.
- Real vs shifted (full window, p99 reduction % = (real − mean)/real):

| Experiment | R3 it | R3 ot | R3 requests | R3 offered | R4 it | R4 ot | R4 requests | R4 offered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| whole_day | 3.39 | 1.49 | 0.58 | 1.87 | 5.89 | 5.56 | 6.44 | 6.46 |
| top10_fixed | 3.18 | 1.07 | 0.11 | 1.10 | 5.67 | 5.44 | 6.31 | 6.34 |
| random_minute | 10.70 | 6.34 | 5.78 | 7.68 | 14.24 | 11.28 | 12.02 | 11.80 |
| within_week | 3.57 | 1.56 | 0.83 | 2.08 | 3.01 | 2.92 | 4.15 | 4.17 |
| whole_day_cap163840 | 3.34 | 1.46 | 0.57 | — | 5.66 | 5.60 | 6.42 | — |

  No shifted draw reached the real p99 input in any experiment (0/100); for R3 requests, 23–50 draws did (whole_day 23, top10 50). Missing-token p99 reductions are large (R3 21.8–48.5%, R4 10.8–45.1%). Paired p99 contrasts: top10 − whole_day +0.21% (R3) and +0.22% (R4) of real it; random_minute − whole_day −7.3% / −8.3%; within_week − whole_day −0.18% / +2.88%; cap163840 − whole_day +0.24% / +0.28%. Max-statistic reductions: R3 it −1.5% (shifted mean exceeds real), R4 +4.8%. R3's real offered max (4,071) is a single-minute spike, so offered-max reductions are ≈48%.
- Context (reported, not contrasted): whole-day input p99 reduction R1 19.7% (200 draws), R2 W1 7.66%, W2 −2.21%, W3 −1.65%, R3 3.39%, R4 5.89%.
- **Convergence (unchanged prospective criterion): not met for either window.** All p99 outcomes and all p99 contrasts meet it (stability ≤1% of real between draws 75 and 100; MCSE ≤0.2% of real). The failures are max statistics only: R3 15 of 38 outcomes and 11 of 30 contrasts; R4 14 and 11. The criterion's recommended totals are 800 draws (R3) and 650 (R4). **Draws were not extended**; any extension requires approval.

### Decisions preserved

B3c extensions remain deferred (no W1 400, W2 425, W3 600 or full 1,900). B3d unchanged. No prior artifact was modified. No baseline, screening, cache, throughput, GPU, cost or power work was done.

## Step 7: consolidated B3d + Gate D empirical synthesis (December 6, 2026; Gate D accepted subject to the rule review; awaiting approval before capacity modeling)

Scope: synthesis of completed artifacts only. No source extraction, request-level read, filtering, randomization, remote access, new counterfactual, cache, throughput, GPU, cost or power work. Code commit `9f3b0e9` (`src/empirical_synthesis.py`, `scripts/run_empirical_synthesis.py`, `tests/test_empirical_synthesis.py`). Outputs (Git-excluded): `outputs/step_7_empirical_synthesis/`; `synthesis_manifest.json` (`304e7471…`) lists the SHA-256 of every input and output. The full tables A–J are in `result_tables.md` (`8809a78b…`), generated by `run_empirical_synthesis.py tables`.

### 1. Preservation and provenance

- **Preservation re-check after this stage:** `gate_d.verify_preservation` against the Gate C pre-acquisition snapshot found 3,113 files present and none changed or missing. 3,082 were re-hashed with SHA-256. The **31 round-1/round-2 request-level source files were compared by recorded size only**: their sizes are unchanged, but their byte-level identity was not independently re-verified, either during Gate D or here. No file under `outputs/` (outside `step_7_*`), `plans/` or `reference/` was modified during this stage (file modification-time check).
- **Inputs used:** the round-1 200-draw analysis (`all_draw_statistics.parquet`, `results.json`, `real_minute_vectors.parquet`), the round-2 B3c and Gate D run directories (per-draw `statistics.parquet`), their analysis outputs and convergence reports, the Gate D cross-round, diagnostics and conservation reports, and the existing account-minute derivatives (round 1 Step 2; round-2 B2 `combined_account_minute.parquet`; Gate D filtering blocks).
- **Round-1 real values** were recomputed from the saved real minute vectors (exact x_(19959) and maximum) and equal `results.json`.

### 2. Gate D discontinuity / anomaly rule review (researcher-defined; not previously approved; not independently validated)

**Implemented rule** (`src/gate_d_reports.py`, `RULE` and `evaluate_rule`; committed in `de80992`). It is evaluated in `gate_d_diagnostics.candidate_diagnostics`; the results are in `outputs/step_6_gate_d/reports/round_{3,4}_diagnostics.json` under `discontinuity_rule`. A window is flagged "material" if any one of these holds:

| Test | Threshold | R3 observed extreme | R4 observed extreme |
|---|---|---|---|
| Consecutive-day ratio of distinct offered accounts | outside [0.5, 2.0] | 0.976 (Jul 2) – 1.025 (Jun 27) | 0.943 (Sep 22) – 1.044 (Oct 3) |
| Consecutive-day ratio of primary included input tokens | outside [0.5, 2.0] | 0.937 (Jun 22) – 1.087 (Jul 4) | 0.881 (Sep 22) – 1.157 (Sep 24) |
| Absolute day-to-day change of the largest account's primary-input share | > 0.25 | 0.0251 on Jun 30 (10% of limit) | 0.0132 on Sep 27 (5% of limit) |
| Absolute day-to-day change of the jointly-missing rate | > 0.10 | 0.0390 on Jul 2 (39% of limit) | 0.0145 on Sep 29 (14% of limit) |
| Second-7-day / first-7-day distinct offered accounts | outside [0.67, 1.5] | 1.033 | 0.983 |
| Mean hourly distinct accounts, 24 h after / 24 h before each hour boundary | outside [0.5, 2.0] | 0.963 – 1.075 | 0.906 – 1.153 |
| Longest run of zero-offered minutes | > 60 min | 0 | 0 |
| Exact conservation failure | any | none | none |

- **Closest approaches to a threshold:** the jointly-missing-rate change in R3 (39% of its limit, Jul 2; the daily rate moved from 7.6% to 3.7%), and the hourly account step in R4 (lower end 0.906, against a 0.5 bound).
- **When the rule was fixed (evidence, not proof):**
  - The rule exists only as the committed code. Git records it in `de80992` (18:19:05Z) together with everything else, so git alone does not establish ordering.
  - The session transcript shows the rule appended to `gate_d_reports.py` at 18:01:53Z. Round-3 filtering finished writing at 18:01:47Z, but its result (a state summary only) was first viewed at 18:01:59Z. The first conservation report was viewed at 18:02:05Z; the diagnostics were first produced at 18:04:08Z (round 3) and 18:04:19Z (round 4), per file modification times.
  - **Limitation:** the Gate C source-quality profiles, viewed about 17:35–17:48Z, already contained *daily* request, token and distinct-account series for both candidates. So the rule was fixed before any Gate D diagnostic was viewed, but not before all descriptive daily information was seen. They did not contain daily top-account shares or effective account counts.
- **Rationale for the thresholds (as chosen, not validated):**
  - The rule targets only gross breaks of the round-2 March 31 kind: a near-halving or doubling of the population or volume, a large half-window population ratio, a sustained hourly step, a shift in top-account share of a quarter of all demand, multi-point missingness jumps, or collection gaps.
  - The bounds are round numbers, set wide enough not to flag ordinary weekday/weekend variation.
  - They were not calibrated against round 1 or round 2, and no false-positive or false-negative rates are known.
- **Why the two observed changes did not trigger it:**
  - **R3, Jun 30:**
    - The largest account (`u3_0017035`, the top account every day) falls from 0.110 (Jun 29) to 0.085 (Jun 30), then stays at 0.085–0.089. The mean is 0.104 over the first 9 days and 0.087 over the last 5 (×0.84).
    - The largest single-day change is 0.025, a tenth of the 0.25 limit.
    - Daily input effective accounts rise from a mean of 74.6 to 110.2 (×1.48); offered-request effective accounts rise from 23.2 to 38.0 (×1.64).
    - Distinct accounts (×1.02) and input volume (×0.97) are flat, so neither ratio test moves.
  - **R4, Sep 27:**
    - `u4_0011476` (the top account every day) rises from 0.036–0.044 to 0.053–0.062: a mean of 0.039 before and 0.057 after (×1.45).
    - The largest single-day step is 0.013 (0.0444 → 0.0576).
    - Daily input effective accounts fall from a mean of 519 to 272 (×0.52); the one-day fall is 426 → 266. Offered-request effective accounts fall from 223 to 90.
    - With small shares, effective accounts are very sensitive to the top share: 1/top1² alone caps the week-2 values at about 260–360, close to the observed 228–311. So a 2-point change in one account's share halves the effective count without any population or volume change (accounts ×1.00, input ×1.02).
- **Known false-negative behavior:** the rule uses absolute share changes (insensitive when shares are small) and no effective-account or HHI test. It tests consecutive days only, so it cannot detect a gradual drift or a moderate level shift in composition. Accordingly, not triggering the rule does **not** establish stationarity; it only rules out the gross breaks the rule was written for.
- **Known false-positive behavior:** wide-band ratio tests are robust to weekday cycles, but a holiday-like one-day dip, or a short outage over 60 minutes, would flag a window as material without implying a regime change.
- **Do the approved counterfactuals suffice without a new regime-preserving experiment?**
  - **R4:** the change falls exactly on the first day of week 2 (day 8). The existing `within_week` rotation keeps every account-minute inside its own week, so it already preserves that composition boundary; it is equivalent to a two-regime rotation split at the week boundary, without a fixed transition day.
    - Its input p99 reduction is 3.01% versus 5.89% for whole-day rotation (paired within-week − whole-day = +2.880% of real, MCSE 0.047%, all 100 draws positive; output +2.642%, MCSE 0.043%).
    - So roughly half of R4's whole-day contrast is sensitive to mixing the two compositions. This is reported rather than corrected.
  - **R3:** the shift is mid-week 2 (day 10). Within-week − whole-day is −0.180% of real (MCSE 0.046%), so whole-day and within-week rotation agree, and the composition change does not visibly drive the contrast.
  - **Conclusion:** no material unresolved concern requires a new experiment. The R4 sensitivity is already measured by an approved counterfactual.
  - **Optional, not executed, needs separate approval:** a regime-preserving rotation for R3 with a boundary at normalized Jun 30 00:00. It would be data-derived, like the round-2 boundary; it is low priority and not recommended now.

### 3. Analysis validation (B3d requirements)

- **New synthetic tests** (`tests/test_empirical_synthesis.py`, 10 tests, hand-checkable). They cover:
  - the exact p99 index (19,959 of 20,160; 9,980; 59,876), inclusion of zero minutes, maxima, and the busiest-1% ranking with ties;
  - real − mean, reduction (% of real), excess (% over randomized), and their different denominators;
  - negative, zero, near-zero and zero-scale contrasts;
  - means, midpoint medians, sample SDs, order-statistic P5/P95, and MCSE (also as % of real);
  - fraction of draws at or above real (ties count);
  - matched paired contrasts with draw-identity alignment (rejecting misaligned or duplicate identities), percentage-point versus relative changes, and Δ-reduction versus Δ-excess;
  - attenuation (absolute, pp and relative, including negative attenuation);
  - the unchanged convergence criterion, its recommendations and its zero-scale states;
  - outcome-class and label uniqueness; rule margins and drift summaries; busiest-minute missingness and overlaps.
  - Existing tests already covered the order statistics (`test_rotation_analysis.py`), convergence (`test_expanded_rotation.py`) and validator checks (`test_b3_validation.py`).
- **Reproducibility of the existing analysis outputs:**
  - 2,608 summary values (real, mean, SD, MCSE, P5, P95, reduction, excess, draws ≥ real) were recomputed independently for every full-window outcome in round 1 (200 draws), round-2 W1–W3, the 42-day window, R3 and R4. The largest relative difference from the saved `summary_by_experiment.csv` files is 2.7e-16.
  - 726 paired values match to within 2.5e-16.
  - The unchanged convergence criterion, re-applied to all 452 monitored outcomes and contrasts, reproduces every saved status, with identical MCSEs.
  - A complete rebuild produced byte-identical tables.
- **No analysis bug was found in the existing analyses.**
  - One defect in the new workload code was found and fixed before any result was reported. The weekly-account query used DuckDB `/` (floating point), and its cast to `BIGINT` rounded rather than floored, producing a spurious third week. It now uses integer `//`.
  - The corrected weekly counts equal the independently computed Gate D half-window counts (R3 14,261/14,730; R4 13,664/13,436).
  - Existing code contains no equivalent pattern.
- **Full regression suite:** 224 passed (214 earlier + 10 new).

### 4–5. Definitive six-window p99 comparison (exact values; both conventions labelled)

The two conventions are:

- **reduction** = (real − mean randomized) / real, the primary presentation;
- **excess** = (real − mean randomized) / mean randomized, kept for round-1 continuity.

Differences between conventions or counterfactuals are given in percentage points (pp). p99 = x_(19959) of 20,160 minutes, zero minutes included. Draws: R1 200; every other window 100. Units are tokens or requests per normalized minute. MCSE, SD, P5–P95 and the absolute differences for every scenario and measure are in tables A–E of `result_tables.md` (`outcomes_all.csv`).

**Input-token p99**

| Window | Real | Whole-day mean (MCSE) | Reduction % | Excess % | Top-10 fixed red. % | Random-minute red. % | Within-week red. % | Draws ≥ real (whole-day) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R1 | 50,806,817 | 40,789,887 (9,494) | 19.716 | 24.557 | 19.449 | 23.404 | 11.506 | 0/200 |
| R2 W1 | 63,315,683 | 58,465,294 (44,422) | 7.661 | 8.296 | 8.148 | 8.469 | 7.944 | 0/100 |
| R2 W2 | 34,498,527 | 35,261,959 (40,968) | −2.213 | −2.165 | −0.590 | −1.502 | 0.284 | 97/100 |
| R2 W3 | 29,303,717 | 29,786,363 (43,522) | −1.647 | −1.620 | 0.674 | −0.581 | −0.896 | 86/100 |
| R3 | 15,939,230 | 15,399,288 (5,893) | 3.388 | 3.506 | 3.183 | 10.701 | 3.567 | 0/100 |
| R4 | 10,057,404 | 9,464,844 (3,436) | 5.892 | 6.261 | 5.672 | 14.237 | 3.012 | 0/100 |

**Output-token p99**

| Window | Real | Whole-day mean (MCSE) | Reduction % | Excess % | Top-10 fixed red. % | Random-minute red. % | Within-week red. % | Draws ≥ real (whole-day) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R1 | 2,859,731 | 2,270,295 (3,250) | 20.612 | 25.963 | 20.613 | 21.203 | 8.364 | 0/200 |
| R2 W1 | 2,118,478 | 2,044,631 (892) | 3.486 | 3.612 | 3.491 | 3.365 | 9.020 | 0/100 |
| R2 W2 | 1,217,415 | 1,266,321 (2,381) | −4.017 | −3.862 | −0.558 | −3.699 | −1.336 | 100/100 |
| R2 W3 | 1,450,041 | 1,494,218 (3,736) | −3.047 | −2.957 | −1.312 | −2.961 | −1.669 | 92/100 |
| R3 | 527,251 | 519,417 (290) | 1.486 | 1.508 | 1.066 | 6.344 | 1.559 | 0/100 |
| R4 | 314,152 | 296,673 (115) | 5.564 | 5.892 | 5.438 | 11.277 | 2.922 | 0/100 |

**Request counts, whole-day p99 reduction %** (included / offered / missing-token; offered and missing-token are unavailable for round 1):

| Window | Included | Offered | Missing-token |
|---|---:|---:|---:|
| R1 | 22.12 | — | — |
| R2 W1 | 30.22 | 52.98 | 70.30 |
| R2 W2 | −3.85 | −3.90 | 7.16 |
| R2 W3 | −0.45 | 1.89 | 23.41 |
| R3 | 0.58 | 1.87 | 35.05 |
| R4 | 6.44 | 6.46 | 27.06 |

Maxima are reported separately (table F, with MCSE as % of real). Paired contrasts are in table G.

### 6. Account diversity (descriptive; accounts are not customers and effective accounts are not independent demand sources)

| Window | Offered accounts | Eff. offered / included req. / input / output | Top-1 / top-10 input share | Daily active accounts | Active all 14 days (their input share) | Daily input CV | Week-2/week-1 input | Whole-day input / output p99 reduction % |
|---|---:|---|---|---|---|---:|---:|---|
| R1 | 64,007 | 112.6 / 114.6 / 65.2 / 121.5 | 0.123 / 0.158 | 29,655–42,019 | 13,810 (0.591) | 0.153 | 1.247 | 19.72 / 20.61 |
| R2 W1 | 130,118 | 31.2 / 28.7 / 27.6 / 24.1 | 0.190 / 0.197 | 5,915–94,425 | 2,326 (0.249) | 0.305 | 0.662 | 7.66 / 3.49 |
| R2 W2 | 11,470 | 2.2 / 2.2 / 2.2 / 2.1 | 0.674 / 0.716 | 7,224–8,892 | 4,150 (0.864) | 0.101 | 0.855 | −2.21 / −4.02 |
| R2 W3 | 12,295 | 2.8 / 2.8 / 2.9 / 2.9 | 0.590 / 0.651 | 8,911–9,232 | 4,808 (0.879) | 0.041 | 1.053 | −1.65 / −3.05 |
| R3 | 15,808 | 27.3 / 30.3 / 86.2 / 49.5 | 0.098 / 0.172 | 10,855–11,463 | 5,796 (0.742) | 0.044 | 0.984 | 3.39 / 1.49 |
| R4 | 14,939 | 134.6 / 133.7 / 386.2 / 252.3 | 0.048 / 0.069 | 9,815–10,409 | 5,010 (0.694) | 0.054 | 1.023 | 5.89 / 5.56 |

Eligible (primary-included) accounts, mean hourly active accounts, top-10 offered shares and weekly series are in table H and `workload_profiles.json`. Figure: `figure_diversity_vs_whole_day_contrast.png` (log-scale effective accounts against whole-day input and output p99 reduction, with ±1.96 MCSE bars; no fitted line).

**Interpretation (descriptive):**

- The two highly concentrated windows (round-2 W2 and W3, about 2–3 effective accounts) have small negative whole-day contrasts.
- Positive contrasts recur in R3 and R4.
- R3 has more effective input-token accounts than R1 (86 vs 65) but a much smaller contrast (3.4% vs 19.7%). R4 is about 6× more diversified than R1 by input tokens (386) but has about 30% of R1's contrast (5.9%).
- **Account diversity alone is insufficient to explain the magnitude.** Across the six windows, the ordering by effective accounts does not match the ordering by contrast, beyond the two concentrated windows having the lowest contrasts.
- Other differences co-vary and are not separable here: demand level and growth, week-to-week trend (R1 +24.7% input from week 1 to week 2; round-2 W1 −33.8%), day-to-day variability (round-2 W1 CV 0.31, R1 0.15, others 0.04–0.10), missingness, model and service, and observation period. Six observational windows are not a representative sample. No regression is fitted and no causal effect is computed.

### 7. Counterfactual comparison (matched per-draw contrasts; % of real p99; Δ reduction in pp; MCSE in parentheses)

| Window | Top-10 fixed − whole-day | Random-minute − whole-day | Within-week − whole-day |
|---|---|---|---|
| R1 (200) | input −0.27 pp (0.025); output 0.00 (0.025) | input +3.69 pp (0.015); output +0.59 (0.051) | input −8.21 pp (0.026); output −12.25 (0.130) |
| R2 W1 | +0.49 (0.088); +0.01 (0.051) | +0.81 (0.049); −0.12 (0.030) | +0.28 (0.068); +5.53 (0.045) |
| R2 W2 | +1.62 (0.120); +3.46 (0.202) | +0.71 (0.076); +0.32 (0.112) | +2.50 (0.122); +2.68 (0.210) |
| R2 W3 | +2.32 (0.156); +1.73 (0.254) | +1.07 (0.093); +0.09 (0.292) | +0.75 (0.213); +1.38 (0.385) |
| R3 | −0.20 (0.039); −0.42 (0.071) | +7.31 (0.046); +4.86 (0.081) | +0.18 (0.046); +0.07 (0.064) |
| R4 | −0.22 (0.035); −0.13 (0.045) | +8.35 (0.037); +5.71 (0.050) | −2.88 (0.047); −2.64 (0.043) |

Positive Δ means a larger reduction than whole-day rotation. Absolute demand-unit differences, Δ excess, sign counts, P5–P95 and the pairing types are in table G. Pairing types: top-10 fixed is matched; random-minute is coupled (the same whole-day offset plus a within-day term); within-week is index-paired (independent offset streams).

**What each counterfactual preserves:**

| Counterfactual | Preserves | Disrupts |
|---|---|---|
| Whole-day | Each account's within-day minute order and its time-of-day profile | Cross-account alignment across days, longer-term trends (each account's series is circularly shifted over the whole window) |
| Top-10 fixed | As whole-day, plus the ten largest accounts' real timing | As whole-day, for the other accounts only |
| Random-minute | Little of each account's minute-level structure | Within-day serial structure and the common time-of-day profile (shifts by arbitrary minutes) |
| Within-week | Each account's demand inside its own week, so week-level levels and composition changes | Alignment only within each week |

**Observations:**

- Random-minute rotation gives a much larger reduction than whole-day rotation in R1 (+3.7 pp), R3 (+7.3 pp) and R4 (+8.3 pp), but not in round 2 (+0.7 to +1.1 pp). This is consistent with a common within-day (time-of-day) profile contributing to the real p99 in rounds 1, 3 and 4. It is not an identified additive decomposition, and random-minute rotation is not a feasible real-world smoothing or an attainable saving.
- Within-week rotation removes 8.2 pp of R1's whole-day input reduction: R1 input grows 24.7% from week 1 to week 2. It also removes 2.9 pp in R4 (the week-aligned composition shift). It changes little in R3 or round-2 W1.
- Top-10 fixed differences are small everywhere (−0.27 to +2.32 pp). This shows only that holding those accounts' timing fixed changes the contrast little. It does not show that large accounts are unimportant: their volumes are present in every counterfactual and set the level on which other accounts' timing acts.

Figure: `figure_counterfactual_comparison.png`.

### 8. Round-2 nonstationarity (42-day window, 100 draws; `round2_attenuation.csv`)

| 42-day input p99 (real 62,205,253) | Mean randomized | Excess % | Reduction % | Δ mean vs unrestricted | Excess attenuation (pp; relative) | Reduction attenuation (pp) |
|---|---:|---:|---:|---:|---|---:|
| Unrestricted whole-day | 43,947,275 | 41.545 | 29.351 | — | — | — |
| Regime-preserving whole-day | 55,654,397 | 11.771 | 10.531 | +11,707,123 | 29.77 pp; 71.7% | 18.82 |
| Within-week | 57,003,201 | 9.126 | 8.363 | +13,055,926 | 32.42 pp; 78.0% | 20.99 |

- **Output p99** (real 2,082,834): the excess goes 30.43% → 11.68% (regime) → 9.80% (within-week), a relative attenuation of 61.6% and 67.8%. **Included requests:** 85.3% → 34.6% → 24.5%. **Offered requests:** 143.0% → 42.6% → 38.7%.
- **Matched per-draw contrasts** (index-paired):
  - regime − unrestricted: input +18.82% of real (MCSE 0.099%, 100/0 draws); output +12.87% (0.204%);
  - within-week − unrestricted: input +20.99% (0.098%); output +14.40% (0.204%);
  - within-week − regime: input +2.17% (0.014%); output +1.53% (0.021%).
- **Why the result is sensitive:** unrestricted rotation over 42 days moves account-days between the high-demand early weeks (real weekly input 543 and 360 billion tokens) and the later weeks (247–304 billion). It therefore lowers the randomized p99 by mixing regimes, not only by breaking coincident bursts.
- **The round-2 W1 counter-example is retained:** regime-preserving rotation gives a **larger** contrast than unrestricted rotation (input excess 11.37% vs 8.30%, −3.07 pp attenuation; output 12.07% vs 3.61%; paired regime − whole-day −2.55% of real, 0/100 draws positive). Constraining the randomization does not necessarily shrink the contrast.
- These attenuations are not a causal decomposition. The regime boundary (Mar 31 12:00) and the fixed transition day are data-derived; no other boundary variant was run.

Figure: `figure_round2_nonstationarity.png`.

### 9. Missing-token measurement (account-minute derivatives; table I; `figure_missingness.png`)

| Window | Jointly missing (% of offered) | In busiest 1% offered minutes / outside | In busiest 1% primary-input minutes / outside | Busiest-set overlap, offered ∩ input (of 202) | TTFT missing given tokens recorded | Completion time missing, all offered |
|---|---|---|---|---:|---:|---:|
| R1 | 4.46% | 36.9% / 3.9% | 2.6% / 4.5% | 46 | n/a | n/a |
| R2 W1 | 14.77% | 77.1% / 12.2% | 6.8% / 14.9% | 0 | 11.71% | 7.10% |
| R2 W2 | 5.74% | 46.7% / 5.0% | 5.6% / 5.7% | 12 | 2.81% | 4.66% |
| R2 W3 | 4.91% | 18.1% / 4.7% | 4.7% / 4.9% | 22 | 4.37% | 4.13% |
| R3 | 4.38% | 18.5% / 4.2% | 3.9% / 4.4% | 70 | 9.80% | 2.48% |
| R4 | 0.62% | 2.9% / 0.6% | 0.3% / 0.6% | 55 | 12.19% | 0.00% |
| R2 42-day | 9.95% | 71.0% / 7.0% (of 605) | 7.1% / 10.0% | 0 (of 605) | 7.33% | 5.72% |

- **Separate missingness:** input-only and output-only missing are zero in every window; missingness is always joint.
- **Busiest minutes:** missingness rises sharply in the busiest offered-request minutes in every window, but not in the busiest recorded-token minutes, where it is at or below the outside rate.
- **Concentration in accounts:**
  - R3: the top account holds 41.7% of missing requests and the top 10 hold 48.7% (20 accounts hold half).
  - R4: 50.8% / 69.1% (one account holds half).
  - Round-2 42-day: 27.5% / 31.5% (4,837 accounts hold half).
  - Round-1 account concentration of missingness is not in the existing machine-readable outputs.
- **TTFT and completion time (request-level, existing Gate D diagnostics):**
  - In R3 and R4, TTFT is always null for non-streaming `chat`/`completion`. For streaming functions, TTFT is null exactly when the tokens are missing. TTFT missingness among recorded-token requests (9.8% and 12.2%) is therefore the non-streaming share.
  - R3 completion time is missing for 56.6% of token-missing requests and 0% of token-recorded ones; R4 has none missing.
  - For round 2, only the overall and recorded-token TTFT rates and the overall completion-time rate are derivable from the existing derivatives. The completion-time split by token availability and a streaming split are not available in existing machine-readable round-2 outputs.
  - Round 1 has no TTFT or completion-time minute fields; these gaps are not filled.
- **Interpretation limits:** missing-token requests are not assumed rate-limited or zero-work; nothing is imputed. Offered-request and missing-token contrasts are invocation-count alignments, not GPU-capacity premiums.

### 10. Token-treatment sensitivity (primary 131072; sensitivity 163840; no output cap)

- **Real input p99 increase at 163840:** R1 0.20%, round-2 W1 0.52%, W2 0.16%, W3 2.19%, R3 0.195%, R4 0.057%.
- **Real input max increase:** R1 0.21%, W1 0.72%, W2 0.39%, W3 7.47%, R3 1.76%, R4 0.00%.
- **Output p99 increase:** ≤ 0.064% everywhere (R4 0.062%).
- **Matched whole-day cap − primary contrast** (all draws positive): input p99 +0.235% of real (R3), +0.282% (R4), +0.277–1.543% (round-2 windows). So the reduction changes by −0.23 pp (R3 3.39 → 3.34; R4 5.89 → 5.66). The round-2 W3 excess moves from −1.62% to −0.97%.
- The 163840 sensitivity does not change any alignment conclusion. Round 1 has no matched cap draws, so its sensitivity concerns real levels only.
- **Earlier extreme-value findings stand:**
  - R4's 1,595,801-token input request is excluded under both caps, and its 65,536-token output request is included under both.
  - Removing the five largest included requests leaves R3/R4 p99 and maxima essentially unchanged.
  - Historical context-length enforcement, especially for R4, remains unknown.

### 11. Consolidated Monte Carlo convergence (unchanged prospective criterion; no draws added; `convergence_consolidated.csv`)

| Window (draws) | Input p99 | Output p99 | Included p99 | Offered p99 | Paired p99 contrasts | Max outcomes | Paired max contrasts | Largest p99-class MCSE, % of real | Recommended total draws |
|---|---|---|---|---|---|---|---|---:|---:|
| R2 W1 (100) | 6/6 | 6/6 | 6/6 | 5/5 | 19/19 | 20/23 | 15/19 | 0.088 | 400 |
| R2 W2 (100) | 5/5 | 5/5 | 4/5 | 2/4 | 10/15 | 9/19 | 5/15 | 0.276 | 425 |
| R2 W3 (100) | 5/5 | 1/5 | 2/5 | 4/4 | 8/15 | 8/19 | 4/15 | 0.385 | 600 |
| R2 42-day (100) | 7/7 | 4/7 | 7/7 | 5/5 | 18/22 | 15/26 | 10/22 | 0.302 | 1,900 |
| R3 (100) | 5/5 | 5/5 | 5/5 | 4/4 | 15/15 | 4/19 | 4/15 | 0.128 | 800 |
| R4 (100) | 5/5 | 5/5 | 5/5 | 4/4 | 15/15 | 5/19 | 4/15 | 0.056 | 650 |

Cells are outcomes meeting the criterion out of those monitored. Every stability check passes; every failure is a precision failure (MCSE₁₀₀ > 0.2% of real).

- **Gate D claim verified:** every R3 and R4 p99 outcome and paired p99 contrast meets the criterion; only maxima fail.
- **Round-2 p99 precision status, resolved explicitly (not met):**
  - W2: offered-request p99 for whole-day (MCSE 0.247% of real) and random-minute (0.233%); random-minute included p99 (0.201%); and the paired top-10 output-p99, within-week output, request and offered contrasts (0.20–0.28%).
  - W3: output p99 for whole-day, random-minute, within-week and cap (0.26–0.29%); included p99 for whole-day, random-minute and cap (0.200–0.212%); and seven paired p99 contrasts, the largest being within-week − whole-day output at 0.385%.
  - 42-day: output p99 for whole-day, dominant-fixed and cap (0.20–0.24%), and four paired output/request contrasts (up to 0.302%, dominant-fixed − whole-day output).
  - W1: all p99 classes met.
  - Input-token p99 meets the criterion in every window.
- **Missing-token p99** is not a monitored gating outcome. Its whole-day MCSE is descriptive only: 0.074% of real (R3), 0.591% (R4), 0.012% (W1), 0.298% (W2), 0.243% (W3), 0.020% (42-day).
- **Round 1** was judged by its own documented rule. Its 200-draw MCSEs (input p99 0.019% of real; output 0.114%) are shown descriptively, and the B3 criterion is not applied retrospectively.
- **Not all experiments have converged.** All extensions remain deferred: W1 400, W2 425, W3 600, 42-day 1,900, R3 800, R4 650.
- Marginal p99 convergence does not establish convergence of a future joint serving-capacity statistic. The capacity stage must assess Monte Carlo precision for its own outcomes from the saved joint vectors.

### 12. Execution transparency (Gate D and this stage)

- **Gate D artifacts:**
  - Provenance: `provenance.json` `1d273bdb…`.
  - Conservation: exact (R3 24 checks, R4 25).
  - Filtering: 14–22 s per block; peak RSS 2.43/2.30 GB.
  - Randomization: 2.80/2.13 s per draw; ru_maxrss 0.85/0.78 GB.
  - Run identities `387e9f9e…` / `b66b79b7…`.
  - Independent validation: 23/23 checks for each run, with draws 0 and 99 recomputed from scratch and byte-identical.
- **Transient test failure during Gate D:**
  - During the Gate D full-suite run at 18:09Z, concurrent with the R3/R4 randomization, `tests/test_checkpointed_rotation.py::test_hard_per_draw_watchdog_exits_stuck_draw_and_dumps_tracebacks` failed with a `subprocess.TimeoutExpired` (213 passed, 1 failed, 133.9 s).
  - It passed when rerun alone, and the subsequent full suite passed 214/214.
  - The cause is not independently established. Concurrent CPU load is a plausible but unverified explanation.
  - This stage's full suite passed 224/224 in 15.2 s with no concurrent computation.
- **B3c disclosures retained:** the resumed W1 driver overwrote the first invocation's `batch_1..4.log` and `telemetry_batch_1..4.csv`, so W1 attempt-level telemetry is incomplete. `events.jsonl` and the per-draw diagnostics remain authoritative. The missing telemetry is not reconstructed.
- **This stage's resources:** the final workload-profile run (DuckDB, 4 threads, 2 GB) took about 10 s by file timestamps; the build takes about 2 s. Peak memory was not separately sampled.

### 13. Consolidated questions for William Nixon (not contacted; no message drafted)

**Answered (his December 4, 2026 reply, as received):**

1. Abnormally large inputs may be excluded; no threshold was given.
2. The trace includes requests that failed due to rate limiting, and requests with missing token fields may be filtered.
3. No cached-prefix token measurement exists for the earlier periods; TTFT-based estimation was suggested as an idea, not a validated method.

**Unresolved:**

1. The timestamp-normalization procedure and the calendar offset of normalized 1970-01-01.
2. Whether the normalized 1970-03-31 11:29 account-population change for the DeepSeek-V3-0324 chute reflects a collection, routing, access-policy or service change. The free-access explanation is unverified.
3. Whether every missing-token request is a rate-limit failure, whether such requests consumed GPU work, and why the missing rate concentrates in the busiest offered minutes and in a few accounts.
4. TTFT and completion-time semantics: TTFT is always null for non-streaming functions, and completion time is missing for 56.6% of token-missing R3 requests but for none in R4.
5. Historical context-length (`max_model_len`) enforcement for both chutes, and whether `it` is measured before or after truncation.
6. The reliability of extreme recorded inputs (e.g. R4 1,595,801 tokens) and outputs (above 1M with second-scale durations in round 2).
7. Whether any cached-token measurement exists for later rounds.
8. The historical identity and configuration of the round-4 TEE chute `0df3133d-…`: model revision, FP8, TEE/attestation, GPU, engine. Current evidence (exact chute-ID page; Language Model; chat completions) supports text-generation eligibility only and is recorded as reported.
9. Whether within-day zero-request runs (e.g. round-2 W3) are collection gaps.

### 14. Capacity-modeling handoff (recommendation only; no capacity, GPU, cost or power calculation done)

**Saved joint minute-level vectors** (`vector_inventory.json`; every vector file checked against its `COMPLETE.json` SHA-256: 0 mismatches over 800 draw files; *corrected in the Step 9B audit, originally stated as 1,000: the inventory's `complete_records_checked` values are R1 200 and 100 each for R2 42 d, W1, W2, W3, R3, R4*):

| Window | Run directory | Draws | Experiments in every draw (full-window grid) | Extra periods | Real vectors | Offered / missing columns |
|---|---|---:|---|---|---|---|
| R1 | `outputs/step_3_runs/full_100_seed42_20261206` | 200 | whole_day, top10_fixed, random_minute, within_week | within-week halves | `analysis_200_draws/real_minute_vectors.parquet` (real only) | no |
| R2 W1 | `outputs/step_5_round2_b3/w1_research_20261206` | 100 | + regime_whole_day, whole_day_cap163840 | weeks | `real_vectors.parquet` (real, real_cap163840) | yes |
| R2 W2 / W3 | `…/w2_research_20261206`, `…/w3_research_20261206` | 100 | four counterfactuals + whole_day_cap163840 | weeks | as above | yes |
| R2 42-day | `…/full_42d_research_20261206` | 100 | whole_day, within_week, regime_whole_day, dominant_fixed (×2), both caps | weeks 1–6 | as above | yes |
| R3 / R4 | `outputs/step_6_gate_d/randomization/r3_seed5301`, `r4_seed5401` | 100 | four counterfactuals + whole_day_cap163840 | within-week halves | as above | yes |

- **Schema:** `draws/draw_<6-digit index>/vectors.parquet` holds `experiment, draw_index, period, minute_start, request_count, it_tokens_sum, ot_tokens_sum`, plus `offered_request_count` and `missing_token_request_count` from round 2 onward.
- **Grid:** one row per normalized minute, a complete grid with zero minutes included (20,160 or 60,480 rows per experiment). Draw identities run 0–199 (R1) or 0–99. Within a draw, all experiments share the draw index; pairing types are as in §7.
- **Units:** included requests and included input/output tokens (primary cap) per arrival minute, attributed by `started_at`.
- **Support for joint serving-capacity calculation:** the vectors support a joint prefill/decode calculation without further randomization, because input and output are in the same row for the same minute and draw.
- **Why marginal p99s cannot be combined:** input and output p99 minutes generally differ (R3's busiest input and output minute sets overlap in only 94 of 202 minutes). Converting each marginal p99 to GPUs and adding them double-counts or misses joint peaks. A capacity statistic must be computed per minute from the joint (input, output) vector, then summarized, for real and for each draw.
- **Recommended carry-forward:** all six 14-day windows, with round-2 42-day as a nonstationarity sensitivity. For initial implementation validation, R1 (largest contrast, 200 draws) and R4 (most diversified, different service) bracket the heterogeneity. Round-2 W2 should be added early, as a concentrated window with a negative contrast. No window or counterfactual should be selected as the headline.
- **Requirements for the next stage (none selected here):**
  - sustainable prefill and decode throughput per replica, and their joint interaction;
  - latency and SLO targets;
  - GPU hardware;
  - replica configuration (TEE and non-TEE are not assumed identical);
  - unknown cached-token fractions;
  - arrival-minute attribution limits (requests longer than a minute);
  - the capacity-exceedance criterion (p99 of minutes, consistent with x_(ceil(0.99n)));
  - effective utilization;
  - the Monte Carlo precision of derived fleet-size outcomes.
  - Offered and missing-token demand stay separate from recorded-token demand; neither equals GPU execution demand.

### 15. Research interpretation (descriptive; not a universal GPU-capacity premium)

1. **Round 1 is substantial but not representative.** Its whole-day alignment contrast is 19.7% of real input p99 and 20.6% of output p99. It does not recur at that magnitude in any later window. Within-week rotation in round 1 already reduces it to 11.5%, alongside 24.7% week-over-week input growth.
2. **Positive contrasts recur later, smaller.** R3: 3.4% input, 1.5% output. R4: 5.9% input, 5.6% output. Round-2 W1: 7.7% input, 3.5% output.
3. **Round-2 W2 and W3 are small or negative:** −2.2% / −1.6% input, −4.0% / −3.0% output, with most draws at or above real.
4. **The 42-day contrast depends on nonstationarity handling.** Its 41.6% unrestricted input excess falls to 11.8% (regime-preserving) and 9.1% (within-week). In W1, regime-preserving rotation is larger than unrestricted rotation, so neither counterfactual is a bound.
5. **Account diversity alone is insufficient** to explain the magnitude of the alignment contrast (§6).
6. **Within-day structure may matter.** Random-minute rotation exceeds whole-day rotation by 3.7–8.3 pp in rounds 1, 3 and 4, but only 0.7–1.1 pp in round 2. This is consistent with a common time-of-day profile mattering in some workloads; it is not a demonstrated mechanism.
7. **Recorded tokens are an incomplete proxy.** Missing-token requests concentrate in the busiest offered minutes and in few accounts. Their compute is unknown, and cached tokens are unmeasured.

**Remaining scientific uncertainties:**

- date mapping and population-change causes;
- missing-token semantics and work;
- context enforcement and extreme values;
- round-4 service configuration;
- whether account identifiers map to independent demand sources;
- maxima precision (deferred draws);
- the joint capacity statistic not yet computed.

**Stop:** capacity modeling has not begun and awaits explicit approval.

## Step 8: mechanisms behind cross-window alignment heterogeneity — prospective diagnostic definitions (December 6, 2026; written and committed before any Step 8 result was computed)

**Status.** This is an exploratory, descriptive investigation, not a confirmatory test. The definitions below are fixed before any Step 8 output exists. If a definition changes after results are seen, the change will be reported as such, and the original will be reported too.

**Data.**
- Existing primary-cap (131072) account-minute derivatives only:
  - R1: `outputs/step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet` (`it_tokens_sum`, `ot_tokens_sum`);
  - round-2 W1–W3: B2 `combined_account_minute.parquet` blocks b1–b6 (`c131_it_tokens`, `c131_ot_tokens`);
  - R3 and R4: Gate D filtering blocks.
- Saved randomized aggregate minute vectors (no account-level randomized data exist).
- Existing Step 7 outputs.
- No request-level source, filtering, randomization or remote access.
- Account identifiers are used only inside their own window. Statistics of account *populations* are compared across rounds; accounts are never matched.

**Periods.** Each 14-day window (n = 20,160 minutes, D = 14 days), and separately its week 1 (days 0–6) and week 2 (days 7–13) (n = 10,080, D = 7). Minute index m, day d = ⌊m/1440⌋, hour of day h = ⌊(m mod 1440)/60⌋.

**Measures.**
- Primary-included input tokens x_{a,m} (main measure).
- Output tokens for the peak-composition and variance-identity diagnostics.
- Zero-demand minutes are implicit zeros and are included in every unconditional statistic. Population moments divide by n.

**Account eligibility.**
- An account is *eligible* when its active-minute fraction (minutes with x > 0, divided by n) is at least f.
- Primary f = 1%; reported sensitivities f = 0.5% and 5%.
- The share of total demand held by eligible accounts is reported for each f. All accounts enter the aggregate series and the variance identities. Eligibility restricts only per-account burstiness, burst and time-of-day statistics.

**Account-level statistics** (unconditional, zeros included, unless stated):
- μ_a = Σx/n; σ_a (population); CV = σ_a/μ_a;
- active fraction;
- peak-to-average ratio = max/μ_a;
- conditional (active-minute) mean and CV;
- high-demand episodes: maximal runs of consecutive minutes with x > 3μ_a, reported as episodes per day and mean duration;
- lag-L autocorrelation for L = 1 and 60: (Σ_m x_m x_{m+L}/(n − L) − μ_a²)/σ_a², with no wrap-around.
- Summaries are account-weighted (p10/p50/p90 over eligible accounts) **and** demand-weighted (weights Σx), so the numerous low-volume accounts cannot dominate.

**Time-of-day similarity** (eligible accounts; hourly bins, summed over the period's days):
- the aggregate profile and its amplitude (max/min hourly total; CV over 24 hours);
- each account's Pearson correlation between its 24-hour profile and the leave-account-out aggregate profile;
- each account's peak hour (earliest on ties), with dispersion reported as the circular resultant length and the entropy of the peak-hour distribution;
- each account's share of demand in the aggregate's top-4 hours (uniform benchmark 4/24);
- mean pairwise correlation of 24-hour profiles in two reproducible samples of up to 400 eligible accounts each: uniform (seed 8802) and demand-weighted without replacement using Efraimidis–Spirakis keys u^(1/w) (seed 8803), with `numpy.random.default_rng`. Accounts are sorted by identifier before sampling.
- All-account pairwise matrices are not built, and the account-minute data are not densified.

**Cross-account synchronization (variance identity).**
- For any decomposition X_a(m) of account series with aggregate S(m) = Σ_a X_a(m): net covariance = Var(S) − Σ_a Var(X_a), its share of Var(S), and the synchrony index ρ̄ = net covariance / ((Σ_a σ_a)² − Σ_a σ_a²). ρ̄ is the σ_aσ_b-weighted mean pairwise correlation over all account pairs (exact identity).
- It is computed for four series:
  1. **raw** minute demand;
  2. **time-of-day-adjusted residual** R = x − B, where B(d, h) = (H_a(h) − C_a(d, h)) / ((D − 1)·60) is the account's leave-one-day-out mean per minute for that hour of day. H is the account's total in hour h over all days and C its total in cell (d, h). Because B is linear in the data, the aggregate residual equals S minus the aggregate's own leave-one-day-out baseline, and Σ_m R = 0 per account;
  3. **sub-hourly residual** W = x − C(d, h)/60, which removes everything at or above the day-hour scale, including trends and daily rhythms;
  4. **daily totals** (D values per account), measuring common day-to-day co-movement, including shared growth or decline.
- All four are computed from sparse cell sums. For example, Σ_m R² = Σx² − 2Σ_cells B·C + 60·Σ_cells B², including the cells where the account is inactive but B > 0.
- **Interpretation limits:**
  - Whole-day rotation preserves each account's within-day order but breaks which days coincide. The time-of-day-adjusted covariance is therefore the descriptive analogue of what it disrupts. Random-minute rotation also disrupts the shared daily rhythm.
  - A variance decomposition is not a decomposition of p99.
  - With only 13 (or 6) other days, the leave-one-day-out baselines are noisy.

**Bursts** (defined before results; all combinations reported):
- Criteria:
  1. x > k·μ_a for k = 2, 3 and 5 (primary k = 3);
  2. x > 3 × the account's median active-minute demand (`quantile_disc` 0.5);
  3. residual burst: x − B(d, h) > 3·σ_R,a.
- Each criterion is combined with each eligibility f ∈ {0.5%, 1%, 5%}. The primary combination is criterion 1 with k = 3 and f = 1%.
- Per minute: the count of bursting eligible accounts; the burst-account share of demand (Σx over bursting accounts / S); and the demand-weighted bursting share (Σ μ_a over bursting accounts / Σ μ_a over eligible accounts).
- **Unconditional dispersion index:** Var_m(count) / Σ_a p_a(1 − p_a), where p_a is account a's burst-minute fraction. A value of 1 is the independent-accounts benchmark; values above 1 indicate co-bursting beyond independence. Common daily rhythms also raise it, which the residual criterion is meant to reduce.
- **Selection effect:** peak minutes are selected on high aggregate demand, which mechanically induces burst concurrence. Peak statistics are therefore always shown next to unconditional ones.

**Peak composition** (for input and output separately):
- Peak minutes P are the established busiest-1% set: ceil(n/100) minutes, larger first, earlier minute on ties.
- Comparison groups: all non-peak minutes, and *middle-band* minutes, whose aggregate lies between the 40th and 60th percentiles (order-statistic ranks).
- Per minute: active accounts; largest-account share; effective accounts S²/Σx²; the share from accounts outside the period's top ten (by period total of the same measure); the count and demand share of burst accounts (primary criterion, same measure).
- Top-5 and top-10 shares are computed for P and for a seeded sample of 1,000 non-peak minutes (seed 8804). Distributions (p10/p50/p90) are reported, not only means.

**Randomized artifacts.**
- The saved draws hold only aggregate minute vectors. Every rotation is circular on each account's own series (whole period, or within week), so each account's variance is unchanged. Var(S_real) − mean Var(S_rand) therefore equals the change in total net cross-account covariance. This, and the aggregate time-of-day amplitude, are the only real-versus-randomized comparisons made.
- Account-level peak composition, burst counts and correlations of randomized workloads cannot be computed from the retained artifacts and are not reconstructed.

**Weeks.** All diagnostics are repeated for week 1 and week 2. The within-week experiment's per-week real-versus-randomized outcomes are taken from the existing summaries.

**Resource plan.**
- DuckDB, 4 threads, 2 GB memory limit, spill directory capped at 30 GB, one window at a time.
- Sizes: R1 50.0M rows; round-2 W1 70.7M (1.8 GB); W2/W3/R3/R4 10.5–13.6M.
- The lag-60 self-join is the most expensive step. It will first be timed on R4 (output not inspected) and, if W1's projected cost exceeds about 20 minutes, reported before running.
- No new randomization infrastructure.

## Step 8 results: mechanisms behind cross-window alignment heterogeneity (December 6, 2026; descriptive, exploratory)

**Scope and provenance.**
- Inputs: the existing primary-cap account-minute derivatives listed in the prospective definitions above, the saved randomized aggregate minute vectors (R1 200 draws; R2 W1–W3, R3, R4 100 each), Step 7 `outcomes_all.csv`, the Gate D cross-round concentration JSON and the R1 Step 3 summary.
- Nothing else was read. No request-level source was read, and nothing was filtered, randomized, acquired or accessed remotely. Accounts were never matched across rounds, and every existing artifact is unchanged.
- Code: `src/mechanism_diagnostics.py`, `scripts/run_step_8_mechanisms.py` (`real`, `randomized`, `report`) and `tests/test_mechanism_diagnostics.py` (8 synthetic tests). The tests check every sparse SQL path against a dense brute-force reference, check whole-day rotation invariance of account variances, and check the burst-indicator identity.
- Outputs (Git-excluded): `outputs/step_8_mechanisms/real_<window>.json`, `randomized_<window>.json`, and `report/` (`mechanism_table.csv`, `weekly_mechanism_table.csv`, `burst_criterion_sensitivity.csv`, `mechanism_tables.md` and four figures).

**Resources.**
- The R4 timing run took 9 s for all three periods, input and output. The lag-60 join was not a bottleneck, so the projected W1 cost was far below the 20-minute threshold.
- The remaining five windows took 189 s in total (W1: 107 s). Peak RSS was 3.7 GB under the 2 GB DuckDB limit with 4 threads. The randomized comparison took about 8 s.

**Deviations from the prospective definitions (all disclosed; no predefined quantity was dropped or redefined):**
1. *Post hoc metrics, added after the first results were seen.* The first set of results was computed and inspected, then regenerated from the same inputs, deterministically, to add these metrics. Every predefined metric is unchanged between the two runs.
   - **Burst-indicator synchrony.** The variance identity applied to the 0/1 burst indicators: the σσ-weighted mean pairwise correlation of indicators. It is the population-size-neutral form of the predefined dispersion index, which grows roughly in proportion to the number of eligible accounts for a fixed pairwise correlation.
   - **Between-day variance share:** Var(daily total/1440) / Var(minute demand).
   - Two simple ratios of predefined quantities: the median effective accounts at peaks over non-peaks, and the median active accounts at peaks over eligible accounts.
2. *Randomized comparison periods.* The randomized comparison was restricted to the periods present in the draws: full, first_half and second_half. The R2 W1 real file also contains one-day `transition_day` and pre/post periods with no draws. Their leave-one-day-out baseline is undefined (D − 1 = 0), which produced a NaN warning in the first run.
3. *Week rows.* The definitions did not say whether weekly peak composition uses the period's own top ten, so I chose the period's own top ten.

### Six-window mechanism table (full 14-day period, primary-cap input tokens; `report/mechanism_table.csv`)

| | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| Whole-day input-p99 reduction % (Step 7) | 19.72 | 7.66 | −2.21 | −1.65 | 3.39 | 5.89 |
| Random-minute reduction % (Step 7) | 23.40 | 8.47 | −1.50 | −0.58 | 10.70 | 14.24 |
| Within-week reduction % (Step 7) | 11.51 | 7.94 | 0.28 | −0.90 | 3.57 | 3.01 |
| Effective input accounts (period, Gate D) | 65.2 | 27.6 | 2.2 | 2.9 | 86.2 | 386.2 |
| Eligible accounts f ≥ 1 % (demand share) | 41,303 (0.983) | 86,464 (0.968) | 9,098 (0.996) | 9,576 (0.995) | 11,253 (0.984) | 9,701 (0.975) |
| **Peak composition** (median minute; peak / non-peak) | | | | | | |
| Active accounts | 3,152 / 2,487 | 5,040 / 3,859 | 621 / 580 | 664 / 606 | 872 / 656 | 643 / 523 |
| Peak active per eligible account (post hoc) | 0.076 | 0.058 | 0.068 | 0.069 | 0.078 | 0.066 |
| Effective accounts per minute | 80.0 / 62.7 | 98.0 / 67.8 | 2.0 / 2.2 | 4.2 / 2.8 | 83.4 / 68.5 | 156.5 / 161.8 |
| Top-1 share | 0.109 / 0.123 | 0.099 / 0.120 | 0.714 / 0.672 | 0.471 / 0.600 | 0.094 / 0.099 | 0.054 / 0.046 |
| Top-10 share (peak / 1,000 sampled non-peak) | 0.148 / 0.170 | 0.117 / 0.143 | 0.767 / 0.734 | 0.684 / 0.676 | 0.197 / 0.227 | 0.155 / 0.162 |
| Share outside period top 10 (peak mean / all-minute mean) | 0.869 / 0.840 | 0.882 / 0.724 | 0.249 / 0.288 | 0.346 / 0.349 | 0.840 / 0.828 | 0.916 / 0.931 |
| Burst-account demand share, primary criterion (peak / all) | 0.801 / 0.760 | 0.843 / 0.691 | 0.255 / 0.287 | 0.439 / 0.347 | 0.807 / 0.783 | 0.892 / 0.890 |
| **Account burstiness** (eligible; demand-weighted p50 unless noted) | | | | | | |
| CV (unconditional) — demand-weighted / account p50 | 3.46 / 5.82 | 4.47 / 6.73 | 0.21 / 5.36 | 0.13 / 5.43 | 3.53 / 5.79 | 4.03 / 5.89 |
| Conditional (active-minute) CV | 0.62 | 0.56 | 0.21 | 0.11 | 0.62 | 0.61 |
| Active fraction | 0.113 | 0.064 | 1.000 | 0.994 | 0.110 | 0.083 |
| Peak-to-average | 48.3 | 60.7 | 1.4 | 1.3 | 45.1 | 55.1 |
| ACF lag 1 / lag 60 (demand-weighted mean) | 0.46 / 0.22 | 0.48 / 0.31 | 0.80 / 0.63 | 0.76 / 0.36 | 0.50 / 0.20 | 0.40 / 0.14 |
| **Time of day** | | | | | | |
| Aggregate hourly CV (24 bins) | 0.047 | 0.033 | 0.035 | 0.029 | 0.077 | 0.093 |
| Leave-account-out profile r (demand-weighted mean) | 0.16 | −0.11 | 0.20 | 0.09 | 0.20 | 0.16 |
| Peak-hour resultant (demand-weighted) | 0.10 | 0.28 | 0.65 | 0.64 | 0.18 | 0.21 |
| Sampled mean pairwise profile r (uniform / demand-weighted) | 0.004 / 0.003 | 0.011 / 0.003 | 0.002 / 0.003 | 0.011 / 0.010 | 0.004 / 0.022 | 0.003 / 0.014 |
| **Synchronization** (σσ-weighted mean pairwise correlation ρ̄) | | | | | | |
| Raw | 0.00208 | 0.00381 | −0.00125 | 0.00196 | 0.00067 | 0.00090 |
| Time-of-day adjusted | 0.00220 | 0.00431 | −0.00175 | 0.00188 | 0.00033 | 0.00058 |
| Within-hour (sub-hourly) | 0.000177 | 0.000134 | 0.000580 | 0.000967 | 0.000067 | 0.000064 |
| Daily totals | 0.0351 | 0.0720 | −0.0323 | −0.0055 | 0.0031 | 0.0041 |
| Net covariance / aggregate variance: raw, ToD-adjusted, within-hour | 0.97, 0.97, 0.77 | 0.88, 0.88, 0.79 | −0.13, −0.18, 0.21 | 0.40, 0.37, 0.41 | 0.75, 0.61, 0.26 | 0.83, 0.76, 0.27 |
| Aggregate ToD-adjusted variance / raw; within-hour / raw | 1.06; 0.075 | 1.14; 0.027 | 1.06; 0.18 | 1.04; 0.32 | 0.61; 0.21 | 0.71; 0.16 |
| Between-day variance share of raw (post hoc) | 0.70 | 0.87 | 0.50 | 0.12 | 0.14 | 0.12 |
| **Simultaneous bursts** (primary x > 3μ, f ≥ 1 %) | | | | | | |
| Dispersion index (predefined; grows with population size) | 60.4 | 1,044.7 | 7.2 | 10.1 | 8.4 | 9.9 |
| Burst-indicator ρ̄ (post hoc, size-neutral) | 0.0016 | 0.0132 | 0.0007 | 0.0010 | 0.0007 | 0.0010 |
| Mean burst count, peak / all minutes | 1.31 | 1.85 | 1.07 | 1.11 | 1.31 | 1.26 |
| **Randomized aggregate comparison** ((real − mean randomized) aggregate variance, % of real) | | | | | | |
| Whole day: raw / ToD-adjusted / within-hour / daily | 89.3 / 96.6 / 69.3 / 99.2 | 86.8 / 87.8 / 72.6 / 88.2 | −16.1 / −18.2 / 19.9 / −43.6 | 35.1 / 37.5 / 37.7 / −37.7 | 32.3 / 59.8 / 22.4 / 82.0 | 46.5 / 75.6 / 23.5 / 91.3 |
| Top-10 fixed, raw | 88.9 | 87.2 | 0.6 | 41.5 | 30.8 | 45.8 |
| Within week, raw | 49.5 | 48.9 | 12.9 | 33.7 | 30.9 | 41.2 |
| Random minute, raw | 97.0 | 87.9 | −13.0 | 41.2 | 75.3 | 83.2 |
| Aggregate hourly CV: real / whole-day mean / random-minute mean | 0.047 / 0.047 / 0.007 | 0.033 / 0.033 / 0.014 | 0.035 / 0.035 / 0.027 | 0.029 / 0.029 / 0.014 | 0.077 / 0.077 / 0.015 | 0.093 / 0.093 / 0.012 |

**Reading notes.**
- **Which rotations measure covariance change.** Whole-day, top-10-fixed and within-week rotations keep every account's raw, time-of-day-adjusted, within-hour and daily variances, so the variance changes in the randomized rows are exactly changes in net cross-account covariance (tested synthetically). Random-minute keeps only raw account variances.
- **Sanity check.** Whole-day rotation leaves the aggregate hourly profile unchanged (identical hourly CV), as it must.
- **Variance changes are not p99 changes.** R1's whole-day rotation removes 89% of aggregate raw variance but reduces p99 by 19.7%. R2 W3's rotation removes 35% of raw variance, yet its p99 *rises* (−1.65% reduction).
- **ToD-adjusted variance can exceed raw.** It is above 1× raw for R1 and round 2 because a leave-one-day-out baseline cannot follow a trend: subtracting it adds variance rather than removing it.

### Burst-criterion sensitivity (all 15 criterion × eligibility combinations, every window and period; `report/burst_criterion_sensitivity.csv`)

- **Burst-indicator ρ̄.** R1's ρ̄ exceeds both R3's and R4's under every criterion:
  - mean criteria (k = 2, 3, 5): R1 0.0014–0.0021 vs R3 0.0006–0.0012 and R4 0.0008–0.0018;
  - residual criterion: 0.0009–0.0010 vs 0.0003 and 0.0004–0.0007;
  - median criterion: 0.0004–0.0006 vs 0.0001 and 0.0002–0.0003.
  The ratio is about 1.2–3.5× for the mean and residual criteria and larger for the median criterion (imprecise at four-decimal rounding); it is smallest at f = 5%.
- **Peak concentration of bursts** (mean count at peaks / all minutes): R1 1.27–1.34 vs R3 1.27–1.33 and R4 1.25–1.30 under the mean criteria. This is not distinctive. It is higher for R1 under the median (2.2–2.3 vs 1.3 / 1.4) and residual (1.49–1.54 vs 1.32–1.37 / 1.28–1.33) criteria.
- **Burst share of peak demand:** R1 0.54–0.85 vs R3 0.54–0.84 and R4 0.58–0.94 under the mean criteria. This is not distinctive.
- **Selection effect.** Peaks are selected on aggregate demand, so burst concurrence at peaks is mechanically elevated everywhere: the peak/all ratio exceeds 1 in all 90 window-criterion cells. No criterion removes common day-level movement, which the leave-one-day-out baseline does not absorb.

### R1 versus R3/R4

- **Peak breadth is not distinctive.**
  - At peaks, R1 has more active accounts (3,152 vs 872 / 643). Per eligible account this is the same scale: 0.076 vs 0.078 / 0.066.
  - The peak/non-peak ratio of effective accounts is 1.28 vs 1.22 / 0.97.
  - The share outside the top 10 at peaks is 0.87 vs 0.84 / 0.92.
  - R1's peaks therefore do **not** show broader simultaneous participation than R3's relative to population size. R4's peaks are as diverse as its ordinary minutes.
- **Account burstiness is not distinctive.** Demand-weighted CV, conditional CV, active fraction, peak-to-average ratio, episodes per day and autocorrelation are similar across the three windows. If anything R4's accounts are burstier.
- **Daily rhythm is weaker in R1.** The aggregate hourly CV is 0.047 vs 0.077 / 0.093. Time-of-day adjustment removes 39% and 29% of R3's and R4's aggregate variance and none of R1's. Removing the shared daily rhythm halves R3's raw ρ̄ (0.00067 → 0.00033) and lowers R4's by about a third (0.00090 → 0.00058), but leaves R1's unchanged (0.00208 → 0.00220).
  - This is consistent with the larger gap between the random-minute and whole-day results in R3/R4: 7.3 and 8.3 pp, against 3.7 pp for R1. Random-minute rotation flattens the hourly profile (CV ≈ 0.01), while whole-day rotation preserves it.
  - Descriptive consistency only, not causal attribution.
- **Residual synchronization is distinctive.**
  - ToD-adjusted ρ̄ is 0.0022 vs 0.0003 / 0.0006.
  - Within-hour ρ̄ is 0.000177 vs 0.000067 / 0.000064, about 2.7×.
  - With about 4× more eligible accounts, the same small pairwise correlation becomes a much larger aggregate share. Net covariance is 77% of R1's within-hour aggregate variance against 26–27%, and whole-day rotation removes 69% of R1's within-hour aggregate variance against 22–23%.
- **Day-scale co-movement is distinctive and dominates R1's variance.**
  - The between-day share of variance is 0.70 vs 0.14 / 0.12, and daily ρ̄ is 0.035 vs 0.003 / 0.004.
  - Within-week rotation, which keeps each week's days in their week, cuts R1's raw-variance change from 89.3% to 49.5% (−40 pp). For R3 and R4 the cuts are only 1.4 and 5.3 pp. The corresponding whole-day minus within-week p99 reduction difference is +8.2 pp for R1, −0.2 pp for R3 and +2.9 pp for R4.
- **Burst co-occurrence is modestly higher in R1** under all 15 criteria (burst-indicator ρ̄ 1.2–3.5× for mean and residual criteria). It is not more concentrated at peaks under the mean criteria.

### R1 week 1 versus week 2 (`report/weekly_mechanism_table.csv`)

| | Week 1 | Week 2 |
|---|---:|---:|
| Real input p99 (Step 3) | 38,359,644 | 51,860,749 |
| Within-week input-p99 reduction % (Step 3, 200 draws) | 5.44 | 12.44 |
| Daily active offered accounts, first → last day (Step 7 profile) | 29,655 → 36,472 (+23 %) | 36,595 → 41,261 (+13 %) |
| Eligible accounts (f ≥ 1 %) | 34,341 | 41,149 |
| Peak effective accounts (median); peak / non-peak | 59.7; 1.11 | 80.4; 1.13 |
| Peak active per eligible account | 0.077 | 0.077 |
| Demand-weighted CV p50 | 3.19 | 3.24 |
| Aggregate hourly CV; leave-account-out profile r | 0.047; 0.14 | 0.051; 0.16 |
| ρ̄ raw / ToD-adjusted / within-hour / daily | 0.0011 / 0.0012 / 0.00014 / 0.018 | 0.0017 / 0.0019 / 0.00025 / 0.029 |
| Between-day variance share | 0.45 | 0.53 |
| Burst-indicator ρ̄ (primary) | 0.0012 | 0.0010 |
| Within-week (real − mean randomized) raw variance, % of real | 77.3 | 82.6 |

- **What differs.** Week 2's larger within-week reduction coincides with stronger cross-account co-movement at both the day scale and the within-hour scale.
- **What does not differ.** Peak breadth relative to population, account burstiness, the strength of the daily rhythm and burst co-occurrence are about the same in both weeks.
- **Growth in active accounts was larger in week 1.** So account-count growth alone does not account for the week difference.
- This is not a causal identification of growth effects. Two weeks give one comparison. The round-2 42-day attenuation results (Step 7 §8) remain the supporting evidence on longer-horizon nonstationarity.

### Round 2 (accounts never matched to R1/R3/R4)

- **W1 is nonstationary within the window.**
  - In week 2, ordinary minutes are dominated by one account: median non-peak top-1 share 0.68 and 2.2 effective accounts. Peak minutes remain broad: 77 effective accounts, peak/non-peak ratio 35.6.
  - Burst-indicator ρ̄ rises from 0.004 in week 1 to 0.025 in week 2.
  - The full-window W1 statistics therefore mix two regimes, consistent with the known W1 transition (Step 5).
- **W2 and W3 are few-account workloads.**
  - About 2–4 effective accounts per minute, with near-always-active (active fraction ≈ 1), low-CV dominant accounts.
  - Their peaks are driven by few accounts (median peak top-1 share 0.71 and 0.47), but ordinary minutes are equally or more concentrated. In W3, peaks are *less* top-1 dominated than ordinary minutes (0.47 vs 0.60).
  - Daily totals covary negatively across accounts (net daily covariance −0.44 and −0.46 of aggregate daily variance).
  - In W2, whole-day rotation raises aggregate variance by 16%. With the top 10 held fixed the change is +0.6%, so the negative covariance involves the top-10 accounts.
  - In W3, rotation lowers aggregate variance by 35% while p99 rises. This is a direct example that variance and p99 can move in opposite directions.

### Output tokens

Output-token peak composition and synchrony follow the same pattern:
- R1 output synchrony: raw 0.007, ToD-adjusted 0.008, against ≤ 0.001 for R3 and R4.
- The one difference is R3, whose output peaks are more concentrated than its input peaks: median 40.5 effective accounts against 83.4, and top-1 share 0.14.
- See `report/fig_peak_composition_output.png`.

### What the randomized artifacts permit

- **Possible:**
  - aggregate variance changes per component (equal to net cross-account covariance changes for the rotations that preserve each account's series, which excludes random-minute for the non-raw components);
  - aggregate hourly-profile amplitude;
  - per-period comparisons for within-week draws.
- **Impossible, so not attempted:**
  - in randomized workloads: active and effective accounts per minute, top-k shares, burst counts and burst-indicator correlation, account-level peak composition, pairwise correlations;
  - which accounts' realignment produces the p99 change;
  - any per-account or per-pair decomposition;
  - the ToD-adjusted, within-hour or daily covariance change under random-minute rotation (account variances are not preserved there).

  These would need reconstructed randomized account trajectories, which are not authorized and were not produced.

### Mechanism assessment

| Candidate | Status | Evidence |
|---|---|---|
| Population size and concentration | **Unresolved** (supported only at the extreme) | Very few effective accounts (W2/W3, 2–3) coincide with no alignment effect and negative day-level covariance. Among diverse windows the ordering does not follow concentration: R4 has 386 effective accounts and a 5.9% reduction; R1 has 65 and 19.7%. A larger eligible population magnifies a given ρ̄ into a larger aggregate covariance share. |
| Account burstiness | **Contradicted** as what distinguishes R1 | Similar CV, PAR, active fraction, episodes and ACF across R1, R3 and R4; R4 is burstier. |
| Shared daily rhythm | **Supported** as consistent with the random-minute vs whole-day gap; **contradicted** as an explanation of R1's whole-day effect | R3/R4 have stronger rhythms and larger gaps. Whole-day rotation preserves the hourly profile, and R1's rhythm is the weakest of the diverse windows. |
| Residual (ToD-adjusted, within-hour) synchronization | **Supported** descriptively as distinguishing R1 | ρ̄ is about 2.7× higher within hours and 4–7× higher ToD-adjusted. Whole-day rotation removes 69% vs 22–23% of within-hour aggregate variance. Not a p99 decomposition. |
| Simultaneous bursts | **Weakly supported** | Burst-indicator ρ̄ is 1.2–3.5× (mean, residual) or more (median) higher in R1 under every criterion, but not more peak-concentrated under the mean criteria. The predefined dispersion index mainly reflects population size. |
| Growth and nonstationarity (day-scale co-movement) | **Supported**, but not sufficient on its own | The between-day share is 0.70 vs 0.12–0.14, and within-week rotation removes 40 pp of R1's variance change and 8.2 pp of its p99 reduction. But R1 retains 11.5% within weeks (3× R3/R4), and week 2's larger effect comes with smaller account growth. Common day-level movement cannot be separated into growth versus other shared day effects. |
| Peak concentration / breadth | **Contradicted** for R1 vs R3 | Peak participation relative to population and the peak/non-peak effective-account ratio are similar. |
| Missingness | **Not examined in Step 8** | Step 7 §9 reports missing-token measurement. R1 lacks the minute-level missingness fields. |

### Research-ready interpretation

- **The evidence is descriptive.** It comes from six windows, without regression or causal identification.
- **What R1's large whole-day alignment effect coincides with:**
  1. **Dominant day-scale co-movement.** 70% of R1's aggregate minute variance is between days, and its daily totals covary across accounts about 10× more strongly than R3's and R4's.
  2. **Stronger within-hour co-movement.** It is about 2–3× stronger per account pair than in R3/R4 and, because R1 has roughly four times as many eligible accounts, a much larger share of aggregate within-hour variance.
- **What it does not coincide with:** burstier accounts, broader peaks relative to population size, or a stronger shared daily rhythm.
- **R3/R4's larger random-minute effect relative to whole-day** is consistent with their stronger shared daily rhythm.
- **Round-2 W2/W3** are few-account workloads whose dominant accounts' daily totals move in opposite directions. The negligible-to-negative alignment there matches their negative cross-account covariance.
- **These data cannot tell** which of R1's two co-movement scales matters more for p99, whether the day-scale component is growth or other shared day effects, or whether the pattern generalizes.

### Recommended actions (none started)

1. Review the post hoc additions (burst-indicator ρ̄, between-day share) and the period top-ten choice.
2. If a finer attribution is wanted, a counterfactual that rotates only within each day (preserving day membership) would isolate within-day synchronization from day-scale co-movement. This would be a new experiment requiring approval and is not proposed for this stage.
3. Stop here for review before infrastructure-capacity modeling.

## Step 8 review addendum (December 6, 2026; recorded after the user's review of commits d9d58f3 and 512d8b4)

**Status.** The Step 8 investigation has been reviewed and accepted, including the prospectively defined diagnostics and the four post hoc descriptive metrics. Acceptance of the post hoc metrics is conditional on their being labelled exploratory. The original definitions (commit 7bca671) and the Step 8 results text and outputs above are left unchanged. This addendum governs how they are labelled.

**The four post hoc metrics are exploratory.** They were added by the assistant after the first Step 8 results had been seen. They were not part of the prospective definitions and were not preapproved. They were accepted on review only. Exact definitions, computed per window and period with population moments (division by n minutes or D days):

1. **Burst-indicator synchrony** (per burst criterion c and eligibility f).
   - I_a(m) = 1 if eligible account a meets criterion c at minute m, else 0.
   - N(m) = Σ_a I_a(m), and p_a = mean_m I_a(m).
   - ρ̄_burst = (Var_m N − Σ_a p_a(1 − p_a)) / ((Σ_a √(p_a(1 − p_a)))² − Σ_a p_a(1 − p_a)).
   - This is the σσ-weighted mean pairwise correlation of the burst indicators, and is undefined if fewer than two accounts ever burst. It is algebraically (DI − 1)·Σp(1 − p) divided by the same denominator, where DI is the predefined dispersion index.
   - Code: `burst_block` in `scripts/run_step_8_mechanisms.py`.
2. **Between-day variance share** = Var_d(S_d / 1440) / Var_m(S(m)), where S_d is the aggregate daily total.
   - With equal-length days, the numerator is exactly the between-day component of the aggregate minute variance (law of total variance).
3. **Peak/non-peak effective-account ratio** = the median over the busiest-1% minutes of S²/Σ_a x_a², divided by the same median over all other minutes.
4. **Peak active accounts per eligible account** = the median over the busiest-1% minutes of the number of accounts with x > 0, divided by the number of eligible accounts (f ≥ 1%).
   - The numerator counts all active accounts, including ineligible ones; the denominator counts eligible accounts only. The ratio is a scale normalization, not a fraction of eligible accounts.

**Where they appear, and where the earlier text did not label them.**
- Metrics 1, 2 and 4 are labelled "(post hoc)" in the six-window table.
- Metric 3 appears unlabelled in "R1 versus R3/R4" (1.28 / 1.22 / 0.97).
- Metrics 3 and 4 appear unlabelled in the R1 weekly table: the second number in the "Peak effective accounts (median); peak / non-peak" row, and the "Peak active per eligible account" row.
- In all those places they are exploratory post hoc metrics. Every other row of those tables is a prospectively defined diagnostic: medians of effective and active accounts at peaks and non-peaks, top-k shares, burstiness, time-of-day, the four ρ̄ components, the dispersion index and the randomized aggregate comparison.

**Other Step 8 decisions.** Both were made by the assistant during implementation, were not preapproved, and have been accepted on review.
- **One-day transition periods excluded.** R2 W1's real-only one-day `transition_day` and the `pre_transition`/`post_transition` periods were excluded from the randomized aggregate comparison. No randomized artifacts exist for them, and a one-day period has no leave-one-day-out baseline. The exclusion was introduced after a NaN warning in the first run.
- **Week-level top ten.** For week-level peak composition, "outside the top ten" uses the ten accounts with the largest totals within that week, defined independently for each week. The prospective definitions did not say whether the weekly top ten should be the week's own or the full window's.

**Interpretive rule carried forward.** A variance decomposition is not a p99 decomposition. R2 W3 is the reference case: whole-day rotation removes 35% of aggregate raw variance while its input p99 rises (whole-day reduction −1.65%).

## Step 9 proposal: temporal-scale sensitivity of p99 to short-timescale synchronization (proposed December 6, 2026; NOT executed; awaiting approval)

**Research question.** Can the sensitivity of aggregate input and output p99 demand to short-timescale cross-account synchronization be distinguished from its sensitivity to longer-timescale demand structure?

**Status and limits.**
- Nothing below has been implemented or run. No draw, offset table or diagnostic draw has been generated.
- Neither counterfactual is a causal decomposition or a feasible provider demand-management intervention. Both are descriptive sensitivity analyses of fixed historical traces.

### Proposed counterfactuals

Notation: minute index m ∈ {0, …, n − 1} from the window start (a UTC midnight, so days and clock hours align with the grid), day d = ⌊m/1440⌋, minute of day t = m mod 1440, hour index H = ⌊m/60⌋, minute of hour u = m mod 60. Each account a receives one offset per draw, o_a ∈ {0, …, 1439}.

**A. Within-hour circular rotation (primary).** The new index is 60H + ((u + b_a) mod 60), with b_a = o_a mod 60.
- **Preserved exactly, in every draw:**
  - every account's total in every clock hour (each of the 336 hours), for every measure;
  - hence every account's hour-of-day profile, daily totals, weekly totals and period total;
  - the aggregate hourly series, which is identical to the real one, and with it all cross-account covariance at the hour scale and above (day-to-day co-movement, shared daily rhythm, growth);
  - each account's within-hour sequence up to one cyclic phase shift that is the same in every hour;
  - all within-account pairs separated by a multiple of 60 minutes, so the lag-60 autocorrelation is unchanged.
- **Disrupted:**
  - the alignment of each account's minute phase with the clock and with other accounts, and so within-hour cross-account co-movement;
  - with independent uniform b_a, the expected within-hour cross-account covariance is exactly zero.
- **Boundary and serial structure:**
  - one seam per hour: original minute :59 becomes adjacent to minute :00 of the same hour, and the original adjacency across each hour boundary is broken;
  - 336 of the 20,159 lag-1 pairs change, so short-lag autocorrelation is altered only at seams;
  - high-demand episodes crossing an hour boundary are split into pieces within their own hours.

**B. Within-day circular rotation (secondary).** The new index is 1440d + ((t + o_a) mod 1440).
- **Preserved exactly, in every draw:**
  - every account's daily totals for every measure, and hence its weekly and period totals;
  - the aggregate daily series, and with it day-to-day cross-account covariance and growth;
  - each account's within-day sequence up to one cyclic phase shift that is the same every day;
  - all within-account pairs separated by a multiple of 1440 minutes.
- **Disrupted:**
  - each account's clock-time phase: its hour-of-day profile is circularly shifted by o_a minutes, so the shared daily rhythm, hour-scale intra-day alignment and within-hour alignment are all broken;
  - the expected within-day cross-account covariance is exactly zero.
- **Boundary and serial structure:**
  - one seam per day: minute 23:59 becomes adjacent to 00:00 of the same day, and adjacency across midnight is broken;
  - episodes crossing midnight are split.

**How the ladder of counterfactuals nests** (from real to most disruptive):
- **Real.**
- **A** preserves hourly totals.
- **B** preserves daily totals.
- **Existing random-minute** shifts whole days, adds the same within-day offset o_a, and wraps across midnight. It preserves only each account's period total and circular sequence.
- **Existing whole-day** preserves within-day order but breaks day alignment. It is a different axis, not a rung of this ladder.

**Joint and companion vectors.** One index map is applied to the whole account-minute row. Input tokens, output tokens, request count and, where available, offered and jointly-missing-token request counts therefore move together:
- the joint (input, output) value of every account-minute is preserved, as is the alignment of the companion counts;
- account-level and aggregate totals are exact, because all quantities are integers summed far below 2^53;
- each draw is validated with exact equality checks. For A: aggregate hourly totals equal real for all five measures. For B: aggregate daily totals equal real. For both: per-period totals equal real.
- Companions:
  - R2 W2–W3, R3 and R4 include offered and missing-token counts, as their saved runs did.
  - R1's saved runs held only request count, input and output. The R1 offered derivative (`jointly_missing_it_ot_requests`) exists, so offered companions can be added; I recommend adding them.

**Sparse processing.** This is identical to the existing engine (`src/expanded_rotation.py`):
- read the positive account-minute rows of the existing primary-cap derivative within the window;
- join a one-row-per-account offset table;
- compute the new index with integer SQL arithmetic;
- group by the new index, then left-join to the complete minute grid, so zero minutes are implicit.

There is no densification and no per-account-hour offset table, and only the aggregate minute vectors are written. No account-level randomized trajectories are retained.

**Offset generation (recommended: coupled to existing draws).**
- o_a is the existing named stream `within_day`: Uniform{0, …, 1439}, Python `random.Random` seeded with SHA-256(master_seed | draw_index | "within_day"), consumed once per account in each window's existing shared account order.
- b_a = o_a mod 60 is exactly Uniform{0, …, 59}, because 1440 = 24 × 60, and is independent across accounts.
- Master seeds and draw indices 0–99 are those of the saved runs: R1 42, R2 W2 5202, R2 W3 5203 b07fc85b10ad, R3 5301, R4 5401. Each new draw therefore reuses exactly the within-day phase that the saved random-minute draw with the same index used.
- No other stream is consumed.
- **Alternative:** a new independent stream `within_hour`. Contrasts would then be index-paired only.

**Matched comparisons.**
- **A − B, coupled.** B equals A followed by a shift of each hour block by ⌊o_a/60⌋ hours, except the minutes that wrap past :59, which move into the next hour. The contrast is dominated by hour-scale intra-day realignment, including the shared daily rhythm.
- **B − saved random-minute, coupled.** Same within-day phase; random-minute additionally shifts whole days and crosses midnight. The contrast reflects day realignment given the same phase.
- **A or B against saved whole-day, top-10-fixed or within-week.** These use different streams, so the contrasts are index-paired only: valid, but with no variance reduction.
- **Against real:** reductions and excesses as in Step 7.
- **Precondition.** Coupling with saved vectors holds only if account order and seeds are reproduced. Before draw 0, the account-order digest must equal the saved run identity's digest (R1 `2e558ae20c20…`, R2 W2 `6899f6c23eb7…`, R2 W3 `…`, R3 `043ad73db042…`, R4 `a21c5a60e9ab…`). Any mismatch stops the run.
- **Recommended in-run control:** a `random_minute` replica in the same run (same streams). Its vectors must hash-equal the saved random-minute vectors draw by draw. This verifies the coupling bit for bit and gives an in-run coupled comparator. It re-generates an existing experiment into a new directory without modifying the saved one, so it needs explicit approval.

**Outcomes and convergence (unchanged conventions).**
- **Exact p99:** x_(ceil(0.99n)), zeros included. Gating outcomes are full-period p99 and max of input, output, request count and, where present, offered request count.
- **Gating paired contrasts:** A − B and B − random_minute (coupled, in-run).
- **Non-gating:** week 1/week 2 statistics (both rotations stay within weeks) and index-paired contrasts against saved whole-day and within-week draws.
- **Prospective criterion** (`src/b3_convergence.py`, unchanged): stability |mean₁₀₀ − mean₇₅| ≤ 1% of real; precision MCSE₁₀₀ ≤ 0.2% of real. If it is not met there is no automatic extension; extensions are reported in increments of 25 and need approval.

**Expected variance changes, derived exactly from the accepted Step 8 identities.** This is analytic, not a result.
- Under A, E[Var(S_A)] = Var(S) − (within-hour net covariance), exactly.
- Under B, E[Var(S_B)] = Var(S) − (within-day net covariance), where within-day net covariance = raw net covariance − daily net covariance / 1440².

| Expected aggregate variance change (% of real) | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| A within-hour: input / output | −5.8 / −3.8 | −2.2 / −2.8 | −3.8 / −4.1 | −13.1 / −4.5 | −5.4 / −6.1 | −4.4 / −8.9 |
| B within-day: input / output | −27.7 / −16.8 | −11.4 / −12.6 | −8.6 / −5.5 | −45.3 / −15.7 | −64.2 / −58.9 | −72.6 / −72.7 |

- **Check.** The same arithmetic predicts the saved random-minute draws: raw net-covariance share against the observed mean variance change is 96.9 vs 97.0% (R1), 75.2 vs 75.3% (R3) and 83.2 vs 83.2% (R4).
- **Implication for A.** The expected variance effect is nearly the same for R1, R3 and R4 (4–6% of input variance), so variance cannot distinguish them. The information A adds is entirely in how p99 and max respond. W3 shows that response cannot be inferred from variance.
- **Implication for B.** In R3/R4, B is dominated by removal of the shared daily rhythm (59–68 pp of the expected change is hour-scale within-day structure). B therefore does not isolate short-timescale synchronization and should be read mainly through the coupled A − B and B − random-minute contrasts.

### Scope

- **Primary set: R1, R3, R4.** These were fixed by the user, not chosen by outcome.
- **Concentrated comparison: include R2 W2 *and* R2 W3 together.** Both are few-account workloads with 2–4 effective accounts per minute. Including only one, after Step 8 showed W3's variance/p99 sign mismatch and W2's negative whole-day effect, would be outcome-informed selection; including both avoids choosing. They test the method where draw-to-draw variation is driven by a few dominant accounts' phases. Expect larger MCSE relative to effect.
- **R2 W1: optional.** Neither rotation moves demand across days, so the mixed transition day is not blended into other days. W1's full-window statistics still mix two regimes (Step 8), and its per-draw cost is the highest. Including it removes all window selection.
- **Draws: 100 per window, at the saved draw indices 0–99.** No smaller design is needed for cost reasons.

### Computational requirements (estimates from saved run events, not measured for these transforms)

- **Saved per-draw compute** (all experiments in a draw):
  - R1: 5.1 s for 4 experiments;
  - R3: 2.8 s, R4: 2.1 s, R2 W2: 2.5 s, for 5 experiments each;
  - R2 W1: 15.4 s.
  - Peak RSS was at most 2.4 GB, with no spill.
- **Projected per-draw cost** for A, B and the random-minute replica (three rotations): R1 ≈ 4 s; R2 W2, R2 W3, R3 and R4 ≈ 1.5 s each; R2 W1 ≈ 9 s.
- **Projected totals for 100 draws:**
  - R1 ≈ 7 min, each of the other four ≈ 2–3 min, about 17 min for five windows;
  - about 15 min more with R2 W1.
- **Storage:** about 1.3–1.5 MB per draw, at most 0.8 GB in total. 190 GB is free.
- **Safeguards:** unchanged (existing runner): DuckDB memory limit, temp-directory cap, per-draw atomic checkpoints, resume, watchdog, RSS and temp sampling, run-identity and implementation fingerprints, and refusal to overwrite. A one-draw timing check on R4 would be reported before the remaining draws only if R1's projected cost exceeded about 30 minutes.

### Necessary implementation changes (not made)

1. **`src/expanded_rotation.py`:**
   - transforms `within_hour_circular` and `within_day_circular`;
   - experiment definitions;
   - `OFFSET_DISTRIBUTIONS` text;
   - `needed_streams` (the `within_day` stream for both);
   - `mapped_index_sql` cases;
   - `period_labels` (full, first_half, second_half);
   - per-draw invariant checks (aggregate hourly or daily totals equal real for every measure).
2. **R1 on the expanded engine.**
   - Build a window spec and source set from the Step 2 primary, sensitivity-163840 and offered derivatives.
   - Assert that the tier-0 account order equals the saved R1 ascending-user_id digest. Offered-only accounts are appended after the primary accounts and do not change their offsets.
   - Alternatively, add the transforms to the round-1 engine. I do not recommend this, because it would mean two implementations.
3. **`src/b3_convergence.py`:** add the two coupled gating contrasts. The criterion itself is unchanged.
4. **New launcher** `scripts/run_step_9_temporal_scale.py`, with outputs in a Git-excluded `outputs/step_9_temporal_scale/`, plus an analysis module that reuses the Step 7 `outcome_summary`/`paired_contrast` alignment checks and loads saved vectors read-only.
5. **Synthetic tests:**
   - the maps are bijections within each hour or day;
   - per-account hourly or daily totals are preserved;
   - aggregate hourly or daily series equal real;
   - lag-60 or lag-1440 pairs are preserved;
   - b = o mod 60 coupling;
   - replica equality with the round-1 random-minute mapping;
   - enumeration over all 60 offsets reproduces E[Var] = Var − within-hour net covariance exactly.
6. **Scale:** about 500–700 lines including tests. Regression suite run, code and docs committed separately, no push.

### Interpretive limitations

- These are sensitivity analyses on fixed traces. They are not causal decompositions, mechanisms identified, or interventions a provider could implement.
- **One offset per account per draw.** Each account's own within-hour (A) or within-day (B) pattern is kept and only its phase moves. Accounts sharing a recurring minute-of-hour pattern stay aligned with probability 1/60 per pair. Independent per-account-hour offsets would also destroy each account's own regularity; that design is not proposed.
- **Seams.** Clock-hour and UTC-midnight seams are artificial. Episodes crossing them are split, and their boundaries are arbitrary relative to users' local time.
- **Minute timestamps are request-start minutes.** Within-hour alignment concerns arrival-minute demand vectors, not concurrent processing load.
- **Effects may be small.** A's expected variance change is 4–9%, so the p99 response may be small relative to its MCSE. The precision criterion may fail for max statistics, as before.
- **Six (or five) windows.** No cross-window regression, and no generalization beyond these traces.
- **Coupling.** Coupled offsets make A, B and random-minute draws dependent. Inference uses per-draw contrasts; experiments are not pooled as if independent.
- **Concentrated windows.** Results there are driven by a handful of accounts' phases.

### Recommendation

- **Worth conducting before capacity modeling, with A (within-hour) as the primary experiment.** It is the only proposed counterfactual that holds every hour-scale and coarser structure fixed, including the aggregate hourly series, while disrupting finer alignment. Its expected variance effect is known and is about the same across R1, R3 and R4, so any difference in p99 response is information variance cannot provide. The cost is modest: about 17 minutes of compute plus implementation and tests.
- **Include B as a cheap secondary bridge to the existing random-minute results**, with low interpretive weight.
- **Decisions requested:**
  1. approval to implement and run;
  2. windows: R1, R3, R4, R2 W2 and R2 W3 (recommended), with or without R2 W1;
  3. coupled offsets (recommended) or an independent stream;
  4. the random-minute replica as an in-run reproduction control (recommended);
  5. adding R1 offered and missing-token companions (recommended).

## Step 9 results: temporal-scale sensitivity — within-hour and within-day circular rotation (December 6, 2026; approved, executed, independently validated; awaiting review before capacity modeling)

**Status.** All six 14-day windows were run with exactly 100 draws each (indices 0–99). Each run passed independent validation (24 checks per window, no failures). No window was extended. Every earlier artifact is unchanged; the saved runs were only read.

**Accepted Step 8 review findings carried forward.** Step 8 was accepted; its four post hoc metrics are exploratory (see the Step 8 review addendum above). The interpretive rule "a variance decomposition is not a p99 decomposition" is applied below.

### Locked methodology and configuration

- **Locked configuration:** `configs/step_9_temporal_scale_locked.json`, sha256 `ba10af6bd7a0b2212829fa3b65e37ef65361805d505b727622b7817d473c19d4`, written before any draw.
  - Engine fingerprint `38555ba67b64…`. The expanded-engine fingerprint `7fd8bbb44a82…` is unchanged.
  - The launcher (`0020b2c1ce60…`) and `src/temporal_scale_rotation.py` (`45b9563c4df7…`) are hashed in the lock and were not edited afterwards.
  - The lock's `draw_indices: [0, 99]` gives the inclusive first and last index; `draws_per_window` is 100.
- **Counterfactuals.** n = 20,160 minutes. One offset per account per draw, reused in every block. The whole account-minute row moves with one index: request count, input tokens, output tokens, offered request count and jointly-missing-token request count.
  - **Within-hour (primary):** 60H + u ↦ 60H + ((u + b_a) mod 60). Aggregate and account hourly totals are preserved exactly, so the aggregate hourly series is identical to real in every draw.
  - **Within-day (secondary):** 1440d + t ↦ 1440d + ((t + o_a) mod 1440). Daily totals are preserved; hourly totals and time-of-day alignment are not.
  - **Random-minute replica (validation only, not new evidence):** the existing mapping (m + whole_day_a + o_a) mod n.
- **Blocks:** half-open, [60k, 60(k+1)) and [1440k, 1440(k+1)), from the normalized-midnight window start. The midnight and clock-hour boundaries are arbitrary. No boundary-phase sensitivity was run.

| Window | Start (incl.) – end (excl.) | Master seed | Saved run reused | Account order (saved digest, count, scope) |
|---|---|---:|---|---|
| R1 | 1970-01-29 – 1970-02-12 | 42 | `outputs/step_3_runs/full_100_seed42_20261206` (200 draws) | `2e558ae20c20…`, 63,883, primary tier (round-1 ascending primary order) |
| R2 W1 | 1970-03-21 – 1970-04-04 (transition day 03-31) | 5201 | `outputs/step_5_round2_b3/w1_research_20261206` | `fadb69107638…`, 130,118, full tiered |
| R2 W2 | 1970-04-04 – 1970-04-18 | 5202 | `outputs/step_5_round2_b3/w2_research_20261206` | `6899f6c23eb7…`, 11,470, full tiered |
| R2 W3 | 1970-04-18 – 1970-05-02 | 5203 | `outputs/step_5_round2_b3/w3_research_20261206` | `b07fc85b10ad…`, 12,295, full tiered |
| R3 | 1970-06-21 – 1970-07-05 | 5301 | `outputs/step_6_gate_d/randomization/r3_seed5301` | `043ad73db042…`, 15,808, full tiered |
| R4 | 1970-09-20 – 1970-10-04 | 5401 | `outputs/step_6_gate_d/randomization/r4_seed5401` | `a21c5a60e9ab…`, 14,939, full tiered |

The full 42-day R2 window was not used. Accounts were never matched across rehash rounds.

**Offset coupling and pairing definitions.**
- o_a comes from the existing named stream `within_day` of the saved run: Uniform{0..1439}, `random.Random` seeded with SHA-256(master|draw|"within_day"), consumed once per account in the saved account order.
- b_a = o_a mod 60, which is exactly Uniform{0..59}. The replica also consumes the existing `whole_day` stream.
- Seeds were checked against the saved run identities (no placeholders), and the account-order digests matched before execution.
- **Coupled (common random numbers):** within-hour vs within-day (in-run), within-day vs saved random-minute, and within-hour vs saved random-minute (same o_a, saved draws 0–99).
- **Index-paired only:** contrasts against saved whole-day (independent `whole_day` stream) and within-week (`first_half`/`second_half` streams). They share a draw index, not random numbers.
- **Saved coupled contrast:** random-minute − whole-day (shared whole-day offset).
- Observed correlations of the paired p99s are small (|r| ≤ 0.30) even for the new coupled contrasts (the saved random-minute − whole-day pairs reach 0.29–0.90). The coupling therefore buys little variance reduction, and the contrasts are reported with paired MCSE (independent-sample MCSE is in `contrasts.csv`).

**R1 compatibility.**
- R1 runs on the expanded engine with the Step 2 primary, sensitivity-163840 and offered derivatives; their checksums are verified against the Step 2 run record.
- The tier-0 (primary) order digest equals the saved R1 ascending-primary digest. The offered-only accounts are appended after the primary tier and do not change any primary offset: R1 has 64,007 offered accounts, against 63,883 primary.
- The real R1 vectors equal the saved R1 real vectors on the three saved fields. The replica equals the saved R1 random-minute vectors on all three fields for all 100 draws.
- Matched comparisons use the first 100 saved R1 draws. The accepted 200-draw R1 estimates are reported separately and are unchanged: whole-day input/output p99 reduction 19.72/20.61%, random-minute 23.40/21.20%, within-week 11.51/8.36%, top-10 fixed 19.45/20.61%. On the first 100 draws the whole-day value is 19.7/20.7%.

**Companion-field availability.**

| Field | R1 saved experiments | R1 Step 9 experiments | R2 W1–W3, R3, R4 |
|---|---|---|---|
| request count, input, output | original saved | new | original saved / new |
| offered requests, jointly-missing-token requests | unavailable | **newly recovered** from the Step 2 offered derivative (exact totals 103,445,671 offered and 4,618,643 missing, equal to the documented values) | original saved / new |

### Validation

- **Synthetic tests:** `tests/test_temporal_scale_rotation.py` has 22 tests, all passing. They cover:
  - hand-checked mappings and half-open boundaries, and a SQL vs numpy bijection check per transform;
  - layout rejection and offset determinism, range and uniformity (chi-square over 120,000 pooled offsets);
  - equality with the round-1 and expanded-engine streams, and equality of the independent validator's offsets;
  - saved-reference acceptance and rejection (seed, primary-tier vs full scope);
  - hourly, daily and total conservation and per-account joint movement with no collisions;
  - lag-60/lag-1440 preservation and adjacency broken only at the rotated seam;
  - zero and sparse minutes, and the regime window;
  - expected-variance identities by exhaustive enumeration and sparse vs dense within-block variance;
  - exact p99 x_(19959);
  - tamper rejection (a cross-hour swap that leaves p99, max and totals unchanged is caught by the hourly invariant);
  - durable checkpoints, batched and reordered resumption with byte-identical draws, refusal of an incompatible seed;
  - end-to-end independent validation, including detection of a wrong saved run;
  - launcher seeds and windows.
- **Full regression suite:** 254 passed before execution (232 earlier tests + 22 new). It was re-run after the analysis, not concurrently with the empirical runs.
- **Pre-execution compatibility checks** (`outputs/step_9_temporal_scale/prechecks/`): all six passed. Real vectors and the replica's draws 0 and 99 equal the saved vectors on every common field, and the R1 companion totals equal the documented values.
- **Independent validation** (`src/temporal_scale_validation.py`; `runs/<window>/independent_validation.json`). For every window, 24 checks:
  - identity, seed, window, experiments and source checksums;
  - runner checkpoint verification;
  - an independent SQL account order (equal to the identity and the saved digest);
  - an independent SQL reference grid (equal to the real vector, the saved real vector, the identity's hourly and daily invariants, and the derivative totals);
  - offsets regenerated with `hashlib` + `random.Random`, equal to the engine's;
  - pooled marginals: |z| ≤ 2.34 for within-day, ≤ 1.24 for within-hour;
  - per draw for all 100 draws: group coverage, draw index, complete grids, numpy p99/max/totals equal to the stored statistics, period totals, nonnegativity, within-hour hourly totals, daily totals, exact weekly slices, and replica equality with the saved random-minute vectors;
  - independent SQL rotations of draws 0 and 99 for all three experiments, equal to the stored vectors;
  - byte-identical reruns of draws 0 and 99 in a separate directory.
  - One validator rule was changed before any run: the pooled-marginal criterion originally required every offset value to occur, which is meaningless with few synthetic accounts. It is now a chi-square |z| < 6 bound, applied when the expected count per value is ≥ 50. This was found in the synthetic test, not in empirical results.
- **Analysis correction:** the replica-vs-saved statistic assertion in the analysis script initially failed for R2 W2. The cause was NaN transition-day fields in windows without a regime, which `np.array_equal` treats as unequal. It was fixed with `equal_nan=True`; all values are equal.
- **Implementation deviation from the proposal (disclosed):** the transforms were added in a new module, `src/temporal_scale_rotation.py`, not in `src/expanded_rotation.py`, and the coupled gating contrasts are evaluated in the analysis script, not in `src/b3_convergence.py`. Both changes keep every earlier fingerprint and the convergence code unchanged. The criterion itself is unchanged.

### Execution resources (sequential, AC power, 1 DuckDB thread, 2 GB DuckDB memory limit, 30 GB temp cap)

| Window | Run (100 draws) | Validation | Peak RSS (run) | Run directory |
|---|---:|---:|---:|---:|
| R1 | 662 s | 63 s | 2.23 GB | 151 MB |
| R2 W1 | 913 s | 85 s | 2.18 GB | 158 MB |
| R2 W2 | 188 s | 20 s | 0.89 GB | 149 MB |
| R2 W3 | 193 s | 21 s | 0.84 GB | 149 MB |
| R3 | 210 s | 22 s | 0.98 GB | 140 MB |
| R4 | 165 s | 18 s | 0.88 GB | 130 MB |

- **Totals:** 39 min of run time against the 32-min planning estimate; R1 and W1 were slower than projected, which was not material. 878 MB of storage in total (about 1.5 MB per draw; the proposal said ≤ 0.8 GB, the difference being the retained real and companion vectors and the reproduction directories).
- **Events:** no swap growth stop, no resource review, no rejected or quarantined draw. Each run logged 100 `draw_completed` events and one `run_completed`.
- **Analysis:** 325 s, peak RSS 3.1 GB (the sparse variance identities scan the derivatives once per measure and block width).

**Artifacts (Git-excluded, `outputs/step_9_temporal_scale/`).**
- `runs/<window>_seed<seed>/` (RUN_COMPLETE sha256: R1 `e1195ef15ae7…`, W1 `18ab63ac31c8…`, W2 `f89048be8e5f…`, W3 `c647f2469b4c…`, R3 `57bdfc75b30d…`, R4 `4941bd9943d2…`);
- `prechecks/`, `logs/`;
- `analysis/`: `summary.csv`, `contrasts.csv`, `convergence.csv`, `variance_check.csv`, `r1_saved_200_draws.csv`, `tables.md`, `fig_step9_p99_reduction.png`, `fig_step9_contrasts.png`, and `analysis_manifest.json` (input and output checksums).
- Code: `scripts/run_step_9_temporal_scale.py` (describe/lock/precheck/run/status/validate) and `scripts/analyze_step_9_temporal_scale.py`.

### Full-window p99 reduction relative to real (% of real p99; mean of draws 0–99; [5th, 95th percentile of draws])

Exact p99 = x_(19959) of 20,160 minutes, zeros included. Reduction = (real − mean randomized)/real. A positive value means the randomized p99 is below real; a negative value means it is above.

| Input tokens | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| whole-day (saved) | 19.7 [19.2, 20.1] | 7.7 [6.3, 8.5] | −2.2 [−3.8, −0.2] | −1.6 [−3.8, 0.7] | 3.4 [2.6, 3.9] | 5.9 [5.3, 6.4] |
| within-week (saved) | 11.5 [11.0, 11.9] | 7.9 [7.7, 8.1] | 0.3 [−0.7, 1.1] | −0.9 [−3.6, 1.1] | 3.6 [3.0, 4.0] | 3.0 [2.5, 3.4] |
| random-minute (saved) | 23.4 [23.0, 23.8] | 8.5 [7.1, 9.4] | −1.5 [−3.6, 1.4] | −0.6 [−3.5, 2.0] | 10.7 [9.9, 11.4] | 14.2 [13.8, 14.7] |
| **within-day (new)** | 7.0 [6.8, 7.3] | 2.1 [1.7, 2.4] | 0.6 [−0.1, 1.3] | −0.5 [−2.0, 0.7] | 8.5 [7.9, 9.1] | 12.5 [12.1, 12.8] |
| **within-hour (new)** | 1.6 [1.5, 1.7] | −0.2 [−0.3, −0.1] | 0.0 [−0.1, 0.2] | −0.4 [−0.6, −0.2] | 0.1 [−0.2, 0.3] | −0.4 [−0.6, −0.0] |
| top-10 fixed (context) | 19.5 [19.0, 19.9] | 8.1 [7.6, 8.8] | −0.6 [−1.0, −0.2] | 0.7 [0.2, 1.1] | 3.2 [2.5, 3.7] | 5.7 [5.0, 6.2] |

| Output tokens | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| whole-day | 20.7 [18.2, 22.5] | 3.5 [2.8, 4.2] | −4.0 [−7.1, −1.0] | −3.0 [−7.9, 0.2] | 1.5 [0.4, 2.3] | 5.6 [4.8, 6.0] |
| within-week | 8.4 [6.6, 9.7] | 9.0 [8.6, 9.4] | −1.3 [−3.4, 0.0] | −1.7 [−6.2, 2.2] | 1.6 [0.7, 2.1] | 2.9 [2.3, 3.2] |
| random-minute | 21.2 [19.2, 22.8] | 3.4 [2.7, 3.9] | −3.7 [−6.2, −0.7] | −3.0 [−8.1, 0.5] | 6.3 [4.9, 7.6] | 11.3 [10.4, 12.0] |
| **within-day** | 5.9 [5.0, 6.6] | 1.9 [1.6, 2.1] | 0.4 [−0.4, 1.0] | −2.8 [−6.6, 1.4] | 4.9 [3.5, 5.8] | 10.0 [9.5, 10.4] |
| **within-hour** | 0.4 [0.2, 0.5] | −0.1 [−0.3, −0.0] | 0.1 [−0.0, 0.2] | −1.3 [−2.4, −0.2] | −0.1 [−0.3, 0.1] | −0.0 [−0.3, 0.2] |
| top-10 fixed | 20.6 [18.1, 22.5] | 3.5 [2.9, 4.0] | −0.6 [−1.0, −0.2] | −1.3 [−2.1, −0.6] | 1.1 [0.2, 1.8] | 5.4 [4.7, 6.1] |

**New experiments in demand units** (input / output p99, tokens per minute; MCSE of the mean; fraction of draws ≥ real):

| Window | Real p99 (in / out) | Within-hour mean − real (MCSE); frac ≥ real | Within-day mean − real (MCSE); frac ≥ real |
|---|---|---|---|
| R1 | 50,806,817 / 2,859,731 | −805,671 (4,084); 0.00 / −11,235 (301); 0.00 | −3,575,835 (7,281); 0.00 / −168,266 (1,442); 0.00 |
| R2 W1 | 63,315,683 / 2,118,478 | +105,235 (3,600); 1.00 / +3,051 (144); 0.99 | −1,331,214 (12,206); 0.00 / −40,621 (381); 0.00 |
| R2 W2 | 34,498,527 / 1,217,415 | −15,106 (2,571); 0.26 / −982 (90); 0.17 | −194,693 (15,284); 0.12 / −5,227 (467); 0.12 |
| R2 W3 | 29,303,717 / 1,450,041 | +124,242 (3,980); 1.00 / +18,314 (1,009); 0.97 | +146,213 (26,062); 0.71 / +40,005 (3,857); 0.82 |
| R3 | 15,939,230 / 527,251 | −14,160 (2,475); 0.28 / +551 (61); 0.78 | −1,359,854 (5,856); 0.00 / −25,677 (368); 0.00 |
| R4 | 10,057,404 / 314,152 | +35,606 (1,756); 0.97 / +52 (42); 0.53 | −1,255,418 (2,334); 0.00 / −31,400 (86); 0.00 |

- **Real excess over the mean randomized p99** ((real − mean)/mean) for the new experiments: within-hour, input R1 1.61%, W1 −0.17%, W2 0.04%, W3 −0.42%, R3 0.09%, R4 −0.35%; within-day, input R1 7.57%, W1 2.15%, W2 0.57%, W3 −0.50%, R3 9.33%, R4 14.26%. Output values are in `summary.csv`.
- The percentiles are of the randomized draws. They are not confidence intervals, and fractions of draws ≥ real are not p-values.

**Weekly halves (non-gating; input / output p99 reduction %, week 1 | week 2).**
- Within-hour: R1 −0.09 / 0.59 | 2.40 / 0.12; W1 −0.12 / −0.10 | 0.07 / 0.36; W2 −0.07 / −0.01 | −0.21 / −0.07; W3 −0.01 / −1.43 | −0.71 / −1.32; R3 0.14 / 0.02 | −0.24 / −0.25; R4 −0.61 / −0.11 | −0.52 / −0.46.
- Within-day: R1 4.75 / 1.82 | 8.06 / 5.97; W1 2.21 / 2.22 | 3.02 / 2.52; W2 0.09 / 0.33 | −0.12 / −0.60; W3 4.26 / −3.13 | −1.75 / −2.89; R3 7.77 / 5.81 | 8.61 / 4.05; R4 6.73 / 4.95 | 13.92 / 11.61.
- R1's within-hour input effect is concentrated in week 2.

### Maximum-demand outcomes (reported separately; full-window max reduction % of real, mean of draws [p5, p95])

| Input max | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| whole-day | 21.7 [19.7, 23.4] | 5.9 [−3.2, 8.6] | −1.7 [−5.6, 2.3] | −2.4 [−8.7, 3.1] | −1.5 [−7.6, 4.3] | 4.8 [2.4, 7.3] |
| random-minute | 25.4 [23.6, 26.7] | 7.1 [−3.4, 9.8] | −1.4 [−5.1, 3.6] | −2.3 [−9.4, 3.7] | 3.0 [−3.0, 7.7] | 13.4 [10.5, 15.6] |
| within-day | 9.9 [7.5, 11.6] | 2.2 [0.0, 3.5] | 1.1 [−2.1, 3.7] | −4.7 [−12.5, 0.5] | 2.9 [−1.0, 6.6] | 11.8 [8.7, 14.4] |
| within-hour | 3.2 [1.1, 5.0] | −0.1 [−1.5, 0.9] | 1.8 [0.0, 3.4] | −5.9 [−8.7, −3.2] | −4.1 [−9.2, 0.5] | −3.1 [−5.9, −1.1] |

| Output max | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---:|---:|---:|---:|---:|---:|
| whole-day | 21.9 [18.1, 24.8] | 1.6 [−0.0, 3.0] | −0.1 [−5.5, 2.8] | 0.6 [−1.4, 2.5] | −5.7 [−9.2, −2.1] | 2.4 [−7.8, 6.1] |
| random-minute | 22.1 [18.6, 24.8] | 3.0 [1.5, 4.3] | −0.1 [−3.6, 2.3] | 0.3 [−3.2, 2.4] | −10.9 [−16.7, −6.6] | −1.0 [−5.5, 3.4] |
| within-day | 7.5 [4.4, 9.8] | 3.7 [1.3, 5.5] | −0.7 [−3.0, 1.4] | −1.2 [−6.1, 1.4] | −7.6 [−11.5, −4.0] | 4.2 [−0.4, 7.4] |
| within-hour | −1.0 [−3.2, 1.0] | 0.8 [−0.8, 2.2] | −1.0 [−2.8, 0.8] | −0.1 [−2.0, 1.3] | −3.6 [−7.0, −0.4] | −1.3 [−3.4, 0.3] |

Within-week rows are in `tables.md`. Maxima are single-minute statistics. They are wide across draws and often fail the precision criterion, so they are reported but carry less weight.

### Companion measures (full-window p99 reduction %, mean of draws 0–99)

| Measure | Experiment | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---|---:|---:|---:|---:|---:|---:|
| requests | whole-day / random-minute | 22.2 / 23.8 | 30.2 / 33.2 | −3.9 / −4.1 | −0.4 / −0.3 | 0.6 / 5.8 | 6.4 / 12.0 |
| requests | within-day / within-hour | 5.1 / 2.2 | 23.9 / 0.2 | −1.5 / 0.1 | −0.8 / −0.4 | 6.0 / −0.0 | 10.3 / 0.2 |
| offered requests | whole-day / random-minute | n/a / n/a | 53.0 / 61.0 | −3.9 / −3.9 | 1.9 / 2.0 | 1.9 / 7.7 | 6.5 / 11.8 |
| offered requests | within-day / within-hour | 7.7 / 3.2 (recovered) | 44.1 / 9.4 | −3.6 / −0.1 | 0.9 / 1.2 | 8.2 / 1.3 | 10.4 / 0.3 |
| missing-token requests | within-day / within-hour | 53.7 / 19.9 (recovered) | 70.6 / 14.1 | 9.2 / 1.5 | 23.3 / 8.3 | 43.1 / 36.0 | 42.6 / −17.5 |

- Missing-token p99 values are small integer counts (Step 7 §9). Their percentages are coarse, and several fail precision.
- W1's offered and request series (offered p99 within-hour 9.4%, within-day 44.1%) respond far more than its tokens. This was not examined further.

### Paired contrasts (full-window p99; mean of per-draw A − B, in percentage points of real p99; paired MCSE in pp)

A − B > 0 means A's randomized p99 is higher, so B gives the larger reduction. These are differences of p99 levels expressed in points of real p99, not relative changes.

| Window | within-hour − within-day (coupled) | within-day − random-minute (coupled) | within-hour − random-minute (coupled) | within-day − whole-day (index-paired) | within-day − within-week (index-paired) |
|---|---|---|---|---|---|
| R1 (first 100 saved) | in 5.45 (0.02); out 5.49 (0.05) | 16.38 (0.03); 15.36 (0.15) | 21.83 (0.03); 20.85 (0.14) | 12.69 (0.03); 14.77 (0.16) | 4.47 (0.03); 2.54 (0.12) |
| R2 W1 | 2.27 (0.02); 2.06 (0.02) | 6.37 (0.08); 1.45 (0.05) | 8.63 (0.08); 3.51 (0.04) | 5.56 (0.07); 1.57 (0.05) | 5.84 (0.02); 7.10 (0.03) |
| R2 W2 | 0.52 (0.04); 0.35 (0.04) | −2.07 (0.17); −4.13 (0.20) | −1.55 (0.16); −3.78 (0.19) | −2.78 (0.13); −4.45 (0.20) | −0.28 (0.08); −1.77 (0.10) |
| R2 W3 | −0.07 (0.09); −1.50 (0.28)† | −0.08 (0.19); −0.20 (0.37)† | −0.16 (0.17); −1.70 (0.30)† | −1.15 (0.17); −0.29 (0.37)† | −0.40 (0.18); 1.09 (0.39)† |
| R3 | 8.44 (0.04); 4.97 (0.07) | 2.17 (0.05); 1.47 (0.07) | 10.61 (0.05); 6.45 (0.08) | −5.14 (0.05); −3.38 (0.09) | −4.96 (0.05); −3.31 (0.08) |
| R4 | 12.84 (0.03); 10.01 (0.03) | 1.75 (0.03); 1.28 (0.06) | 14.59 (0.03); 11.29 (0.05) | −6.59 (0.04); −4.43 (0.04) | −9.47 (0.04); −7.07 (0.04) |

† The output contrast fails the precision criterion (see Convergence). Within-hour − whole-day (index-paired), input/output: R1 18.14/20.26, W1 7.83/3.63, W2 −2.26/−4.10, W3 −1.22/−1.78, R3 3.30/1.59, R4 6.25/5.58. The saved random-minute − whole-day coupled contrasts reproduce Step 7 exactly on the first 100 draws: R1 −3.69/−0.59, R3 −7.31/−4.86, R4 −8.35/−5.71.

### Analytic expected variance vs empirical mean randomized variance (implementation check)

- **Identity.** E[Var(S_rot)] = Var(S) − (Var_within(S) − Σ_a Var_within(x_a)), with blocks of 60 (within-hour), 1440 (within-day) or n (random-minute, giving Σ_a Var_a).
- **Assumptions it needs, all verified:**
  - independent uniform circular phases per account: offsets come from one Mersenne-Twister stream per draw, the pooled marginals are uniform, and each account has one offset;
  - each account's series rotated as a unit within its blocks: verified exactly per draw by the hourly and daily invariants and by independent rotations.
- Account within-block variances were computed from the sparse derivatives (no densification). Population variances are used throughout.

| Expected / empirical aggregate variance reduction (% of real variance), input · output | R1 | R2 W1 | R2 W2 | R2 W3 | R3 | R4 |
|---|---|---|---|---|---|---|
| within-hour | 5.76/5.76 · 3.75/3.74 | 2.16/2.16 · 2.83/2.83 | 3.82/3.80 · 4.13/4.11 | 13.12/13.11 · 4.49/4.49 | 5.40/5.41 · 6.13/6.12 | 4.41/4.40 · 8.87/8.86 |
| within-day | 27.72/27.73 · 16.84/16.84 | 11.38/11.37 · 12.56/12.56 | 8.55/8.82 · 5.54/5.73 | 45.29/44.67 · 15.72/15.57 | 64.20/64.18 · 58.87/58.98 | 72.63/72.62 · 72.68/72.71 |
| random-minute replica | 96.90/96.99 · 95.13/95.28 | 87.82/87.89 · 80.54/80.53 | −13.28/−13.04 · −25.87/−26.03 | 39.99/41.20 · 19.98/21.68 | 75.24/75.25 · 69.13/69.29 | 83.20/83.22 · 84.93/85.01 |

- **Agreement.**
  - Outside R2 W3, every expected value agrees with the empirical mean to within 0.27 pp of real variance. In R2 W3 the gaps are 0.62 pp (within-day input), 1.21 pp (random-minute input) and 1.70 pp (random-minute output).
  - All twelve within-hour comparisons have |z| ≤ 1.7 MCSE.
  - The proposal's expected values (A: R1 −5.8/−3.8, R3 −5.4/−6.1, R4 −4.4/−8.9; B: R3 −64.2/−58.9, R4 −72.6/−72.7, and the others) are reproduced exactly. Exact real variance, expected and empirical variances, MCSE, absolute and relative differences are in `variance_check.csv`.
- **Unresolved minor discrepancies.** Three of 36 comparisons deviate by about 3 MCSE: R1 random-minute input (z −3.49), W3 within-day input (+3.16) and W3 random-minute output (−2.98).
  - The R1 case is consistent with a heavy-tailed per-draw variance distribution (skewness 1.45, excess kurtosis 4.1). On the saved R1 draws 100–199, which are disjoint from these 100, the deviation is z −0.63.
  - The W3 per-draw variances are not skewed. W3's variance is driven by the relative phases of 2–3 dominant accounts. The deviations are 1.1–2.1% of the expected value (0.6–1.7 pp of real variance); W3's random-minute input gap (2.0% of expected, z −2.23) is of the same kind.
  - Not an implementation error: the identities are verified by exhaustive enumeration in the synthetic tests, and the rotations are independently reproduced. They are most plausibly Monte Carlo variability that MCSE understates for few-account windows.
  - Not investigated further: that would need additional draws, which are not authorized.
- **Not a p99 prediction.** As required, these variance expectations were not used to tune, interpret or redesign the experiment.

### Convergence (unchanged prospective criterion: stability |mean₁₀₀ − mean₇₅| ≤ 1% of real; MCSE ≤ 0.2% of real; checkpoints 25/50/75/100 in `convergence.csv`)

- **New experiments:** 55 of 60 full-window p99 outcomes meet the criterion, and 44 of 60 maxima. *(Step 9B audit: these counts include the non-gating missing-token outcomes. Gating outcomes only: p99 46 of 48, maxima 33 of 48; see the Step 9B section.)*
- **Every stability check passed;** all failures are precision failures.
- **Token p99:** every input and output p99 outcome of both new experiments meets the criterion in R1, R2 W1, R2 W2, R3 and R4. So do all their coupled and index-paired contrasts. The one exception, discussed next, is in R2 W3.
- **Important p99 precision failure: R2 W3 within-day output p99.**
  - MCSE 3,857 tokens = 0.27% of real, against a 0.20% limit (1.33× the limit).
  - Its contrasts fail too: within-hour − within-day 1.39×, within-day − random-minute 1.85×, within-hour − random-minute 1.48×, within-day − whole-day 1.84×, within-day − within-week 1.95×.
  - Recommended targeted draws: 200 for the outcome, and 200–400 for the contrasts.
  - The saved W3 output p99 outcomes (whole-day, within-week, random-minute) already fail precision; their extension remains deferred, as decided earlier.
- **Other p99 failures** are companion counts:
  - W2 offered and missing-token p99 of within-day and its contrasts: 1.2–2.6× the limit, recommended 150–700 draws;
  - W3 request, offered and missing contrasts: 1.0–1.4×;
  - R4 missing-token p99: 1.2–4.4×, recommended up to 1,900.
- **Maxima failures:** 1.0–6.0× the limit, broadly across windows. The largest is W3 within-hour offered-request max at 5.6× (recommended 3,150 draws).
- No window was extended; any targeted extension needs approval. In total, 796 outcomes and contrasts were evaluated (including saved experiments recomputed on draws 0–99); 280 fail, all on precision. *(Step 9B audit: 796 is every row of `convergence.csv`, including 56 random-minute replica rows, 146 missing-token rows (10 rows are both) and non-gating contrasts; see the Step 9B section for the breakdown.)*

### Central research questions

1. **Does R1 retain a substantial input or output p99 reduction when every account's hourly workload is preserved?** No; it retains a small but clearly resolved one.
   - Within-hour rotation lowers R1's input p99 by 1.59% (MCSE 0.008 pp; every draw below real) and output p99 by 0.39% (every draw below real).
   - For comparison, whole-day lowers them by 19.7% and 20.7% on the same draw indices.
   - R1's input max falls 3.2%; output max changes −1.0% (an increase).
   - The within-hour effect is concentrated in week 2: input 2.40%, against −0.09% in week 1.
   - Since the aggregate hourly series is identical to real in every within-hour draw, the remaining reduction comes only from sub-hourly cross-account phase alignment, within hours, with the hourly totals given.
2. **Does the within-hour contrast distinguish R1 from R3 and R4 despite similar expected variance reductions?** Yes, descriptively.
   - The expected and realized input-variance reductions are nearly equal: 5.8% R1, 5.4% R3, 4.4% R4.
   - The input p99 responses differ: R1 1.59%, R3 0.09% (28% of draws ≥ real) and R4 −0.35% (97% of draws ≥ real, so the rotation slightly raises p99).
   - Output: R1 0.39% vs −0.10% / −0.02%.
   - The differences are many times their MCSE, but they are absolute magnitudes of 0.4–2 pp.
3. **Does within-day produce larger p99 effects than within-hour where common time-of-day patterns are stronger?** Yes.
   - The coupled within-hour − within-day contrast is 8.44 pp (R3) and 12.84 pp (R4) for input, and 4.97 / 10.01 pp for output. In R1, which has the weakest daily rhythm of the diverse windows (Step 8), it is 5.45 / 5.49 pp; in W1 2.27 / 2.06 pp.
   - Within-day comes close to random-minute in R3 and R4: the coupled within-day − random-minute contrast is 2.17 and 1.75 pp for input. In R1 it is 16.38 pp.
   - Within-day rotation also reduces R3's and R4's p99 more than whole-day rotation does (the index-paired within-day − whole-day contrast is −5.14 and −6.59 pp). Whole-day preserves the time-of-day profile; within-day does not.
   - Within-day removes 59–73% of R3/R4 aggregate variance, so this counterfactual mostly reflects the shared daily rhythm. It does not isolate short-timescale synchronization.
4. **How do R2 W2 and W3 respond?** Near zero or adverse at both new scales.
   - **W2:** within-hour 0.04% / 0.08%; within-day 0.56% / 0.43%. Both lie inside the draw spread around real (12–26% of draws ≥ real).
   - **W3:** within-hour −0.42% / −1.26%, with p99 raised in 100% / 97% of draws; within-day −0.50% / −2.76% (output not converged).
   - W3 is again a case where aggregate variance falls (13.1% within-hour, 45% within-day) while p99 rises. Per-draw variation is driven by a few dominant accounts' phases.
5. **Does R2 W1 stay sensitive to longer-timescale structure when daily and hourly account totals are preserved?** The evidence is mixed but leans yes.
   - With hourly totals preserved, W1's p99 is unchanged to slightly higher: −0.17% / −0.14%.
   - With only daily totals preserved, it falls 2.10% / 1.92%. That is far less than whole-day (7.7% / 3.5%), within-week (7.9% / 9.0%) or random-minute (8.5% / 3.4%), all of which move demand across days.
   - W1's token p99 is therefore much less sensitive when each account's daily totals are kept (and with them day-scale co-movement and the regime shift) than when demand moves across days. It is insensitive to sub-hour alignment.
   - W1's request and offered-request p99 behave differently: within-day 23.9% and 44.1%, and within-hour 0.2% and 9.4%.
6. **Are aggregate variance changes informative about p99 changes under these constraints?** Only weakly, and not reliably.
   - Within-hour variance reductions are nearly identical across R1/R3/R4, while p99 responses differ in sign.
   - W3 has the largest within-hour variance reduction (13.1%) and a p99 increase.
   - For within-day, the diverse windows with larger variance reductions (R3 64%, R4 73%) do show larger p99 reductions than R1 (28%). But the relation is far from proportional, and W3 (45% variance, p99 up) contradicts it.
   - The analytic identity is accurate as an implementation check. It is not a substitute for the p99 experiment.
7. **How do the results relate to the Step 8 co-movement diagnostics?**
   - **Within-hour co-movement (Step 8: R1 ρ̄ about 2.7× R3/R4; net covariance 77% vs 26–27% of within-hour aggregate variance):** consistent. R1 is the only diverse window where breaking within-hour phase alignment lowers p99. But the p99 effect is small: 1.6% input, against R1's whole-day 19.7%.
   - **Day-scale co-movement (Step 8: between-day variance share 0.70 vs 0.12–0.14; daily ρ̄ about 10×):** consistent. Rotations that preserve daily totals give R1 only 7.0% (within-day) and 1.6% (within-hour), against 19.7–23.4% for rotations that move demand across days. In R3/R4 the gap is reversed (within-day ≥ whole-day).
   - **Shared daily rhythm in R3/R4 (Step 8: time-of-day adjustment removes 39% / 29% of variance):** consistent with within-day reaching most of the random-minute reduction there.
   - **W2/W3 (Step 8: negative day-level covariance, 2–3 effective accounts):** consistent with negligible or adverse responses.
   - **What is not confirmed:** the step from "R1 has distinctive within-hour co-movement" to "within-hour co-movement explains much of R1's p99 alignment effect". The within-hour counterfactual leaves most of R1's alignment sensitivity in place. Step 8's two scales are therefore distinguished, and the day scale is the one associated with the larger p99 response. No additive attribution is implied.

### Interpretation and limitations

- **Not decompositions.** Neither counterfactual is a causal decomposition of the original alignment contrast. No additive attribution to daily, hourly and sub-hourly synchronization is made, and the counterfactuals are not upper or lower bounds. The transformations alter different features of timing, and p99 is nonlinear.
- **Repeated offsets.** One offset per account is reused in every hour or day. Each account's own recurring pattern is kept and only its phase changes. Lag-60 (within-hour) and lag-1440 (within-day) within-account pairs are preserved exactly, and adjacency is broken only at one circular seam per block. Relationships crossing hour (or day) boundaries are altered. Within-hour rotation does not remove all sub-hourly dependence: accounts with shared recurring minute-of-hour patterns stay aligned with probability 1/60 per pair, and minute-of-hour phases are scrambled rather than removed.
- **Arbitrary boundaries.** The clock-hour and normalized-midnight boundaries are arbitrary. No boundary-phase sensitivity was run.
- **Arrival-attributed demand.** Tokens are attributed to request-start minutes. The results concern the temporal alignment of recorded arrival-attributed demand, not simultaneous GPU execution. The reductions are not feasible demand-management interventions or attainable provider savings.
- **Six windows.** They establish no general statistical relationship or causal mechanism. R2 W1's full window mixes two regimes; W2 and W3 are few-account workloads.
- **Coupling.** The coupled designs make the experiments dependent within a draw. Contrasts are per-draw paired, and experiments are not pooled as if independent.

### Final empirical narrative

- **Established** (exact or Monte Carlo-resolved, all six windows; draws 0–99):
  - Under within-hour rotation the aggregate hourly series is exactly real. R1's p99 reduction is 1.6% (input) and 0.4% (output) of real; R2 W1, W2, R3 and R4 are within ±0.5%; W3's p99 rises (reduction −0.4% / −1.3%).
  - Under within-day rotation, R3 and R4 p99 fall 8.5–12.5% (input), R1 7.0%, W1 2.1%, and W2/W3 change by under 1% (input).
  - The replica reproduces the saved random-minute draws bit for bit. The analytic variance identities hold to within 0.27 pp of real variance outside R2 W3, and to within 1.7 pp in W3.
- **Supported descriptively:**
  - R1's large alignment effect is mostly associated with structure that both new rotations preserve: day membership and day-scale co-movement, plus the within-day ordering that whole-day rotation also keeps. R1 also has a small, distinctive within-hour component that R3 and R4 lack.
  - In R3 and R4 the larger random-minute effect is associated with the shared time-of-day rhythm, which within-day rotation removes and whole-day rotation keeps.
  - Variance changes do not predict p99 changes.
- **Unresolved:**
  - which features of day-scale co-movement (growth versus other shared day effects) matter for R1;
  - whether R1's week-2 concentration of the within-hour effect reflects nonstationarity;
  - W1's divergent request- and offered-count responses;
  - the W3 output p99 and companion precision failures;
  - the three ~3-MCSE variance-check deviations;
  - any generalization beyond these six traces.

### Recommendation for infrastructure-capacity modeling (recommendation only; nothing computed)

- **Treat sub-hourly cross-account alignment as a minor term.** At the hour scale and above it is a small contributor to the p99 of these traces: ≤ 1.6% of p99 in every window, and negative in some. A capacity model that preserves each workload's hourly demand profile would not be materially misstated, at the p99 level, by ignoring finer cross-account phase alignment in these data.
- **Model the longer timescales explicitly.** The quantities that matter more are day-scale co-movement and growth (R1, R2 W1) and the shared time-of-day rhythm (R3, R4).
  - Use real (not randomized) hourly or daily aggregate profiles as the planning input.
  - Treat the randomized counterfactual reductions as sensitivity information, not as attainable smoothing.
- **Report the concentrated windows separately.** In R2 W2/W3, randomization may raise p99.
- **Approvals before any extension.** Any targeted extension (R2 W3 output p99 to 200 draws, or companion and maximum outcomes) needs approval. The earlier deferral of B3c and Gate D draws stands.
- **Stopping here.** I am stopping for review before capacity modeling.

## Step 9B documentation and consistency audit (December 6, 2026)

Documentation only. Evidence comes from existing manifests (`RUN_COMPLETE.json`, per-draw `COMPLETE.json`), `outputs/step_7_empirical_synthesis/vector_inventory.json`, the Step 9 `convergence.csv` and `variance_check.csv`, the code and the existing notes. There were no rescans, reruns, new randomization, filtering changes or modifications to empirical artifacts.

### 1. Draw-count reconciliation

The Step 7 statement "0 mismatches over 1,000 draw files" was wrong. The inventory checked **800** draw files, and the statement has been corrected in place. Each counting unit is kept separate below.

| Unit | Pre-Step 9 | Step 9 | Evidence |
|---|---|---|---|
| Completed research runs (`RUN_COMPLETE.json`) | 7: R1 (`step_3_runs/full_100_seed42_20261206`; the name predates the 200-draw total), R2 42 d, W1, W2, W3 (`step_5_round2_b3`), R3, R4 (`step_6_gate_d/randomization`) | 6 (`step_9_temporal_scale/runs/*`) | Completion markers |
| Run-level Monte Carlo draw iterations (draw directories) | 800 = R1 200 + 6 × 100 | 600 = 6 × 100 (draws 0–99) | `vector_inventory.json` `complete_records_checked`; Step 9 run manifests |
| Distinct (seed, draw) identities | 800 | 0 new: all 600 reuse pre-Step 9 identities (R1 draws 0–99 of seed 42; seeds 5201/5202/5203/5301/5401 draws 0–99) | Seed mapping; Step 9 offsets derived from the saved `within_day` stream |
| Counterfactual scenario realizations | 4,100 = R1 200 × 4 (800) + 42 d 100 × 7 (700) + W1 100 × 6 (600) + W2, W3, R3, R4 100 × 5 each (2,000). Of these, 700 are 163,840-cap sensitivity realizations | 1,200 new research realizations (within-hour + within-day, 6 × 100 × 2) | Experiment lists in run manifests |
| Compatibility replicas | none | 600 random-minute replica realizations (validation only; bit-identical to saved draws) | Step 9 validator |
| Validation reproductions | 12 directories: B3 runs 4 × 2, Gate D runs 2 × 2. Also 3 (100-draw) and 6 (200-draw) R1 in-analysis recomputations | 12 directories (6 × 2) | `validation_reproduction/` |
| Performance-pilot draws (excluded from research) | Step 3a: 5 draws, seed 20261205, 20 realizations (not a `RUN_COMPLETE` run). B3b: 6 draws (2 each at seeds 1005202 / 1005201 / 1005242), 36 realizations | none | Pilot directories |

**Cause of the discrepancy.** No manifest shows 1,000 research draw files. The individually reported counts (200 + 6 × 100) are correct; only the total was wrong. Nothing in the evidence identifies where 1,000 came from, so no origin is asserted. Vector-checksum verification is unaffected: every one of the 800 files matched (0 mismatches).

### 2. Assumptions-register audit

New and annotated entries are in `assumptions.md` under "Step 9B audit". Most conventions examined are already documented and match the code:

- valid identifiers (non-null, non-blank after trimming);
- start-minute bucketing (`date_trunc('minute', started_at)`, half-open windows);
- p99 = x_(ceil(0.99n)) with zeros included;
- the top-10 ranking and its tie-break;
- cap exclusion (not clipping);
- tiered account order;
- seeds and the convergence criterion and its exceptions;
- Gate D thresholds;
- Step 8 post hoc metrics;
- the Step 9 engine placement.

Findings, highest capacity relevance first:

1. **Capacity formula (assumptions.md, paragraph after the main table).** It reads "Use replica-level sustainable capacity and round up to whole replicas. Compare real capacity minus mean shifted capacity." The Step 7 handoff row requires a joint per-minute (input, output) statistic computed before summarizing. The two are compatible only if replica need is computed per minute per draw from joint vectors, then summarized per draw (exceedance quantile), then averaged across draws. The paragraph does not specify the order of rounding, quantile and mean, and different orders give different capacity estimates. The paragraph carries no date, source or approval record, and none is inferred here. **Must be resolved and approved before capacity modeling.**
2. **Exceedance sensitivities 0.1% and 5% (register row "Exceedance target").** These were never implemented. Every rotation output reports p99 and max only; p5/p95 appear only as across-draw summaries, not as minute-level exceedance quantiles. The saved joint vectors would permit them later, but that would be new analysis needing approval.
3. **Hardware, throughput, cost, power and annualization rows are still "Pending".** No capacity number can be produced until they are chosen and approved.
4. **Stale rows, left in place and annotated:**
   - "Input/output/cache … output-only exploratory analysis first": every step analysed input and output jointly; input is primary for ranking.
   - "Random trials 100 initially; record seed later": superseded by the seed and convergence rows; R1 has 200 draws under its own rule.
   - "Seeds and draws … pilot seeds = seed + 1,000,000 (proposed)": a later row records them as approved (B3b).
5. **Step 9 convergence wording (corrected by annotation, not rewritten).** "55 of 60 p99 / 44 of 60 maxima" included non-gating missing-token outcomes; the gating counts are 46/48 and 33/48. "796 evaluated / 280 fail" counts every row of `convergence.csv`:

   | Row group | n | not met |
   |---|---:|---:|
   | New-experiment outcomes (96 gating, 24 missing-token) | 120 | 21 (17 gating) |
   | Replica outcomes (validation) | 56 | 20 |
   | Saved experiments recomputed on draws 0–99 | 224 | 65 |
   | Coupled new contrasts (hour−day, day−rm, hour−rm) | 172 | 72 |
   | Coupled saved contrasts | 56 | 22 |
   | Index-paired contrasts | 168 | 80 |

   The locked gating contrasts (hour−day and day−rm, excluding missing-token) number 94, of which 53 are met: p99 40/47, max 13/47. The gating p99 failures are:
   - outcomes: W2 within-day offered p99; W3 within-day output p99;
   - contrasts: W2 hour−day offered; W2 day−rm request and offered; W3 hour−day output; W3 day−rm output, request and offered.

   No token-p99 gating failure occurs outside W3 output, so the conclusions as stated are unchanged.
6. **Variance-check reporting scope.** "Three of 36 comparisons deviate by about 3 MCSE" refers to input and output only. `variance_check.csv` has 90 comparisons (5 measures × 3 experiments × 6 windows): 8 have |z| > 2 and 4 have |z| > 3. The two not previously reported are W3 random-minute requests (z −3.08) and offered (−3.35). See §3.
7. **Population-variance convention.** It is recorded in the Step 9 notes only; it is now added to the register. It has no effect on capacity.

**Post hoc decisions (all previously disclosed; listed together here):**
- the Gate D discontinuity rule (fixed after Gate C daily profiles were seen);
- the Step 8 burst-indicator ρ̄, between-day share, peak/non-peak ratio and peak-active metrics;
- the Step 8 W1 one-day exclusion and week top-ten choice;
- the Step 9 validator marginal rule (changed after a synthetic test, before empirical runs);
- the Step 9 engine-placement deviation from the proposal;
- including the matched 163,840 sensitivity in Gate D runs.

The regime boundary 11:29 was data-derived from B2 diagnostics before any B3 outcome.

### 3. R2 W3 analytic-vs-empirical variance review (existing `variance_check.csv` only)

Checks performed:
- **Definitions.** Real variance is identical across the three experiments in every window × measure.
- **Formula.** expected = real − within-block net covariance holds to 0 absolute error.
- **Random-minute identity.** Expected = Σ account variances (block width 20,160) holds to a relative error of 8 × 10⁻¹⁵.
- **Block widths.** They are correct (60 / 1,440 / 20,160).
- **Normalization.** Population variance is used for all quantities.
- **Scenario matching.** The replica is bit-identical to the saved random-minute draws.

No definitional, normalization, scenario-matching or arithmetic error was found.

One reporting refinement:
- **Random-minute deviation.** W3's random-minute deviation is negative in all five measures: input −2.23, output −2.98, requests −3.08, offered −3.35, missing −2.10. All five measures are moved by the same 100 permutation sets, so this is one correlated draw-set fluctuation, not five independent deviations.
- **Within-day deviation.** The W3 within-day deviation is confined to input (+3.16). Output, requests and offered are |z| ≤ 0.8.

With correlated measures, 90 comparisons, and the R1 case explained by heavy tails, chance remains plausible but is not established. **Status: unresolved.** It is not investigated further, because that would require additional draws. It does not bear on p99 results, since the identity is only an implementation check.

### 4. Does any finding undermine an existing empirical conclusion?

No:
- The 1,000 → 800 correction changes a total, not any checked file or estimate.
- The convergence recount leaves every stated failure and conclusion intact.
- The variance discrepancy concerns an implementation check that was otherwise exact.

The capacity-formula ambiguity and the unimplemented exceedance sensitivities do not affect existing results. Both must be settled before capacity modeling.

## Step 10A: observed service performance and inference-capacity calibration (December 6, 2026)

### Step 9B resolution (recorded as received)

- Step 9B (commit 6b6ebff) was reviewed and accepted.
- **Research inventory.** 1,400 run-level draw iterations (800 + 600) and 5,300 individual counterfactual scenario realizations (4,100 + 1,200). These totals exclude compatibility replicas and validation reproductions. Reused draw identities stay distinct from independent random-number realizations.
- **Kept as recorded.** The corrected convergence counts and the unresolved R2 W3 variance discrepancy stand. Neither is to be investigated further.
- **Approved capacity calculation order.** This approves the order only, not any throughput parameter, hardware or serving-resource model:
  1. joint serving-resource requirement for every minute;
  2. exact capacity order statistic under the strict exceedance criterion;
  3. smallest integer replica fleet satisfying it;
  4. steps 1–3 independently for the real workload and every randomized draw;
  5. mean and distribution of randomized fleet requirements;
  6. real − randomized fleet difference.
- **Reporting rules.** Continuous replica-equivalent and integer requirements are reported separately. The continuous difference is never rounded, and capacity is never sized from averaged vectors.
- **Exceedance thresholds.** The primary criterion stays at < 1% of minutes. The 0.1% and 5% thresholds are proposed Step 10B secondary sensitivities with separate precision checks; they are not computed in Step 10A.

### 2.3 Prospective latency-diagnostic definitions (written and committed before any latency result was computed)

- **Authorization.** This is a narrowly scoped read-only exception to the request-level reread restriction: the immutable local sources of R1, R3 and R4. R2 W1–W3 are included only under the cost rule below.
- **Prohibited.** No source modification, filtering regeneration, randomization, request-level derivative, per-instance or concurrency analysis.
- **Implementation.** `src/latency_diagnostics.py` (tests: `tests/test_latency_diagnostics.py`), runner `scripts/run_step_10a_latency.py`.
  - **Scan.** One DuckDB scan per source block (GROUPING SETS).
  - **Outputs.** Small count tables only, in `outputs/step_10a_latency/` (Git-excluded).
  - **Conservation checks** per block:
    - scoped row count = offered derivative sum;
    - primary-included count = primary derivative request count;
    - every grouping set sums to the scoped row count.
- **Scope.** Exact chute, rehash round and half-open `started_at` window, as in Steps 2/5/6.
  - R1: chute `154ad01c-…`, round 1, [01-29, 02-12).
  - R3: round 3, [06-21, 07-05).
  - R4: chute `0df3133d-…` (TEE-labeled), round 4, [09-20, 10-04).
  - R2 W1/W2/W3: round 2, [03-21, 04-04), [04-04, 04-18), [04-18, 05-02), from the six round-2 blocks.
- **Populations.**
  - Offered: every scoped row, all `function_name` values.
  - Primary recorded-token workload: the unchanged B2 `included` predicate at the 131,072 cap.
  - Every other row keeps its B2 exclusion reason (invalid account, missing `it`/`ot`, non-finite, negative, non-integer, input above cap).
- **Streaming class.**
  - `stream`: `chat_stream`, `completion_stream`.
  - `nonstream`: `chat`, `completion`.
  - `other`: everything else, e.g. `get_models`.
- **Prompt-length buckets (`it`).** 0–1,023; 1,024–4,095; 4,096–16,383; 16,384–32,767; 32,768–65,535; 65,536–131,072; >131,072 (excluded rows only); unavailable.
- **Output-length buckets (`ot`).** 0; 1; 2–63; 64–255; 256–1,023; 1,024–4,095; ≥4,096; unavailable.
- **Measurement validity.**
  - **TTFT.** Valid if non-null, finite and ≥ 0. Zero is valid but counted separately. Negative and non-finite are counted as invalid.
  - **Invocation duration.** `completed_at − started_at`, in microseconds converted to seconds. Valid if non-null and ≥ 0; zero is counted.
  - **Consistency** (both valid). `ttft > duration` is counted as inconsistent, and the excess is histogrammed.
  - **Units.** TTFT is treated as seconds pending the semantics review. The consistency rate is reported as a check, not a proof.
- **TPOT proxy.** `((completed_at − started_at) − ttft) / (ot − 1)`.
  - **Eligibility checks**, in order: stream class; primary workload; valid duration; valid TTFT; consistent; `ot > 1`. The first failed check is recorded for every row.
  - **No adjustment.** No clipping and no imputation.
  - **Non-streaming rows** enter only the duration diagnostics.
- **Demand conditions.** These come from the existing primary account-minute derivatives. Minutes of the complete 20,160-minute grid (zeros included) are ranked by real aggregate primary input tokens. This is the primary ranking; output tokens give a secondary ranking. Larger values rank first, and ties go to the earlier minute, as before.
  - high = busiest 1% (ranks 1–202);
  - ordinary = middle 50% (ranks 5,041–15,120);
  - relatively low = bottom 10% (ranks 18,145–20,160);
  - other = the remainder.

  A request takes the band of its start minute. Relatively low aggregate demand does not establish uncongested serving.
- **Missingness denominators.**
  - Availability is reported over the complete offered population, by class, exclusion reason, length bucket and band.
  - TTFT availability is reported among streaming rows.
  - Duration availability is reported among all rows.
  - Availability is also reported conditional on token availability (included / missing tokens / other exclusions) and on demand band.
- **Quantiles.** Fixed log-binned histograms with bin `floor(100·log10 x)` (width 10^0.01, i.e. 2.33%) and a separate zero bin. They are mergeable across blocks.
  - **Rule.** Quantile q = ascending order statistic x_(ceil(qn)), located to its bin. The bin's upper edge is reported; the exact value lies within 2.3% below it.
  - **Reported quantiles.** p50, p90, p95, p99.
  - **Small cells.** Cells with n < 100 are flagged; their p99 is the maximum bin.
- **Length-matched comparison.** Comparisons are made cell by cell (prompt bucket for TTFT; prompt × output bucket for duration and TPOT). Direct standardization reweights each window's cell histograms to R1's primary-workload cell composition. The dropped reference weight is reported. This is descriptive only, not causal.
- **Resources and safeguards.**
  - **Safeguards.** AC power; ≥ 2.5 GiB available memory before each block; pressure not critical; ≥ 40 GB free disk; no duplicate job; DuckDB 1 thread, 2 GB memory, 30 GB temp; RSS review at 4 GiB and hard stop at 6 GiB; 2 h per-block timeout.
  - **Expected cost.** R1 is 1.69 GB / 103M rows, about 5–20 min; R3 0.41 GB; R4 0.23 GB. Peak RSS ≤ 2.5 GiB is expected, with little temp.
  - **R2 cost rule.** R2 (3.58 GB, 225M rows) is run only if the measured R1+R3+R4 throughput projects ≤ 30 min for R2 and peak RSS stayed ≤ 3 GiB. Otherwise it is not run.
- **R4 pooling.** R4 is reported separately and never pooled with R1/R3.

### 2.1 Measurement semantics (primary-source review, December 6, 2026)

**Sources.**
- Paper: arXiv 2608.13573 (HTML).
- Dataset card: `harvardMadsys/chutes_metadata`.
- Workload repo: `HarvardMadSys/chutes_workload` @ `dad9a64`.
- `chutesai/chutes-api` history: `a434534` (2025-04-11), `974ab21` and `bd9e6b2` (both 2025-10-20), HEAD `3b5609f`.
- Verified directly by me: the commit dates and messages; at `bd9e6b2`, the `started_at = CURRENT_TIMESTAMP - make_interval(secs => :duration)` insert, the TTFT computation `round(time.time() - started_at, 3)`, and the comment "this is a different started_at from global request started_at"; the paper's trace period "2025-04-11 to 2026-04-12".
- The remaining code reading is a delegated review. It is reported as inference from code, not as documented semantics.

| Field | Documented | Inferred from API code (historical deployment unverified) | Unresolved |
|---|---|---|---|
| `started_at` | "Start timestamp" / "Request start time"; normalized to elapsed time from the trace's first request | Before 2025-10-20 ("regime A"): DB time of the per-attempt insert, after auth and target selection, just before dispatch to the instance. From 2025-10-20 ("regime B"): write time minus the per-attempt duration. Not API receipt in either regime | Per-attempt vs parent invocation id; how retries appear; source table |
| `completed_at` | "Completion timestamp" | DB time of the record update/write after the API finished relaying the response (streaming: after the last chunk is yielded; non-streaming: before the JSON response is sent). Not engine finish, not confirmed client delivery. Errors normally also set it (with an unreleased `error_message`). Null most plausibly means the update never ran (regime A) | Whether failed attempts are in the release |
| `ttft` | "Time to first token in seconds" | Seconds, rounded to 1 ms, measured at the API on the first content chunk; streaming LLM paths only (null for non-streaming). Regime A: from just before the POST to the instance, so it includes network, instance queueing and prefill, and excludes API-side routing. Regime B: from API handler entry, so it also includes target selection, capacity waits and earlier failed attempts, and can exceed `completed_at − started_at` | Whether the authors corrected for the change |
| `it`, `ot` | "Input/Output token count" | Engine-reported usage within plausibility bounds of API estimates, otherwise estimates (chunk counts, re-tokenization). Early streaming `it` = min(claimed, estimate) | Share estimated vs engine-reported |

**Units and validity in the data.** TTFT and timestamp differences are both treated as seconds; this is documented for TTFT and consistent with every window. The data show:
- Every primary-workload streaming row has a valid TTFT (100.000% in all six windows).
- No non-streaming row has a TTFT, and no TTFT is zero, negative or non-finite.
- No duration is negative, and no primary-workload row lacks `completed_at`.
- TTFT exceeds duration in 225 (R1), 329 (R3), 22–149 (R2) rows, but in **18,465 (R4)** rows (0.15% of R4 streaming primary rows, with a median excess of 0.08 s). This R4 pattern matches the regime-B change of origin.

**Window placement (inference, not established).** If normalized 1970-01-01 corresponds to the trace's first request (2025-04-11), the 2025-10-20 change falls at about normalized 1970-07-12. R1, R2 and R3 (ending 07-05) would then be in regime A and R4 in regime B. This rests on two unverified assumptions: the normalization origin, and that the deployed code matched the Git history. R4 latency is therefore not comparable with R1/R3 on measurement grounds alone, independent of hardware or configuration.

**TPOT proxy interpretation.** In regime A, `(duration − ttft)/(ot − 1)` is an average per-token time after the first token, measured at the API. It includes generation, inter-chunk network delay and request finalization up to the DB update, but not client delivery. It cannot show individual stalls and is not inter-token latency. Token counts may be estimates. In R4 (if regime B), the numerator mixes origins: the TTFT origin is earlier, so the proxy is biased low, but not in a known way.

### 2.2–2.4 Observed latency results (`outputs/step_10a_latency/analysis/`; one pass, 2–26 s per block, peak RSS 0.22 GiB, no temp; all conservation checks passed)

**R2 included.** The measured cost for R1+R3+R4 (39 s in total) projected about 1 min for R2, inside the predeclared 30-minute rule. The same implementation was run on R2; no R2-specific diagnostics were added.

**Measurement availability (offered population).**

| Window | Offered | Streaming share | Missing-token rows | `completed_at` missing (all rows) | Missing-token rows without `completed_at` | Missing-token streaming rows with TTFT |
|---|---:|---:|---:|---:|---:|---:|
| R1 | 103,445,671 | 70.0% | 4.46% | 3.10% | 69.3% | 0 |
| R3 | 26,297,193 | 90.6% | 4.38% | 2.48% | 56.6% | 0 |
| R4 | 13,979,858 | 87.5% | 0.62% | 0 | 0 | 0 |
| R2 W1 | 109,893,485 | 89.4% | 14.77% | 7.10% | 48.0% | 0 |
| R2 W2 | 59,512,765 | 97.3% | 5.74% | 4.66% | 81.2% | 0 |
| R2 W3 | 55,513,649 | 95.8% | 4.91% | 4.13% | 84.2% | 0 |

- **Availability conditional on token availability.** Recorded-token streaming rows always have TTFT and duration. Missing-token rows never have TTFT, and often lack `completed_at`. Those that have it are mostly sub-second: R1 duration p50 0.52 s, p95 5.1 s; R2 W1 p50 0.81 s. They are failed-looking invocations that delivered no recorded first token. They are excluded from the generation-speed distributions but remain part of delivered service: in R1, 5.6% of offered streaming invocations (4.08M of 72.4M) delivered no recorded first token.
- **Availability conditional on demand band.** The missing-token share is higher in the relatively low input-ranked band (R1 9.5%, R3 8.1%, R4 2.6%) than in the high band (2.6% / 3.9% / 0.3%). By construction, missing-token rows add no recorded input, so this is partly mechanical. TTFT availability among recorded-token streaming rows is 100% in every band.
- **Excluded inputs above the cap** (R1 66,123 rows) have TTFTs, reported separately.

**TTFT (s), streaming primary workload: p50 / p90 / p95 / p99.**

| Prompt tokens | R1 | R3 | R4 (separate) | R2 W1 | R2 W2 | R2 W3 |
|---|---|---|---|---|---|---|
| all | 1.91 / 7.24 / 10.5 / 24.5 | 1.20 / 2.95 / 4.37 / 10.5 | 1.78 / 4.27 / 6.31 / 13.5 | 3.09 / 9.33 / 12.9 / 24.5 | 2.24 / 7.41 / 10.5 / 20.9 | 1.35 / 5.25 / 7.59 / 15.1 |
| 0–1,023 | 0.58 / 2.00 / 3.72 / 10.5 | 0.69 / 1.48 / 2.14 / 4.47 | 1.12 / 2.34 / 3.24 / 5.25 | 0.74 / 3.80 / 5.25 / 12.6 | 0.71 / 2.63 / 3.63 / 6.46 | 0.71 / 1.91 / 3.02 / 5.01 |
| 1,024–4,095 | 1.00 / 3.47 / 5.62 / 15.5 | 0.81 / 1.86 / 2.75 / 6.61 | 1.26 / 3.02 / 4.57 / 11.5 | 1.48 / 6.03 / 8.51 / 18.6 | 1.15 / 3.98 / 5.50 / 10.5 | 0.89 / 2.88 / 4.47 / 8.13 |
| 4,096–16,383 | 2.34 / 6.17 / 8.32 / 17.8 | 1.26 / 2.51 / 3.55 / 8.71 | 1.78 / 3.63 / 5.37 / 12.6 | 3.39 / 8.32 / 11.2 / 20.9 | 2.57 / 6.46 / 8.51 / 14.8 | 1.45 / 4.90 / 6.76 / 12.0 |
| 16,384–32,767 | 5.89 / 11.5 / 14.5 / 25.1 | 2.29 / 3.80 / 5.01 / 11.0 | 2.82 / 4.79 / 6.61 / 14.1 | 6.46 / 12.6 / 15.9 / 25.7 | 5.75 / 11.0 / 13.8 / 22.9 | 2.57 / 8.71 / 11.2 / 19.1 |
| 32,768–65,535 | 11.8 / 24.0 / 28.8 / 42.7 | 3.98 / 6.46 / 7.94 / 14.8 | 4.57 / 7.08 / 8.71 / 16.6 | 11.5 / 20.9 / 24.5 / 35.5 | 10.5 / 19.1 / 23.4 / 35.5 | 4.79 / 15.1 / 19.1 / 30.2 |
| 65,536–131,072 | 22.9 / 51.3 / 63.1 / 83.2 | 8.51 / 14.8 / 16.6 / 29.5 | 9.33 / 14.8 / 16.2 / 24.0 | 21.9 / 37.2 / 42.7 / 56.2 | 20.0 / 35.5 / 41.7 / 60.3 | 10.0 / 27.5 / 33.9 / 50.1 |

Request counts: R1 68.2M (4–16k prompts are 61% of them), R3 22.7M, R4 12.2M. Every cell has n ≥ 1,000. Full tables are in `tables.md`.

**TPOT proxy (ms/token), eligible streaming primary workload: p50 / p90 / p95 / p99.**
- R1: 32 / 56 / 72 / 145 (n 66.4M)
- R3: 20 / 36 / 50 / 110 (22.7M)
- R4: 60 / 105 / 132 / 240 (12.2M; regime-B caveat)
- R2 W1: 60 / 123 / 155 / 234
- R2 W2: 25 / 58 / 78 / 155
- R2 W3: 25 / 56 / 74 / 151

Within each window, the proxy depends weakly on prompt length (R1 p50 32–35 ms across buckets). Its tail is wide for outputs of 2–63 tokens, where fixed finalization overhead dominates (R1 p95 316 ms).

**Exclusions** (R1 / R3 / R4):
- `ot ≤ 1`: 1,882,413 / 8,514 / 556;
- `ttft > duration`: 225 / 329 / 18,465;
- invalid TTFT: 5 / 0 / 1.

Nothing was clipped.

**Invocation duration, primary workload (p50 / p95, s).**

| Window | Streaming | Non-streaming |
|---|---|---|
| R1 | 12.9 / 37.2 | 20.0 / 56.2 |
| R3 | 8.1 / 21.9 | 8.7 / 26.9 |
| R4 | 22.4 / 58.9 | 22.9 / 67.6 |

Duration is dominated by output length; for R1 streaming, outputs of 256–1,023 tokens have p50 15.9 s. Tables by input and output bucket are in `tables.md`.

**Demand bands.** The busiest 1% of minutes by real input tokens do **not** show worse latency:
- R1 high / ordinary / low TTFT p95: 8.7 / 11.0 / 12.3 s;
- R1 TPOT p50: 22 / 34 / 36 ms;
- R3 TTFT p95: 5.3 / 4.3 / 4.2 s;
- R4 TTFT p95: 6.9 / 6.2 / 6.8 s.

The R4 relatively-low band has a much slower TPOT (p50 91 ms) and longer durations. Composition differs by band, since peaks are driven by particular accounts and request mixes. This is descriptive only. It shows neither that the service was uncongested in the busiest minutes nor that it was congested in quiet ones.

**Length-standardized to R1's composition** (direct standardization; 0 reference weight dropped):

| Window | TTFT p50 / p90 / p95 / p99 (s) | TPOT p50 / p90 / p95 / p99 (ms) | Duration p50 / p95 (s) |
|---|---|---|---|
| R1 | 1.91 / 7.24 / 10.5 / 24.5 | 32 / 56 / 72 / 145 | 12.9 / 37.2 |
| R3 | 1.20 / 2.88 / 4.17 / 9.77 | 20 / 36 / 49 / 107 | 7.9 / 21.9 |
| R4 | 1.70 / 3.98 / 5.89 / 12.9 | 60 / 105 / 135 / 240 | 21.4 / 57.5 |

Length composition does not explain the R1–R3 difference: R3 is faster in every length cell. The same chute identifier does not establish identical hardware, replica count, engine, batching or caching. The difference cannot be attributed to traffic, and no causal claim is made. R4 has faster TTFT than R1 but about 2–3× slower TPOT than R3. It is under a different, likely regime-B, measurement and a different (TEE-labeled) chute. No TEE or encryption overhead is inferred.

### 3. Prospective service-level objective (documented before any benchmark review)

These are hypothetical objectives for modeled infrastructure, **not historical Chutes SLAs**. Three things are kept apart:
1. **Observed delivered performance** (tables above): R1 is the slowest and R3 the fastest of the same-chute windows.
2. **Observed performance in relatively low-demand minutes:** no better than in other minutes, so it is not an uncongested reference.
3. **The prospective objective**, which follows.

**Reference objective S0.** It applies per streaming primary-workload request; non-streaming requests are assumed to need the same prefill and generation speeds.
- **TTFT ≤ 2.0 s + L_in / 8,000 s**, where L_in is the recorded input tokens. Deadlines: 2.1 s at 1k, 2.5 s at 4k, 4.0 s at 16k, 6.1 s at 32k, 10.2 s at 64k, 18.4 s at 131k.
  - The 2 s intercept equals the MLPerf Inference DeepSeek-R1 Server TTFT bound (`deepseek-r1.Server.ttft_latency = 2000` ms at the 99th percentile, from `mlcommons/inference` `loadgen/mlperf.conf`, read December 6, 2026). MLPerf's Server percentile is 99; ours is 95, as set out below.
  - The slope is informed by how R3's p50 and p95 TTFT grow with prompt length, roughly 6,000–11,000 prompt tokens/s per request.
  - R3's observed p95 sits near this frontier for prompts ≥ 4k. R3 misses it for prompts under 4k (p95 2.1–2.8 s), and R1 misses it everywhere. The objective is therefore stricter than R1's delivered service and close to R3's.
- **TPOT proxy ≤ 50 ms/token**, a per-request average after the first token: at least 20 tokens/s per stream, faster than reading speed. This is R3's observed p95. It is looser than the MLPerf DeepSeek-R1 Server bound (TPOT 80 ms at p99, which is stricter in percentile) and far looser than the MLPerf Interactive bound (15 ms).
- **Attainment.** At least **95% of streaming primary requests meet both bounds jointly.** Joint means per request, not separate marginal percentiles.
  - 95% rather than 99% because the trace shows heavy latency tails that include network, client and finalization effects, and failed-looking invocations a provisioning model cannot represent.
  - 95% rather than 90% because tails are what capacity planning protects.
  - 95% is a modeling convention, not an observed or industry-verified requirement.
- **Prompt-length dependence is necessary.** Observed TTFT rises 10–40× from the shortest to the longest bucket in every window. A fixed 2 s deadline for 100k-token prompts would be infeasible without prompt-specific capacity.

**Sensitivities.** There are only two.
- **S− (strict):** TTFT ≤ 1.0 s + L_in / 16,000; TPOT ≤ 30 ms (≥ 33 tokens/s).
- **S+ (relaxed):** TTFT ≤ 3.0 s + L_in / 4,000; TPOT ≤ 80 ms. The TPOT matches the MLPerf DeepSeek-R1 Server bound.

The same objective applies to every hypothetical hardware configuration. Objectives are not revised after benchmark review.

**Limitations.**
- Observed traffic cannot be scored against S0 jointly from these histograms (TTFT and TPOT are histogrammed separately).
- The TPOT proxy's semantics (API-side, including finalization) differ from benchmark TPOT (engine or client side). Any benchmark comparison must account for that.
- Cache state is unknown, so `L_in` is recorded, not uncached, prefill.

### 4. Serving-benchmark evidence (bounded review; 10 of 10 permitted new sources used)

**Inputs reviewed first.** The project's existing evidence (`reference/datasets.md`, `reference/chutes-project.md`):
- MLPerf DeepSeek-R1 results on VR200/GB300 systems;
- a SemiAnalysis-reported "H200 delivers 326 tok/s/GPU" margin illustration;
- InferenceX v2, which per its authors uses "completely random tokens", single-turn;
- vLLM Llama-3.1-8B single-GPU results.

None is an SLO-qualified DeepSeek-V3-on-H200 measurement. The 10 new sources (S1–S10) were reviewed by a delegated agent.

**Verification.** I directly re-verified:
- the MLPerf DeepSeek-R1 Server limits (`ttft_latency = 2000`, `tpot_latency = 80`, Server percentile 99; `mlcommons/inference` `loadgen/mlperf.conf`);
- the GPUStack H200 page's saturation figures (e.g. "Total TPS: 16096.80", mean TPOT 107.91–802.48 ms).

All other figures are as reported by the delegated review and not re-verified.

| # | Source (date) | Model / precision | Hardware / engine | Workload / load | Reported performance | Class |
|---|---|---|---|---|---|---|
| S1 | SGLang PR #2738 (Jan 2025), https://github.com/sgl-project/sglang/pull/2738/files | DeepSeek-V3, FP8 / BF16 | 8×H200 TP8; 2×8 H200 TP16 over 400 Gb/s IB; SGLang v0.4.1 | Random fixed 1,024 in / 1,024 out; 1–8 req/s; duration not reported | Output 773–2,864 tok/s per node. **Medians only:** TTFT 0.56–1.36 s; TPOT 144 ms (1 req/s) to 676 ms (8 req/s). 2-node TTFT median 56.8 s at 1 req/s | D |
| S2 | Verda/DataCrunch blog (Jan 8, 2025) | Same data as S1 | Same | Same | Same; authors call it approximate, without H200-aware kernel tuning | D (not independent) |
| S3 | ionstream report (Mar 2025) | DeepSeek-V3, precision not reported | 8×H200 TP8 + DP-attention; SGLang v0.4.2 | Random 1,024/1,024; 1–8 req/s | Output 608–2,398 tok/s; median TPOT 229–511 ms | D |
| S4 | GPUStack H200 performance lab (date not reported), https://docs.gpustack.ai/2.0/performance-lab/deepseek-r1/h200/ | DeepSeek-R1-0528 (V3-architecture proxy) | 8×H200; vLLM 0.11.0, SGLang 0.5.3, TRT-LLM 1.0.0 | **Burst** (all prompts at once; no offered rate); ShareGPT and random 128–32k-token prompts | ~16k total tok/s per node; mean TPOT 108–802 ms. Reported (not re-verified): long-prompt median TTFT 61–98 s; ~20 s median TTFT in TRT-LLM ShareGPT and vLLM 128-token runs. One concurrency-4 run meets low-load latency (TPOT p99 22.7 ms) at 197 output tok/s | C (the concurrency-4 row is D) |
| S5 | vLLM blog (Dec 17, 2025) | DeepSeek V3/R1 | Multi-node wide-EP H200, IB | Not reported | "2.2k tokens/s per H200 GPU"; no latency | D |
| S6 | InferenceX R1-on-H200 page (runs Dec 2025 – Oct 2026; marked "Unofficial Deployment") | DeepSeek-R1, FP8 | GPUs per configuration not reported (some disaggregated or multi-node); SGLang / TRT-LLM / Dynamo | Fixed 8k in / 1k out; closed-loop concurrency sweep | tok/s per GPU at a per-user speed target: 1,540 @ 30, 1,196 @ 50, 909 @ 75 tok/s/user; no TTFT constraint; statistic (median or mean) not reported | B (weak; unverified source) |
| S7 | MLCommons DeepSeek-R1 benchmark (Sep 9, 2025) | DeepSeek-R1 | Benchmark definition only | Reasoning datasets; mean ~800 in / 3,880 out | Server: p99 TTFT ≤ 2 s and p99 TPOT ≤ 80 ms (verified in `mlperf.conf`) | — (definition) |
| S8 | NVIDIA inference-performance page (cites MLPerf v6.1) | DeepSeek-R1 | 8×B200-SXM-180GB | MLPerf Server (Poisson) | "56,121 tokens/sec" Server, meeting the MLPerf p99 limits | B (wrong GPU; reasoning workload) |
| S9 | TensorRT-LLM perf overview (Sep 2025) | No DeepSeek data | — | — | — | D |
| S10 | SGLang `benchmark/deepseek_v3/README.md` | Deployment guidance only | 8×H200 single node supported; H100 needs 2 nodes | — | No results | D |

**Acceptance decisions** (objective S0 is unchanged):
- **No source is class A.** No source reports per-request joint TTFT + TPOT attainment for DeepSeek-V3/R1 on 8×H200 at a sustained open-loop offered rate with a mixed 1k–16k-token prompt distribution.
- **Every H200 result with an offered rate (S1–S3) fails the TPOT bound at the median**, even at 1 req/s.
- **The H200 long-prompt results (S4) are burst saturation tests.**
  - They are the "~20 s median TTFT" evidence. Their aggregate throughput (~16k tok/s per node) is achieved under overload, with mean TPOT 108–802 ms.
  - This is not sustainable interactive capacity, and adding standalone prefill and decode maxima would be invalid.
  - Raising throughput visibly degrades per-user speed: mean TPOT 352 → 802 ms as total tok/s rises 5.9k → 20.4k.
- **Rejected as calibration sources: S6 and S8.**
  - S6 needs six extrapolations (R1→V3-0324; fixed 8k/1k→trace lengths; unstated per-user statistic→p95; no TTFT rule; closed-loop→offered rate; unknown GPUs per replica), and its host is an unofficial mirror.
  - S8 is on B200; no hardware multiplier is allowed. Its reasoning workload has about the inverse input/output mix of the trace. Its flat 2 s TTFT and 80 ms TPOT at p99 are marginal, not joint.
- **Confidential computing.** No relevant controlled confidential-computing benchmark was reviewed (the budget was exhausted). None is needed: there is no TEE capacity model (§4.2).

### 5. Hardware evidence and hypothetical configurations

- **Metadata (verified locally).** The pinned `chute_models.parquet` (dataset revision `85722e69…`, SHA-256 `13a15bcf…`) lists `supported_gpus = ['h200']` for both `154ad01c-…` (DeepSeek-V3-0324) and `0df3133d-…` (DeepSeek-V3-0324-TEE).
  - This is configured eligibility, not verified placement. Per the node-selector docs, `include` restricts "considered" GPU types, and the miner chooses the hardware.
  - The paper-repo CSV's only commit (2026-08-31) is after the trace ends, and no capture date is documented. It is not evidence of historical hardware.
- **`gpu_count_history`.** One read-only request returned about 20k `{chute_id, gpu_count}` rows with no timestamps: the latest value only, `gpu_count: 8` for both chutes. It is not a history.
- **H200 (reference configuration).** One replica = 8×H200 (8 × 141 GB = 1,128 GB) in one NVLink node, native FP8 weights (checkpoint ≈ 685–690 GB, delegated, not re-verified).
  - That leaves about 400 GB for KV cache and runtime. MLA KV is about 70 KB per token in BF16 (about 0.56 GB per 8k-token request), derived from model-config values (unverified).
  - Engines: SGLang or vLLM (TP8 with DP-attention or EP) or TRT-LLM.
  - **Weights fitting does not establish SLO-qualified throughput.** No qualifying throughput exists (§4).
- **B200.** 8×B200 runs FP8 V3/R1 (SGLang docs; MLPerf). It is plausible as a scenario, but its only latency-qualified evidence (S8) uses a mismatched workload. Not proposed.
- **H100.** 8×80 GB cannot hold the FP8 weights with workable KV; two nodes (16 GPUs) over IB are needed, and naive TP16 degraded severely in S1. Not proposed.
- **Historical uncertainty.** It is preserved: R4's model revision, FP8, TEE implementation, hardware, engine and context enforcement are all unknown.

### 6. What the trace supports

The saved joint minute vectors attribute each invocation's recorded `it` and `ot` to its start minute: **arrival-attributed recorded demand**, not GPU execution. Limitations:
- **Timing inside and beyond the minute.** Sub-minute bursts are invisible. Queueing shifts work later. Decode extends beyond the arrival minute (median streaming duration 8–22 s; long outputs run for minutes).
- **Work per token is not constant.** Prefill and attention cost grow with context. Batching and concurrency set per-token cost. KV-cache pressure depends on concurrent context, not on minute totals.
- **Caching.** Prefix caching is unknown. `ct` is null everywhere and is not zero. No cache fraction is estimated from TTFT, because queueing, hardware, batching, prompt length and engine confound it.
- **Missing demand.** Missing-token invocations (0.6–14.8% of offered) are absent from the recorded workload.
- **Changing composition.** Workload composition changes across and within windows.
- **Same totals, different latency.** Two workloads with identical minute totals can have very different request-level latency.

Even with latency-qualified throughput, a minute-level fleet would be a **conditional arrival-demand capacity approximation**. It would not demonstrate request-level SLO attainment, and no execution schedule or GPU saturation can be inferred.

**Cache treatment.** Effective uncached prefill is (1 − c)·I_t, where c is an assumed cached-input fraction. Proposed sensitivities are c ∈ {0, 0.5}. This scalar does not capture cache memory, eviction or management cost.

### 7. Joint-workload model (recommendation)

- **A. Relative joint-workload index** W_t = (1 − c)·I_t + r·O_t, in index tokens per minute.
  - **Parameters:** c, and r = the relative serving cost of an output token versus an uncached input token. No absolute rate is needed.
  - **What it is not:** a calibrated execution model. Similar marginal input and output contrasts need not imply similar W contrasts, because the peaks differ.
  - **Grid (prospective, small):** c ∈ {0, 0.5} × r ∈ {3, 10, 30}. The r values span the plausible order of magnitude for decode-bound MoE serving. The input-only and output-only limits are already reported as the marginal results.
  - **Reporting rule:** if the conclusions are stable across the 6 grid points, report that briefly. No further scenarios.
- **B. Shared-resource additive work.** Replica need x_t = (1 − c)·I_t / (60·P) + O_t / (60·D), with P and D the SLO-qualified sustainable prefill and decode rates *when operated jointly*.
  - This is exactly A with r = P/D, scaled by 1/(60·P). It adds only an absolute scale and integer effects.
  - It needs a joint mixed-workload SLO measurement (§4: unavailable). It must not be built from standalone maxima.
- **C. Separate prefill/decode pools.** These need a disaggregated-serving architecture and evidence for it (not available). Sizing each pool by its own marginal p99 does not establish the joint exceedance criterion. Not recommended.
- **D. Mixed-workload feasible region.** This needs direct mixed throughput–latency measurements (not available). Not recommended.
- **Recommendation:** **A**, as the relative model and the fallback. **B** only if the minimum measurement in §11 is ever made and approved.

### 8. Fleet-sizing and exceedance methodology (prospective; nothing computed)

This follows the order of operations approved in the Step 9B resolution, for each window (six 14-day windows, plus the 42-day R2 run as complementary evidence) and each completed draw separately.

1. **Workload per minute.** W_t from the saved real or randomized joint vector, in tokens per minute. If calibrated (B), the replica-equivalent is x_t = W_t / (60 s × G), where G is SLO-qualified sustainable index throughput per replica in tokens/s.
   - A derating η is applied only if G is not already latency-qualified. Throughput measured at the SLO already embeds the latency headroom, so derating it again would double-count.
   - η is effective capacity derating, not physical GPU utilization.
2. **Continuous requirement.** C = the ascending order statistic x_(19959) of the 20,160 minutes, zero-demand minutes included. For 42 days: x_(59876) of 60,480. Zero-demand minutes count in n and never exceed.
3. **Integer fleet.** N = the smallest integer n with #{t : x_t > n} < 0.01·(number of minutes), i.e. ≤ 201 minutes for 14 days and ≤ 604 for 42 days. Equality x_t = n is not exceedance. This makes N = ceil(C) exactly. GPUs = N × GPUs per replica (8 in the H200 reference).
4. **Every workload separately.** Steps 1–3 are applied to the real workload and to every randomized draw. Capacity is never computed from an averaged vector. Compatibility replicas and validation reproductions are excluded.
5. **Summaries per experiment:**
   - real C and N;
   - mean, p5 / p50 / p95 and MCSE of the randomized C_d and N_d;
   - ΔC = C_real − mean(C_d), never rounded;
   - reduction ΔC / C_real;
   - real excess ΔC / mean(C_d);
   - ΔN = N_real − mean(N_d), the mean of integers;
   - matched per-draw differences for paired experiments, using the same pairing types as Step 7.
6. **Relative fallback (A).** The same steps in index units without the integer step. This reports W-p99 reductions and their pp contrasts; in A they are scale-free.
7. **Secondary sensitivities.** The 0.1% and 5% exceedance thresholds (x_(ceil(0.999n)), x_(ceil(0.95n))), each with its own precision assessment. Proposed for Step 10B only.

### 9. Convergence checks for the derived capacity statistic (prospective)

- **Why new checks.** Marginal token-p99 convergence does not establish convergence of C or N.
- **Continuous C (per grid point and experiment):**
  - the unchanged criterion: |mean₁₀₀ − mean₇₅| ≤ 1% of real C and MCSE ≤ 0.2% of real C;
  - for paired contrasts, scaled by real C;
  - reported at 25/50/75/100 draws (R1 at 200 under its own rule, reported descriptively).
- **Integer N:**
  - report the distribution of N_d and the share of draws whose N_d differs from the modal value;
  - the criterion is MCSE(mean N_d) ≤ max(0.1 replica, 0.2% of N_real);
  - when |ΔC| < 1 replica, flag the integer contrast as resolution-limited and interpret the continuous result.
- **On failure:** report and recommend draws. No automatic extension.

### 10. Counterfactuals in the infrastructure comparison

All six 14-day windows are carried forward, including near-zero and negative results; R2 42-day is complementary nonstationarity evidence.

- **Main presentation:**
  - whole-day rotation (the original descriptive alignment comparison);
  - within-day (daily-total-preserving);
  - within-hour (hourly-total-preserving);
  - random-minute (broader timing sensitivity).
- **Supporting:**
  - within-week (constrained cross-day);
  - top-10-fixed (concentration);
  - regime-preserving (nonstationarity).

None of these is a demand-management intervention or an economic bound, and no additive attribution across timescales is made.

### 11. Calibration decision: **C — insufficient evidence for credible absolute fleet sizing**

**Basis:**
- No benchmark is class A. The H200 evidence is either median-only and failing the TPOT bound, or burst saturation.
- The only latency-qualified sustained-rate result is on B200 with a reasoning workload.
- No source reports joint attainment.
- The trace measures API-side latency under unknown historical hardware and configuration, so it cannot itself calibrate per-replica capacity.

**Implication.** Sustainable throughput parameters are not invented, and absolute-throughput research stops here. Any absolute GPU count would rest on stacked extrapolations: model revision, hardware, workload mix, latency percentile, joint attainment, offered rate and cache state. It would look precise without being credible.

**Recommendation for completing the economics research:**
- Finish the memo with:
  - the established demand-alignment findings;
  - relative joint-workload requirements (model A, the 6-point grid, the approved capacity order applied in index units);
  - transparent conditional economics, expressed per unit of an explicitly hypothetical, user-supplied replica throughput G.
- In that per-G form, the alignment contrast scales as ΔW-p99 / G and integer effects are shown only illustratively.
- Absolute fleet sizes, dollars and MW stay out of the headline results.

**Minimum additional evidence that would change this decision.** This is not a recommendation to run it now; a paid run needs approval.
- One 8×H200 node, DeepSeek-V3-0324 FP8, one pinned engine.
- Open-loop Poisson arrivals with request lengths resampled from the trace's joint (L_in, L_out) distribution, and cold-cache prompts.
- A ladder of offered rates, each with ≥ 15–30 min steady state after warm-up.
- Per-request TTFT and average TPOT.
- The output: the highest offered rate at which ≥ 95% of requests jointly meet S0, with achieved rate equal to offered rate, no backlog growth and no errors. S−/S+ are re-scored from the same logs.
- A published equivalent would serve as well.

### 12. Outstanding questions for William Nixon (prioritized; not contacted; not blocking)

New in Step 10A, prioritized:
1. What exactly does `started_at` represent: API receipt, per-attempt insert before dispatch, or the reconstructed write time minus duration? Did this change on 2025-10-20 (chutes-api `bd9e6b2`)?
2. Does TTFT include API-side queueing, routing, retries and network? From which origin was it measured in each period?
3. What event defines `completed_at`: final chunk relayed, the DB write, or client delivery?
4. Can `(completed_at − started_at − ttft)/(ot − 1)` serve as a reasonable average TPOT proxy, and are `ot` counts engine-reported or estimated?
5. Which failed or interrupted requests lack latency fields? Are failed attempts present, and are they per-attempt or per-request rows?
6. When was the `supported_gpus` / `chute_models` metadata captured?
7. Did the hardware-eligibility constraints apply throughout the trace?
8. Were both selected chutes served only on H200 during the observation windows?
9. Are historical GPU types, GPU counts and serving configurations (engine, parallelism, batching, caching) available?
10. What is the calendar offset of normalized time zero? Is it the first request at 2025-04-11?

The nine earlier unresolved questions (Step 7 §13) are preserved unchanged.

### 13. Step 10A summary and stop

- **Observed facts:**
  - Latency fields are complete for recorded-token streaming requests and absent for missing-token invocations.
  - R3 is faster than R1 in every length cell (TTFT p95 4.4 vs 10.5 s; TPOT-proxy p50 20 vs 32 ms).
  - R4 is reported separately: TTFT p95 6.3 s, TPOT proxy 60 ms, and 18k TTFT > duration rows, consistent with a measurement-origin change.
  - The busiest minutes show no latency degradation.
- **Benchmark measurements:** none latency-qualified for H200.
- **Modeling assumptions:** the S0/S−/S+ service objectives, c, r, G, η.
- **Extrapolations:** none adopted.
- **Unresolved:**
  - the regime mapping;
  - the semantics questions in §12;
  - historical hardware;
  - the cache fraction.
- **Code:** latency code and tests are in Git. Generated latency profiles stay in the Git-excluded `outputs/step_10a_latency/`. No earlier artifact was modified.
- **Stopping here** for explicit approval before Step 10B.

## Step 10B: relative joint-workload capacity and final economic synthesis (December 6, 2026)

### Step 10A resolution (recorded as received)

- Step 10A was reviewed. **Decision C is accepted**: the evidence does not support credible absolute GPU fleet sizing. Absolute-throughput research stops; no sustainable service rate is invented.
- The observed latency findings, the prospective objective S0 (a hypothetical modeling requirement, not a verified historical SLA), the benchmark rejections and the hardware evidence are retained.
- Model A, W_t = (1 − c)·I_t + r·O_t, is approved with exactly c ∈ {0, 0.5} × r ∈ {3, 10, 30}. These are illustrative assumptions, not measured cache fractions or calibrated weights.
- This is the final planned quantitative stage.

### Locked Step 10B definitions (written and committed before any Step 10B result was computed)

- **Inputs.** Only the existing validated full-period joint (I_t, O_t) minute vectors: each window's real vector, every saved randomized draw, and the Step 9 within-day / within-hour draws. Step 9 random-minute compatibility replicas and validation reproductions are excluded. Each vector file's sha256 is checked against its draw `COMPLETE.json`; the Step 9 real vector must equal the saved real vector. Nothing is regenerated.
- **Order of operations** (Step 9B approval, index units, no integer step): W_t per minute from one joint vector → exact order statistic per workload → per draw independently → mean and distribution over draws → real − mean. Never from an averaged vector, never by combining marginal statistics.
- **Strict exceedance.** C is the smallest level with #{t : W_t > C} < α·n over all n minutes, zeros included; equality is not exceedance. This gives C = x_(k) with k = n − ceil(α·n) + 1:
  - n = 20,160: 0.1% → x_(20140); 1% → x_(19959); 5% → x_(19153);
  - n = 60,480 (R2 42 d): 0.1% → x_(60420); 1% → x_(59876); 5% → x_(57457).
  - Correction to Step 10A §8 item 7, which wrote the 5% statistic as x_(ceil(0.95n)) = x_(19152). That is one rank too low under the strict criterion, because 5% of 20,160 is an integer (1,008). The 1% and 0.1% indices are unaffected.
- **Effective weights.** W = (1 − c)·(I + r/(1 − c)·O), so the six points have effective output weights 3, 10, 30 (c = 0) and 6, 20, 60 (c = 0.5). Relative contrasts depend only on the effective weight. They therefore do not separately identify caching and output-token intensity.
- **Per outcome** (window × experiment × grid point × target): real C; mean, sd, p5/p50/p95, min/max of the per-draw C_d; MCSE; real − mean (index tokens/min); reduction = (real − mean)/real; real excess = (real − mean)/mean; share of draws ≥ real.
  - **Cap-sensitivity experiments** use the real 163,840-cap vector as their real.
  - **Paired contrasts** use the pairing types recorded in Steps 7 and 9 (coupled, matched, index-paired), scaled by the primary real C of the same grid point and target.
- **Draw bases.** All windows use draws 0–99. R1's matched comparisons with the Step 9 experiments use draws 0–99. R1's original saved experiments are also reported separately on all 200 draws.
- **Precision.** The unchanged B3 criterion is applied separately at each target: |mean₁₀₀ − mean₇₅| ≤ 1% of real C, and MCSE ≤ 0.2% of real C. Contrasts use the same scale. R1's 200-draw estimates use the round-1 documented rule (175 → 200), reported descriptively. Failures are reported; no draws are added.
- **Marginal comparison.** Input-only and output-only statistics come from the same vectors. Their 1% values must reproduce the saved per-draw p99 statistics exactly. They are used only to compare conclusions, never combined into a capacity.
- **Robustness rule.** The principal conclusions are robust if, across the six grid points:
  - each window's sign of the main-counterfactual reductions is unchanged;
  - the ordering of windows and of counterfactuals is substantially unchanged.

  If so, this is reported briefly and no further scenarios are searched.
- **Latency supplement.** Missing-TTFT shares by demand band come from the saved Step 10A count tables only.
- **Implementation.** `src/joint_capacity.py`, `tests/test_joint_capacity.py`, `scripts/analyze_step_10b_joint_capacity.py`. Outputs go to the Git-excluded `outputs/step_10b_joint_capacity/`. The Step 10A safeguards are retained: AC power, ≥ 2.5 GiB available, disk headroom, RSS review 4 GiB / stop 6 GiB.

### Step 10B execution (`outputs/step_10b_joint_capacity/`, Git-excluded; 21 s; peak RSS 0.38 GiB; AC power and resource gate passed before the run)

- **Inputs verified.** 1,400 draw vector files (R1 200 + 100 Step 9; R2 W1–W3, R3, R4 100 + 100 each; R2 42 d 100) matched their `COMPLETE.json` sha256. This equals the accepted 1,400 run-level draw iterations; compatibility replicas were excluded. Each Step 9 run's real vector is identical to the saved real vector.
- **Marginal cross-check.** 10,600 recomputed per-draw input/output 1% statistics equal the saved p99 statistics exactly. This confirms that the 1% statistic is the existing p99 and that the vectors were read correctly.
- **Nothing else touched.** No source scan, filtering, randomization or modification of earlier artifacts.
- `tables.md` holds every table below in full (all six grid points, three targets, all counterfactuals, contrasts and the R1 200-draw estimates). The CSVs hold every field, including sd, p5/p50/p95, min/max and the share of draws ≥ real.

### §1 Step 10A interpretation limits (clarified)

- **Missing TTFT** means that no first-token measurement was recorded. It does not establish that no first token was delivered.
- **The busy-minute latency finding is conditional on measurement availability.** Latency is observed only for requests with a recorded TTFT, which is effectively every recorded-token streaming request and no missing-token request. Failed-looking or token-less invocations, and anything not logged, are outside it, so selection could mask degradation in busy minutes.
- **Configuration and measurement comparability.** R1 and R3 share a chute identifier but are not verified to be identical serving configurations. R4 additionally has the possible regime-B timestamp/TTFT origin change, so its latency is not measurement-comparable.
- **Joint attainment of S0 is unavailable.** The saved count tables histogram TTFT and the TPOT proxy separately (`ttft_hist`, `tpot_hist`), with no per-request joint cell. Observed joint attainment for R1 or R3 therefore cannot be computed without a rescan, which was not done. S0 remains a hypothetical modeling requirement, not a verified historical SLA.
- **Missing TTFT by demand band.** Computed from the saved `availability` / `availability_band_out` count tables; denominators are streaming rows in the band.

  | Window | Input-ranked band | All streaming: TTFT missing | Recorded-token streaming | Missing-token streaming |
  |---|---|---:|---:|---:|
  | R1 | high / ordinary / low | 3.33% / 5.90% / 10.14% (of 0.98M / 36.1M / 5.59M) | 0 / 3 / 2 rows | 100% / 100% / 100% |
  | R3 | high / ordinary / low | 4.17% / 4.34% / 8.64% (of 0.30M / 11.9M / 2.00M) | 0 / 0 / 0 | 100% |
  | R4 | high / ordinary / low | 0.08% / 0.10% / 2.18% (of 0.15M / 6.18M / 0.91M) | 0 / 1 / 0 | 100% |
  | R2 W1 | high / ordinary / low | 9.08% / 19.84% / 9.76% | 0 / 0 / 0 | 100% |
  | R2 W2 | high / ordinary / low | 5.74% / 4.78% / 14.37% | 0 | 100% |
  | R2 W3 | high / ordinary / low | 4.97% / 4.32% / 12.07% | 4 / 2 / 0 | 100% |

  - **Pattern.** The busiest input-ranked minutes do not have a higher missing-TTFT share than ordinary minutes in R1, R3, R4 or R2 W1; R2 W2 and W3 are about 1 pp higher. Output-ranked bands are similar (`latency_bands.csv`). The low band's higher share is partly mechanical, since missing-token rows add no recorded input.
  - **Correction of precision.** Step 10A's "100.000%" TTFT availability among recorded-token streaming rows is a rounded figure. A handful of rows lack it: R1 5, R4 1, R2 W3 6. These are the "invalid TTFT" rows, which are stored as missing.

### §2–5 Joint-workload capacity results (1% primary; draws 0–99; reduction = (real − mean)/real)

**Real capacity scale (c0_r10, index tokens/min):**

| Window | Value |
|---|---:|
| R1 | 76.46M |
| R2 W1 | 83.76M |
| R2 W2 | 46.02M |
| R2 W3 | 41.75M |
| R3 | 21.06M |
| R4 | 13.13M |
| R2 42 d | 82.05M |

**Main counterfactuals, reduction % of real at 1%. Range across the six grid points [c0_r10 value]:**

| Window | Whole-day | Within-day | Within-hour | Random-minute | Marginal input / output, whole-day |
|---|---|---|---|---|---|
| R1 | 18.49–19.34 [18.60] | 4.03–5.97 [4.61] | 0.24–1.19 [0.61] | 20.21–22.53 [21.11] | 19.73 / 20.66 |
| R2 W1 | 5.05–7.01 [6.40] | 1.59–1.76 [1.59] | −0.21 to −0.04 [−0.07] | 5.21–7.73 [6.95] | 7.66 / 3.49 |
| R2 W2 | −3.76 to −2.39 [−2.77] | 0.15–0.49 [0.34] | −0.14 to 0.03 [−0.04] | −3.28 to −1.69 [−2.11] | −2.21 / −4.02 |
| R2 W3 | −3.24 to −1.01 [−1.01]† | −3.52 to −0.94 [−1.47]† | −1.84 to −0.16 [−0.56] | −3.43 to −0.37 [−0.57]† | −1.65 / −3.05 |
| R3 | 1.99–3.23 [2.88] | 6.35–8.35 [7.88] | −0.16 to 0.02 [−0.11] | 8.01–10.50 [9.96] | 3.39 / 1.49 |
| R4 | 5.89–6.06 [5.94] | 11.34–12.37 [12.20] | −0.40 to −0.21 [−0.40] | 12.88–14.15 [13.99] | 5.89 / 5.56 |
| R2 42 d | 25.44–28.79 [27.78] | — | — | — | 29.35 / 23.33 |

† = the precision criterion fails at some grid points (see Precision below).

- **MCSEs** are 0.005–0.29% of real C. Per-cell MCSE and p5–p95 are in `tables.md`.
- **Real − mean, whole-day, c0_r10** (index tokens/min; ÷ 60 gives index tokens/s):

  | Window | Real − mean |
  |---|---:|
  | R1 | +14.22M |
  | R2 W1 | +5.36M |
  | R2 W2 | −1.27M |
  | R2 W3 | −0.42M |
  | R3 | +0.61M |
  | R4 | +0.78M |
  | R2 42 d | +22.79M |

- **Real excess over randomized** at the same cell (R1 22.85%, R2 42 d 38.46%) and every negative or near-zero result are kept in `outcomes.csv`.

**Supporting counterfactuals (1%, c0_r10; full grid in `tables.md`):**
- **Within-week:** R1 8.43%; R2 W1 7.94%; R2 W2 −0.27%; R2 W3 −0.69%; R3 3.09%; R4 2.96%; R2 42 d 7.86%.
- **Top-10 fixed:** within 0.4 pp of whole-day in R1, R3 and R4; +2.0 to +2.2 pp in W2 and W3 (matched).
- **Regime-preserving whole-day:** R2 42 d 9.90%, against 27.78% unrestricted (paired −17.88 pp, MCSE 0.13). R2 W1 10.00%, against 6.40% (+3.59 pp), so the W1 counter-example is retained.
- **163,840-cap matched sensitivity:** whole-day reductions within 0.2–1.0 pp of the primary cap; the cap-sensitive minus primary matched contrast is −0.18 to −1.02 pp.

**R1 matched vs original 200-draw estimates.** On draws 0–199 the whole-day reductions are 18.50–19.32% (c0_r10 18.61%) and random-minute 20.30–22.53%, matching draws 0–99 to within 0.03 pp. Both are kept (`basis` column).

**Exceedance sensitivity (c0_r10, reduction % at 0.1% / 1% / 5%):**

| Window | Whole-day | Within-day | Within-hour | Random-minute |
|---|---|---|---|---|
| R1 | 18.87 / 18.60 / 17.30 | 5.08 / 4.61 / 3.19 | 1.07 / 0.61 / 0.00 | 21.50 / 21.11 / 19.54 |
| R2 W1 | 6.96 / 6.40 / 7.55 | 3.49 / 1.59 / 1.02 | 0.89 / −0.07 / 0.11 | 7.61† / 6.95 / 7.59 |
| R2 W2 | −3.98 / −2.77 / −1.86 | −1.41 / 0.34 / 1.13 | −0.22 / −0.04 / 0.03 | −3.66 / −2.11 / −1.15 |
| R2 W3 | −2.37† / −1.01 / −0.27 | −5.79† / −1.47 / 0.83 | −5.27† / −0.56 / −0.02 | −3.89† / −0.57† / 0.34 |
| R3 | 5.73 / 2.88 / 1.18 | 10.09 / 7.88 / 5.65 | 0.44 / −0.11 / −0.02 | 11.64 / 9.96 / 7.44 |
| R4 | 5.93 / 5.94 / 3.74 | 12.50 / 12.20 / 9.42 | −1.44 / −0.40 / 0.24 | 14.31 / 13.99 / 11.14 |
| R2 42 d | 24.79† / 27.78 / 25.67 | — | — | — |

- **Pattern.** In R1, R3 and R4, contrasts are generally larger at stricter targets (R3 whole-day 5.7 → 2.9 → 1.2%). R2 W1 is non-monotonic (6.96 / 6.40 / 7.55).
- **Signs across targets.** Unchanged for whole-day and random-minute in R1, R2 W1, R3 and R4, and for whole-day in R2 W2. Near-zero within-hour cells, and the R2 W2 / W3 within-day and W3 random-minute cells, change sign between targets.
- **The 0.1% target is the noisiest.** In R2 W1 its whole-day p5–p95 spans 0.27–8.25%.

**Paired contrasts (1%, c0_r10, pp of real C, MCSE).** These reproduce the Step 9 marginal pattern:
- **Within-hour − within-day:** R1 −4.00 (0.02); R3 −8.00 (0.04); R4 −12.61 (0.03); W1 −1.66; W2 −0.38; W3 +0.91.
- **Within-day − random-minute:** R1 −16.50 (0.06); R3 −2.08; R4 −1.78.
- **Random-minute − whole-day:** R1 +2.51; R3 +7.08; R4 +8.04; W1 +0.55; W2 +0.65; W3 +0.44.

These are reduction differences: a negative value means A reduces C less than B. Ranges across the grid point are in `tables.md`.

**Precision (unchanged B3 criterion, evaluated separately per target; joint grid points only; no draws added):**

| Target | Outcomes met | Paired contrasts met |
|---|---:|---:|
| 0.1% | 237/294 | 303/408 |
| 1% | 278/294 | 368/408 |
| 5% | 294/294 | 404/408 |

- **1% failures are all precision-only and confined to R2 W3.** There are 16 outcomes, from whole-day, random-minute, cap-sensitive whole-day, within-week and within-day at the larger effective weights (MCSE 0.20–0.29% of real against the 0.2% limit; 125–225 draws would be needed). There are also 37 W3 contrasts and 3 R2 42 d contrasts. This matches the existing W3 output-p99 non-convergence.
- **0.1% failures** occur in R2 42 d, W1, W2 and W3.
- **Implication.** Every unconverged estimate is a near-zero or negative W3 result, or a 0.1% tail estimate. None changes a sign or conclusion stated for a converged window. Per the instructions, no draws were run; the recommended counts are in `convergence.csv`.

### Robustness to the six grid points, and joint vs marginal

**The principal conclusions are robust to the grid.** At the 1% target the following do not change:
- **Sign.** The sign of each main-counterfactual reduction is unchanged in every window, except two within-hour cells whose range straddles zero (R2 W2 −0.14 to +0.03; R3 −0.16 to +0.02).
- **Window ordering.** The whole-day ordering is R1 > {R2 W1, R4} > R3 > {R2 W3, R2 W2} at every grid point. R2 W1 and R4 swap places at the three highest effective weights (20, 30, 60), where they differ by 0.1–0.9 pp. The marginal rankings show the same swap: R2 W1 ranks above R4 by input, below it by output.
- **Timescale ordering.** Within each window, random-minute ≥ whole-day at every grid point except one R2 W3 point (−0.19 pp, not converged), and within-hour ≈ 0 throughout. Within-day < whole-day in R1 and R2 W1, and within-day > whole-day in R3 and R4.
- **Spread.** The spread across grid points at 1% is at most 3.4 pp: R2 42 d whole-day 25.44–28.79, and R2 W3 random-minute −3.43 to −0.37. In the 14-day windows with positive contrasts it is ≤ 2.5 pp.

**The joint analysis does not materially change the marginal conclusions,** with one quantitative refinement:
- **The joint reduction is usually at or below the smaller marginal reduction.** It lies inside the [output, input] marginal bracket in only 39% of window × experiment cells at 1% (22% at 0.1%, 57% at 5%).
- **Examples:**
  - R1 whole-day: 18.5–19.3% joint vs 19.7% input / 20.7% output.
  - R1 within-day: 4.0–6.0% joint vs 7.0% / 5.9%.
  - R3 whole-day: 2.0–3.2% vs 3.4% / 1.5%, inside the bracket.
- **Reading.** Input and output peaks do not coincide perfectly, so the real joint peak is relatively less extreme than either marginal peak. The marginal input-p99 contrast therefore modestly overstates the joint contrast, by up to about 3 pp, in the positive windows. This is reported, not explored further.
- **Separate identification is impossible.** As expected, caching and output intensity cannot be identified separately. The c = 0.5 results equal those of c = 0 at twice the output weight, exactly, by construction (`tests/test_joint_capacity.py`).

### §6 Conditional infrastructure economics (algebra only; no throughput, price, power or fleet number is assigned)

**Definitions.** Let Q be a 1%-exceedance joint capacity in index tokens per minute.
- Real: Q_R.
- Randomized: Q_d per draw, with mean Q̄.
- Hypothetical replica: let S be the SLO-qualified sustainable index throughput of one replica of a common hypothetical serving configuration, in index tokens per second. S must be measured for the same index (the same c and r) and the same workload composition.

**Equations.**
1. **Continuous replica-equivalent capacity:** R = Q / (60 · S). Units: [tokens · min⁻¹] / ([s · min⁻¹] · [tokens · s⁻¹ · replica⁻¹]) = replicas.
2. **Contrast:** ΔR = (Q_R − Q̄) / (60 · S). Dividing ΔQ by 60 gives index tokens/s; for example, R1 whole-day at c0_r10 gives 14.22M / 60 = 236,985 per second. ΔR is that per-second figure divided by S.
3. **Annual capacity-proportional cost:** with κ the annual capacity cost per replica (unspecified, $ · replica⁻¹ · yr⁻¹), the illustrative annual cost difference is ΔK = κ · ΔR = κ · (Q_R − Q̄) / (60 · S).
4. **Relative cost difference:** ΔK / K_R = (Q_R − Q̄) / Q_R, i.e. the reduction already reported. S and κ cancel only under these conditions:
   - linear capacity-proportional cost;
   - an identical S for real and randomized workloads (the same configuration and a per-index-unit work content unchanged by re-timing);
   - continuous (non-integer) capacity.
   The relative modeled cost contrast is therefore just the capacity contrast. It adds no information about absolute cost.

**What this does not cover, kept distinct:**
- **Relative continuous workload capacity.** This is what was measured.
- **Conditional capacity-proportional cost.** This is that contrast under the assumptions above.
- **Physical integer replicas.** N = ceil(Q/(60 · S)), so ΔN = N_R − mean N_d can differ from ΔR by up to one replica per workload. It is not computed, because S is uncalibrated (Decision C).
- **Fixed infrastructure costs** (sites, networking, staff, minimum deployment size). These do not scale with Q.
- **Actual expenditure and energy.** These depend on the historical fleet, utilization, pricing and power. None is observed.

**What would change the absolute outcomes:**
- integer rounding;
- nonlinear or stepwise costs (whole nodes, reserved vs on-demand pricing);
- queueing and latency tails inside the minute;
- caching (the real c is unknown and may differ by window);
- hardware- and mix-dependent throughput (S varies with prompt/output composition, which re-timing changes per minute).

**These are not savings.** The counterfactual contrasts are not economically achievable savings. The randomized workloads are counterfactual traffic, not feasible scheduling or demand-management outcomes.

### Validity review

No genuine validity problem was found that undermines an existing conclusion:
- the inputs were checksum-verified;
- the marginal statistics reproduce exactly;
- the joint results agree in sign and ordering with the accepted marginal findings.

Two items are recorded but do not undermine anything:
- the Step 10A 5%-index wording, corrected above;
- the "100.000%" rounding, clarified above.

No additional work is proposed.

## Step 10C: illustrative dollar economics and account-size representativeness (December 6, 2026)

### Step 10B resolution (recorded as received)

- Step 10B was reviewed and accepted. All findings and empirical artifacts are preserved.
- **Decision C is unchanged.** There is no verified sustainable SLO-qualified throughput and no historical Chutes infrastructure cost.
- **This step** adds two bounded memo additions: a conditional dollar illustration, and a descriptive account-size representativeness check. It is the final authorized computational extension.

### 1.1–1.2 Locked throughput and pricing assumptions (written and committed before any dollar or replica figure was computed)

**Workload and criterion.** W = I + 10·O (Step 10B grid point `c0_r10`), with strictly fewer than 1% of minutes exceeding capacity. Q is the exact Step 10B order statistic x_(19959), in weighted units per minute, computed for each real or randomized workload independently. The counterfactual is whole-day rotation, on draws 0–99 in every window, so all six windows share one draw basis. R1's original 200-draw whole-day values are reported separately.

**Benchmark proxy.** SGLang PR #5571, "enable DeepSeek V3 shared_experts_fusion in sm90", opened by BBuf on April 20, 2025 and merged. It contains an "H200 Benchmark". Verified on December 6, 2026 via a delegated fetch, with verbatim values from the PR page.
- **Server:** `python3 -m sglang.launch_server --model /DeepSeek-V3 --tp 8 --trust-remote-code --enable-dp-attention --dp-size 8`, with `SGL_ENABLE_JIT_DEEPGEMM=0`.
- **Bench:** `sglang.bench_serving --backend sglang-oai --num-prompts 50 --request-rate 10 --dataset-name random --random-input-len 10000 --random-output-len 500 --random-range-ratio 1`.
- **"main" (pre-change) block:**
  - 50 successful requests in a 61.49 s duration;
  - 500,000 input and 25,000 output tokens;
  - request throughput 0.81 req/s against the 10.0 req/s traffic rate;
  - input 8,130.91 tok/s and output 406.55 tok/s;
  - median TTFT 21,000.66 ms (mean 19,739.69; P99 34,741.34);
  - median ITL 45.14 ms;
  - concurrency 48.13.
- **Weighted throughput:** 8,130.91 + 10 × 406.55 = **12,196.41 units/s**. All the user-supplied details are confirmed.
- **What the page does not state:**
  - **Precision:** not stated. DeepSeek-V3 weights are distributed in FP8, but the run's precision is not independently established.
  - **Model revision:** not stated. `/DeepSeek-V3` is a local path and is not established as V3-0324.
  - **GPU count:** "8×H200" is not written out; it is implied by `--tp 8`.
  - **Latency targets or saturation:** no discussion of either.
- **Interpretation.** Achieved 0.81 req/s against 10 offered req/s, about 48 of 50 requests concurrent, and a 21 s median TTFT indicate an overloaded, saturation-oriented test. It fails S0, and it does not establish sustainable service throughput or a physical ceiling. It is proxy evidence anchoring an illustrative 8×H200 FP8 replica, not a DeepSeek-V3-0324 FP8 calibration.

**Hypothetical replica service rates S** (weighted units/s per 8-GPU replica):

| Scenario | S | Share of the benchmark's 12,196.41 |
|---|---:|---:|
| Heavily derated | 3,000 | ≈ 25% |
| Intermediate derating (**illustrative calculation reference**) | 6,000 | ≈ 49% |
| Saturation-oriented | 12,000 | ≈ 98% |

- **None of these rates is latency-qualified.** Sustainable throughput at S0 could lie outside the range, including below 3,000.
- **6,000 is a calculation reference,** not an expected or estimated service rate.

**Published price.** CoreWeave pricing page (https://coreweave.com/pricing), retrieved December 6, 2026 via a delegated text fetch; there is no "last updated" date on the page.
- NVIDIA HGX H200: 8 GPUs, 141 GB VRAM each, 128 vCPUs, 2,048 GB RAM; **On-Demand Price $65.12 / Hour**.
- Reserved Compute Capacity: "CoreWeave offers up to 60% discounts over our On-Demand prices for committed usage."
- No H200 reserved rate is published.
- The page also lists an H200 spot price of $23.68/hour, which is **not** used: spot is not equivalent to continuously available capacity.

**Annual rental-price equivalents per replica** (8,760 h/yr, continuous):

| Pricing scenario | κ ($/replica-yr) |
|---|---:|
| Published on-demand | 65.12 × 8,760 = 570,451.20 |
| Illustrative 30% commitment discount (**reference**) | 399,315.84 |
| Illustrative 60% commitment discount | 228,180.48 |

The discounts are hypothetical applications of the advertised "up to 60%" range, not verified H200 contract quotes. All three prices are rental-price equivalents: they are not ownership or procurement costs, negotiated rates, or historical Chutes expenditure.

**Calculations** (per workload, then summarized; exact Step 10B per-draw Q values):
- **Continuous replica-equivalents:** R = Q/(60·S).
- **Integer replicas:** N = ceil(Q/(60·S)).
- **Incremental continuous capacity:** R_real − mean_d R_d. It is never rounded.
- **Incremental integer fleet:** N_real − mean_d N_d. The randomized mean may be fractional.
- **Incremental annual rental-price equivalent:** (N_real − mean N_d) × κ. The continuous counterpart ΔR × κ is shown alongside for comparison.
- **GPU equivalents:** 8 × replicas.
- **Uncertainty:** MCSE of mean R_d and mean N_d. The Step 10B precision status is carried forward; R2 W3 whole-day c0_r10 meets the criterion, but neighbouring grid points do not.
- **Scope:** no MW and no other hardware scenario.

### 2.1–2.3 Locked account-size definitions (written and committed before any subgroup result was computed)

**Population.** Each of the six 14-day windows is analysed separately; accounts are identified within their own rehash round and never matched across rounds.
- **Eligible accounts** are all accounts present in that window's existing primary (131,072-cap) account-minute derivative, inside the half-open window. These are the same derivative files the saved runs used: R1 `step_2_…primary_cap_131072…`; R2 B2 blocks b1–b6; Gate D rounds 3 and 4.
- **Reconciliation:**
  - the eligible count equals the run identity's primary account count (R1 `distinct_accounts`; expanded runs tier-0 `primary` count);
  - the sum of account totals equals the identity's primary input/output token totals.

**Size split** (input tokens only; never steadiness, burstiness or alignment outcomes):
- Rank eligible accounts by full-window primary recorded **input-token** total, descending. Ties go to ascending `user_id`, the established top-10 tie-break.
- **Large** = the first ceil(0.01 × eligible count) accounts. **Smaller** = all remaining eligible accounts.
- No other threshold will be introduced.

**Workload.** W = I + 10·O per account-minute (c0_r10). Capacity is the strict 1% statistic x_(19959) over all 20,160 minutes, zeros included, with equality not an exceedance.

**Counterfactual: deterministic replay, not new Monte Carlo samples.**
- **Draws.** Whole-day circular rotation, draws 0–99 of each window's existing saved run. The master seeds are R1 42, R2 W1 5201, W2 5202, W3 5203, R3 5301, R4 5401.
- **Account order.** R1: ascending `user_id` (Round1Engine). Expanded runs: the tiered order (tier 0 primary ascending, then tier 1 and tier 2).
- **Offsets.** For draw d, account a's offset is the a-th value of `random.Random(_derived_seed(seed, d, "whole_day")).randrange(14) · 1440`, consumed in that order. This is exactly the existing `make_account_rotation_offsets` / `make_offsets` stream.
- **Mapping.** A row at minute m maps to (m + offset) mod 20,160.
- **No new random numbers.** None are drawn.
- **Implementation.** Chunked numpy aggregation of the sparse derivative, the same arithmetic as the validated DuckDB rotation. No engine redesign.

**Validation** (any failure stops the extension and is reported):
1. The reconstructed account order's sha256 equals the run identity's order (R1) or tier-0/order (expanded) digest.
2. The two real subgroup vectors (I and O separately) sum exactly to the saved real aggregate vector.
3. For every replayed draw, the two randomized subgroup vectors sum exactly, minute by minute in I and O, to the saved whole-day vector of that draw.
4. Account-level, subgroup and window token totals are conserved under rotation.

**Metrics per subgroup:**

| Metric | Definition | Treatment of zeros / weighting |
|---|---|---|
| Account count | Number of accounts in the subgroup | — |
| Workload share | Σ W of the subgroup / Σ W of the window | — |
| Largest-account share | Largest account's Σ W / subgroup Σ W | Also on input tokens for the full window, to check Step 7 |
| Effective account count | 1 / Σ s_a², with s_a the W share within the subgroup | Also input-based for the full window, to check Step 7 |
| Daily-demand CV | Per account: population sd / mean of its 14 daily W totals | Zero days included. Accounts with zero total W are excluded and counted. Reported as the unweighted median across accounts and the W-weighted mean |
| Active-minute fraction | Per account: minutes with W > 0 / 20,160 | Reported as the unweighted median and the W-weighted mean |
| Net cross-account synchronization (Step 8 identity on W) | Net covariance = Var(S) − Σ_a Var(X_a), population moments over 20,160 minutes, zeros implicit | Reported as net covariance share = net / Var(S), and ρ̄ = net / ((Σσ_a)² − Σσ_a²). The input-token full-window value is cross-checked against Step 8 where saved |
| Real C, mean randomized C, sd, MCSE, p5/p95 | Over draws 0–99 | — |
| Reduction % | (real C − mean C_d) / real C | — |

**Large-versus-smaller contrast.** Per draw: d_i = reduction_L,i − reduction_S,i in percentage points, where reduction_g,i = 100·(real C_g − C_g,i) / real C_g. The mean and the MCSE of d_i are reported.

**Precision.**
- Subgroup C uses the unchanged B3 criterion with scale real C_g.
- d_i uses the equivalent criterion in points: |mean₁₀₀ − mean₇₅| ≤ 1 pp and MCSE ≤ 0.2 pp.
- Failures are reported; no draws are added.

**Concentration qualification.**
- The top-1 input shares in R2 W1, W2 and W3 (Step 7: 0.190 / 0.674 / 0.590) are recomputed from the derivatives.
- R2 W2 and R2 W3 are flagged in advance as concentration-dominated. A group dominated by one account has few opportunities for cross-account alignment, and one account's circular rotation leaves its own capacity statistic unchanged.

**Budget.** Projected compute ≤ 30 min, measured on R4 first. If the projection exceeds the budget, the replay stops and only descriptive results are reported. The Step 10A/10B resource safeguards apply.

**Implementation files.** `src/account_size.py`, `tests/test_account_size.py`, `scripts/analyze_step_10c_account_size.py`. Outputs go to the Git-excluded `outputs/step_10c_account_size/`.

### 1.3–1.4 Illustrative replica and dollar results (`outputs/step_10c_economics/`, Git-excluded; computed from the saved Step 10B per-draw Q values; no new draws)

These are conditional illustrations. W = I + 10·O; < 1% of minutes exceeding; whole-day rotation; draws 0–99. Each input is labelled by type:
- **Observed:** Q from the trace.
- **Benchmark measurement:** 12,196 units/s, saturated.
- **Hypothetical throughput:** S.
- **Published price:** $65.12/h on-demand.
- **Hypothetical discounts:** 30% and 60%.
- **Conditional outputs:** everything else.

**Validation.** Real Q and mean randomized Q equal the Step 10B `outcomes.csv` values. Ceilings use exact integer arithmetic (`integer_replicas`). Tests: `tests/test_joint_capacity.py`, 3 new.

**Reference scenario.** S = 6,000 weighted units/s per 8×H200 replica; κ = $399,315.84 per replica-year (illustrative 30% discount on the published $65.12/h).

| Window | Reduction % of real Q (MCSE) | Real replicas: continuous / integer | Mean randomized replicas: continuous / integer (MCSE) | Δ continuous | Δ integer (GPU equiv.) | Δ annual rental-price equivalent, integer basis (continuous basis) |
|---|---:|---|---|---:|---:|---|
| R1 | 18.60 (0.050) | 212.38 / 213 | 172.89 / 173.41 (0.11) | +39.50 | +39.59 (+317) | +$15,808,914 (+$15,771,983) |
| R2 W1 | 6.40 (0.061) | 232.67 / 233 | 217.77 / 218.27 (0.15) | +14.90 | +14.73 (+118) | +$5,881,922 (+$5,948,729) |
| R2 W2 | −2.77 (0.120) | 127.84 / 128 | 131.38 / 131.83 (0.16) | −3.54 | −3.83 (−31) | −$1,529,380 (−$1,412,475) |
| R2 W3 | −1.01 (0.193)‡ | 115.97 / 116 | 117.14 / 117.67 (0.23) | −1.17 | −1.67 (−13) | −$666,857 (−$467,396) |
| R3 | 2.88 (0.036) | 58.50 / 59 | 56.82 / 57.16 (0.04) | +1.68 | +1.84 (+15) | +$734,741 (+$671,775) |
| R4 | 5.94 (0.031) | 36.48 / 37 | 34.31 / 35.00 (0.00) | +2.17 | +2.00 (+16) | +$798,632 (+$865,766) |

- **‡ R2 W3 precision.** This cell meets the precision criterion only narrowly (0.193% against the 0.2% limit). Neighbouring grid points and the 0.1% target do not converge. Its dollar figure carries an integer-basis MCSE of about $92k, and its sign is the converged negative of Step 10B.
- **MCSE of the integer-basis dollars:**

  | Window | MCSE |
  |---|---:|
  | R1 | $44k |
  | R2 W1 | $60k |
  | R2 W2 | $64k |
  | R2 W3 | $92k |
  | R3 | $16k |
  | R4 | $0 |

  R4's $0 arises because every randomized draw needs exactly 35 replicas: the result is resolution-limited.
- **R1 on its original 200 draws:** 213 vs 173.38 replicas, Δ +39.62 integer (+39.53 continuous), +$15,820,894.

**Conditional reading.** If one eight-H200 replica provided 6,000 weighted workload units per second at an annual rental price of $399,315.84, the observed-versus-randomized modeled capacity contrast would correspond to approximately:

| Window | Contrast ($/year) | Note |
|---|---:|---|
| R1 | +$15.8 million | |
| R2 W1 | +$5.9 million | |
| R3 | +$0.7 million | |
| R4 | +$0.8 million | |
| R2 W2 | −$1.5 million | Randomized timing would require more capacity |
| R2 W3 | −$0.7 million | Randomized timing would require more capacity |

**Sensitivity** (integer-basis Δ annual rental-price equivalent; full table in `outputs/step_10c_economics/dollars.md`):

| Window | S = 3,000 (on-demand / 30% / 60%) | S = 6,000 | S = 12,000 |
|---|---|---|---|
| R1 | $44.9M / $31.4M / $18.0M | $22.6M / $15.8M / $9.0M | $11.4M / $8.0M / $4.6M |
| R2 W1 | $17.1M / $11.9M / $6.8M | $8.4M / $5.9M / $3.4M | $4.3M / $3.0M / $1.7M |
| R2 W2 | −$4.1M / −$2.9M / −$1.7M | −$2.2M / −$1.5M / −$0.9M | −$1.2M / −$0.9M / −$0.5M |
| R2 W3 | −$1.6M / −$1.1M / −$0.6M | −$1.0M / −$0.7M / −$0.4M | −$0.6M / −$0.4M / −$0.2M |
| R3 | $1.6M / $1.2M / $0.7M | $1.0M / $0.7M / $0.4M | $0.57M / $0.40M / $0.23M |
| R4 | $2.3M / $1.6M / $0.9M | $1.1M / $0.8M / $0.5M | $0.57M / $0.40M / $0.23M |

**Interpretation.**
- **Continuous scaling.** The continuous contrast scales exactly as 1/S, so the integer and continuous bases agree to within about one replica.
- **Resolution limits.** At S = 12,000, R3 and R4 differ by exactly one integer replica: every draw rounds to the same fleet, and |ΔR| < 1.1, so the result is resolution-limited. The same applies to R4 at S = 6,000, where every draw needs 35 replicas.
- **Throughput and price pull in opposite directions.**
  - Lower sustainable throughput, holding price fixed, raises replica requirements and the magnitude of every dollar difference.
  - Lower contracted prices, holding throughput fixed, shrink that magnitude.
  - The evidence establishes neither the sustainable rate (Decision C) nor the contract price, so the net direction of error is unknown.
- **What the figures are not.**
  - They are not floors, ceilings, expected costs, confidence intervals or engineering bounds.
  - The saturation-oriented scenario may understate replica needs relative to a lower sustainable rate. That does not make it a dollar lower bound, because price could also be lower.
  - They are not actual Chutes costs, achievable savings, historical fleets or evidence of SLO attainment.
- **Decision C stands.** No MW figure and no other hardware scenario is computed.

### 2.2–2.4 Account-size representativeness results (`outputs/step_10c_account_size/`, Git-excluded)

**Execution and validation.** Total time 1.7 min (R1 30 s, R2 W1 43 s, others 6–8 s), against the 30-minute budget. Peak RSS was 1.46 GiB, with AC power and the resource gate passed.
- **Account order.** In all six windows the reconstructed order matched the run identity's sha256 (and tier-0 digest).
- **Reconciliation.** Eligible accounts, account-minute rows, and input/output totals equal the run identities exactly. For example, R1 has 63,883 accounts and 50,003,370 rows.
- **Exact sums.**
  - The real large + smaller vectors equal the saved real vector exactly, in I and O.
  - For all 600 replayed draws, the two randomized subgroup vectors sum exactly to the saved whole-day vector of that draw (100/100 per window, in I and O).
  - Subgroup totals are conserved in every draw.
- **Reproduction of earlier results.**
  - The full-window replay reproduces the Step 10B per-draw capacities exactly.
  - Full-window input-token net covariance shares and ρ̄ equal the saved Step 8 `identities.raw` values. For example, R3 0.7524 and R1 0.9690.
  - Full-window input concentration reproduces Step 7. Top-1 shares: R1 0.123, W1 0.190, W2 0.674, W3 0.590, R3 0.098, R4 0.048. Effective input accounts: 65.2, 27.6, 2.20, 2.86, 86.2, 386.2.
- **Not new samples.** This was a deterministic replay of existing draw identities; no new random numbers were drawn.

**Six-window comparison** (W = I + 10·O; 1%; whole-day; draws 0–99; reduction % of real, with MCSE % of real):

| Window | Large: accounts / workload share / largest share / eff. accounts | Large reduction | Smaller: accounts / eff. accounts | Smaller reduction | All (= Step 10B) | Large − smaller (pp, MCSE) | Evidentiary value |
|---|---|---:|---|---:|---:|---:|---|
| R1 | 639 / 26.2% / 0.41 / 5.8 | 9.65 (0.12) | 63,244 / 2,830 | 20.09 (0.05) | 18.60 | −10.44 (0.13); 100/100 draws < 0 | Diversified |
| R2 W1 | 1,299 / 28.8% / 0.67 / 2.2 | −10.69 (0.14) | 128,529 / 49,861 | 30.74 (0.01) | 6.40 | −41.42 (0.14); 100/100 | Large group dominated by one account (67%); regime shift in window |
| R2 W2 | 115 / 74.7% / 0.91 / 1.2 | −2.87 (0.17) | 11,349 / 4,631 | 7.39 (0.03) | −2.77 | −10.26 (0.17); 100/100 | **Concentration-dominated** |
| R2 W3 | 123 / 69.8% / 0.84 / 1.4 | −2.35 (0.27)† | 12,164 / 4,601 | 5.47 (0.03) | −1.01 | −7.81 (0.27)†; 100/100 | **Concentration-dominated** |
| R3 | 158 / 28.4% / 0.37 / 6.0 | −1.19 (0.16) | 15,633 / 5,454 | 6.33 (0.03) | 2.88 | −7.52 (0.16); 100/100 | Diversified |
| R4 | 150 / 16.7% / 0.31 / 10.2 | 3.85 (0.14) | 14,782 / 5,320 | 4.94 (0.02) | 5.94 | −1.09 (0.14); 72/100; p5–p95 −3.78 to +0.70 | Most diversified |

† Precision not met: MCSE 0.27 against 0.2. About 200 draws would be needed; none were run. All other subgroup outcomes and differences meet the criterion, and stability is met everywhere.

**Steadiness, synchronization and concentration** (W-based):

| Window | Daily CV, median (W-weighted): large / smaller | Active-minute fraction, median (W-weighted): large / smaller | Net covariance share (ρ̄): large / smaller / all |
|---|---|---|---|
| R1 | 0.51 (0.35) / 1.37 (0.95) | 0.22 (0.72) / 0.020 (0.15) | 0.77 (0.019) / 0.98 (0.0024) / 0.97 |
| R2 W1 | 0.85 (0.65) / 1.49 (1.14) | 0.098 (0.73) / 0.017 (0.05) | −0.85 (−0.033) / 1.00 (0.0077) / 0.86 |
| R2 W2 | 0.51 (0.22) / 0.96 (0.77) | 0.18 (0.95) / 0.034 (0.10) | −0.23 (−0.078) / 0.82 (0.0007) / −0.18 |
| R2 W3 | 0.52 (0.16) / 0.95 (0.78) | 0.19 (0.93) / 0.033 (0.10) | −0.06 (−0.009) / 0.88 (0.0012) / 0.37 |
| R3 | 0.53 (0.28) / 1.02 (0.79) | 0.16 (0.70) / 0.025 (0.09) | 0.20 (0.0035) / 0.82 (0.0006) / 0.77 |
| R4 | 0.55 (0.47) / 1.08 (0.79) | 0.13 (0.45) / 0.021 (0.08) | 0.30 (0.0041) / 0.87 (0.0008) / 0.85 |

Zero-workload accounts are excluded from CV; none occurred among eligible accounts. All values are in `subgroups.csv`.

**Assessment of GT's hypothesis** (descriptive, within Chutes):

1. **Direction: consistent across all six windows.** The largest 1% of accounts have smaller whole-day alignment contrasts than the remaining 99%.
   - The differences are −1.1 pp (R4) to −41.4 pp (R2 W1).
   - They are resolved in five windows. In R4 the difference is small and 28% of draws are positive.
2. **Larger accounts are individually steadier.** Their median daily-demand CV is 0.51–0.85, against 0.95–1.49 for smaller accounts, and they are active in far more minutes.
3. **The contrast is heavily confounded by concentration.**
   - The large groups have only 1.2–10 effective accounts, while the smaller groups have thousands.
   - One account's circular rotation leaves its own capacity statistic unchanged. A group of a few dominant accounts therefore has little opportunity for cross-account alignment to be broken, whatever the accounts' behaviour.
   - **R2 W2 and W3 are concentration-dominated** (largest large-group account 0.91 / 0.84 of the group). Their large-group contrasts mainly reflect one account and are weak evidence about size-related behaviour.
   - R2 W1's large group is also dominated by one account (0.67) and has negative net covariance. Its −41 pp gap coincides with the window's regime shift; the smaller accounts' 30.7% reduction is the largest anywhere.
4. **Steadiness is not the same as low synchronization, and the two diverge in R1.**
   - R1's large group is both steadier (CV 0.51) and strongly co-moving (net covariance share 0.77, ρ̄ 0.019 against 0.0024 for smaller accounts).
   - It still retains a 9.7% contrast: about half the smaller accounts' 20.1%, but larger than any other window's full-window contrast.
   - Lower net covariance in the large groups (R3 0.20, R4 0.30, R2 negative) co-occurs with the smaller contrasts there. None of these diagnostics separates steadiness, synchronization and concentration as causes.
5. **The most informative diversified windows** (R1, R3, R4; large-group effective accounts 5.8–10) support the direction, with uneven magnitude: −10.4, −7.5 and −1.1 pp. R4, the most diversified large group, shows almost no gap.
6. **Smaller accounts show positive contrasts in every window,** including R2 W2 (7.4%) and W3 (5.5%), where the full-window contrast is negative. In these highly concentrated windows the large-account groups show negative contrasts (−2.9% and −2.3%; W3 precision not met) and the smaller-account groups positive ones. This is consistent with concentration playing a large role but does not establish attribution: capacity contrasts are not additive across groups, because the 1% order statistic is nonlinear. (Wording corrected after review, December 6, 2026; no recalculation.)

**External validity.**
- **Size is not contract status.** "Large" on Chutes means the top 1% of a pay-per-use API's accounts by recorded input. It is not a verified enterprise or contract customer, and the trace has no contractual classification.
- **What the results establish.** They establish size-associated differences within Chutes. If contract-heavy clouds serve fewer, larger, steadier tenants, their alignment contrasts could be smaller than Chutes' full-window figures, but these data cannot establish the magnitude or direction of any CoreWeave or Crusoe premium.
- **No discount is derived.** No enterprise-cloud discount is derived from the gaps.

**Contractual risk allocation** (sources verified December 6, 2026 via delegated fetches):
- **CoreWeave S-1/A** (Amendment No. 1 to Form S-1, Reg. No. 333-285512, filed March 11, 2025):
  - committed contracts were 96% of 2024 revenue;
  - committed contracts "reserve capacity over the contract length, typically two to five years, on a take-or-pay basis", with a weighted-average contract duration of about four years;
  - on-demand access provides "short-term access to additional compute capacity" to "serve burst workloads".
- **Crusoe "Reservations" overview:**
  - reserved instances are offered "in exchange for discounted pricing";
  - "Usage exceeding your reserved quantity at any moment is billed as on-demand";
  - unused capacity does not roll over.
- **Why contracts matter.** Under such contracts the customer, not the provider, largely bears idle reserved capacity. Burst demand above the reservation is priced separately. A pooled pay-per-use API instead absorbs alignment-driven peak capacity itself. Identical workload-alignment patterns can therefore produce different economic exposure for the provider. No further contract research was done.

**Validity review.** No problem undermining an existing conclusion was found. The replay reproduced every saved vector and statistic exactly, and no new stage is proposed.

## Step 10D: modeled demand-side capacity utilization and the ownership-cost parameter (December 6, 2026)

**Request.** For the six 14-day windows, W = I + 10·O and the strict 1% capacity Q, report:
- offered utilization, mean(W_t)/Q;
- capped utilization, mean(min(W_t, Q))/Q.

Both use all observation minutes, zeros included. Each is computed per workload (real, and every saved whole-day draw) before the randomized results are averaged. Saved vectors only; no new draws or scans. Also clarify that the Step 10C dollars are rental-price equivalents, not ownership TCO, and leave the ownership cost as a labelled parameter.

**Implementation.**
- `src/joint_capacity.py::modeled_utilization`, with two tests in `tests/test_joint_capacity.py`. They cover zeros, capping, scale independence and a rotation invariance check.
- `scripts/analyze_step_10d_utilization.py` produces `outputs/step_10d_utilization/` (Git-excluded): `per_workload.csv`, `summary.csv`, `utilization.md` and `manifest.json`.
- The machine gate passed. Runtime was about 4.5 s, with 700 draw vector files sha256-verified against `COMPLETE.json`.
- Every real and per-draw Q reproduced the Step 10B `real.parquet` / `per_draw.parquet` value exactly.
- Mean W was identical between the real workload and every draw (maximum relative deviation 0), as whole-day rotation conserves totals.

**Results** (whole-day, draws 0–99; MCSE in parentheses; differences are real − mean randomized):

| Window | Offered real | Offered randomized | Δ offered (pp) | Capped real | Capped randomized | Δ capped (pp) | Draws with offered above real |
|---|---:|---:|---:|---:|---:|---:|---:|
| R1 | 73.68% | 90.52% (0.055) | −16.84 | 73.67% | 90.51% (0.055) | −16.84 | 100% |
| R2 W1 | 71.71% | 76.62% (0.049) | −4.91 | 71.70% | 76.61% (0.050) | −4.91 | 100% |
| R2 W2 | 82.20% | 80.00% (0.094) | +2.20 | 82.19% | 79.99% (0.094) | +2.21 | 0% |
| R2 W3 | 83.14% | 82.34% (0.157) | +0.80 | 83.02% | 82.23% (0.156) | +0.79 | 30% |
| R3 | 79.78% | 82.14% (0.030) | −2.36 | 79.74% | 82.12% (0.030) | −2.37 | 100% |
| R4 | 75.73% | 80.51% (0.027) | −4.79 | 75.71% | 80.49% (0.027) | −4.79 | 100% |

R1's 200-draw basis gives 90.53% (0.038) offered and 90.52% capped, for differences of −16.85 pp on both metrics.

**Interpretation.**
- **Q drives everything.** With mean W fixed, real/randomized offered utilization ≈ 1 − (Step 10B reduction). The maximum deviation is 3.6 × 10⁻⁴, from averaging 1/Q across draws (a Jensen effect).
- **Signs.** The signs therefore match the Step 10B capacity contrasts: randomized workloads show higher modeled utilization where randomization lowers Q, and lower where it raises Q (R2 W2, W3).
- **Capping is immaterial.** Capped and offered differ by only 0.01–0.12 pp, because fewer than 1% of minutes exceed Q and they do so by small margins.
- **The levels are model-bound.** They assume capacity set exactly at the minute-level 1% statistic, with no latency headroom, sub-minute burstiness or queueing. They are demand-side ratios, not measured GPU utilization or billable utilization, and achieved fleet utilization would be expected to be lower.

**Rental price versus ownership cost.**
- The Step 10C dollars are **rental-price equivalents**: a published CoreWeave rental price, with illustrative discounts. They are not ownership TCO.
- The conversion is unchanged with κ as an interchangeable annual cost per replica, κ_own = annual ownership cost per 8×H200 replica. It is ΔK = κ·ΔN, or κ·ΔQ/(60S) on the continuous basis.
- **κ_own is left unset as a labelled parameter to be filled later.** No number was introduced and no TCO research was done.
- The SemiAnalysis AI Cloud & TCO Model (https://semianalysis.com/ai-cloud-tco-model/) is recorded as one source of such inputs. It was supplied by the user and not retrieved or reviewed. It is not added to `related_work.md`, because it was not reviewed as literature.

**Validity review.** No problem undermining an existing conclusion. Decision C is unchanged, and no new stage is proposed.

## Final memo editorial review (December 6, 2026)

Editorial revision only. The quantitative results through commit 5aed035 are frozen, and no calculation, draw, scan or source acquisition was made.

**Structure.**
- `research_memo.md` is now the concise, mentor-facing memo, *The Capacity Cost of Overlapping Inference Demand*. It has six sections and four exhibits.
- The previous full memo is preserved as `research_memo_technical.md`, moved with `git mv`. That technical appendix has the interpretation corrections applied.

**Counts reported** (from existing validated results):
- Offered invocations: 368,642,621 (R1 103,445,671; R2 42-day 224,919,899; R3 26,297,193; R4 13,979,858).
- Primary included recorded-token invocations: 340,263,645 (98,760,905 / 202,473,255 / 25,138,899 / 13,890,586).
- Observation days: 84 = 14 + 42 + 14 + 14.

**Wording corrections** (applied in both documents):
- **Absolute estimates versus scenarios.** The absence of calibrated absolute GPU, dollar and MW estimates is now distinguished from the illustrative replica and rental-price scenarios. Outdated statements that these illustrations were "not computed" or "not assigned" are removed.
- **Within-hour range.** All-weight, all-window: −1.8% to +1.2%. At the reference weight W = I + 10·O: −0.6% to +0.6%. Interpretation is restricted to the tested rotation; the memo does not claim sub-hourly alignment can generally be ignored.
- **Nonstationarity.** The conclusion is restricted to the observed 42-day R2 period.
- **Robustness exceptions.** Now stated: within-hour sign straddles; the R2 W1 / R4 near-tie swap; random-minute below whole-day at one R2 W3 weighting; sign changes across exceedance targets.
- **Counterfactual descriptions.**
  - Random-minute is now described as a whole-series circular rotation that preserves each account's workload distribution and circular structure.
  - Within-day and within-hour are now described as one account-specific offset, repeated inside every day or every hour.
  - These descriptions were checked against `src/temporal_scale_rotation.py` and `src/temporal_scale_validation.py`.
- **Benchmark.** Described by its offered rate (10 req/s) and achieved rate (0.81 req/s), with no implication that requests were rejected.
- **Utilization.** Explicitly not measured GPU utilization, not a formal upper bound, and not independent corroboration.
- **Account-size gap.** It meets precision, with all draws negative, in four windows. R2 W3 fails precision, and R4's sign varies across draws. This replaces "resolved in five windows". The less concentrated large groups are no longer called "diversified".
- **Rental-price equivalents.** Annualization at 8,760 h is stated not to establish year-long persistence. κ_own is described as an interchangeable, externally sourced parameter.
- **Rounding.** The R2 W3 dollar range is shown as −$0.25M to −$1.6M, matching `dollars.csv` (previously rounded to −$0.2M).

**Citations.** Contractual-source URLs are taken from the verified Step 10C fetches. Paper authors are not recorded in verified project records, so the paper is cited by institution and arXiv identifier.

**Bibliographic and wording corrections after review (December 6, 2026).**
- **Paper citation.** Replaced with the citation supplied by the user: Nixon, William; Durbin, Jon; Standhartinger, Florian; Gunawi, Haryadi S.; and Yang, Juncheng (2026), *A Year in LLM Serving: Workload Evolution, Caching and Load-Balancing*, arXiv:2608.13573. In-text form: Nixon et al. (2026). This resolves the earlier missing-author issue.
- **Excluded invocations.** The 28,378,976 invocations between the offered and included totals are now described as excluded. They include missing-token invocations and other ineligible records, such as cap exclusions; not all are missing-token invocations.
- **Effective accounts.** Footnotes now distinguish input-token-weighted effective accounts (full window) from joint-workload-weighted effective accounts (within account-size groups).
- No calculations changed.

**Final editorial corrections (December 7, 2026).** Wording only; no calculations or artifacts changed.
- **Key takeaway added.** It cites the approximately 23% figure: R1 whole-day excess over mean randomized capacity, 22.85% on draws 0–99, the saved `real_excess_pct_over_randomized` in `outputs/step_10b_joint_capacity/outcomes.csv`. That is the same result as the 18.60% reduction relative to real capacity.
- **Primary convention.** Reduction relative to real capacity remains the primary reporting convention.
- **Wording changes.**
  - W = I + 10·O is now labelled illustrative.
  - Excluded invocations are described as contributing no workload, not as all lacking tokens.
  - Decision C is narrowed to "none of the reviewed public benchmarks establishes qualifying throughput".
  - The R3/R4 results are described as consistent with a shared time-of-day rhythm.
  - Offered and capped utilization dependencies are clarified.
  - Growth, co-movement and regime changes are described as informing counterfactual selection.
  - The user's closing paragraph is added to the main memo.
