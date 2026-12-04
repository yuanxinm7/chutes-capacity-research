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
