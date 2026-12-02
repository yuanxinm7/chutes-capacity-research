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
