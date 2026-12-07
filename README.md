# The Capacity Cost of Overlapping Inference Demand

This is a research project on cross-account demand alignment and inference capacity, using the public Chutes
production LLM-inference trace. The research and the final memo are complete and frozen.

## Research question and motivation

When the accounts on a shared inference API send demand at the same time, how much more serving capacity does the
pool need than if each account's demand were timed independently? And how should that difference enter
infrastructure economics?

Capacity planners often size fleets from aggregate volume or an assumed peak premium. This project measures the
contrast directly, by comparing the observed traffic with traffic in which each account's own demand is randomly
re-timed.

## Data and scope

- **Source.** The Chutes trace released with Nixon et al. (2026), *A Year in LLM Serving: Workload Evolution, Caching
  and Load-Balancing*, arXiv:2608.13573 (https://arxiv.org/abs/2608.13573).
  - Hugging Face dataset: [`harvardMadsys/chutes_metadata`](https://huggingface.co/datasets/harvardMadsys/chutes_metadata).
  - Every extraction plan pins dataset revision `85722e694bf7bb8a5a5ccdf70424fa5998372467`.
- **Model family.** One family, DeepSeek-V3-0324, under two chute identifiers: the standard service and a
  TEE-labeled service (window R4).
- **Observation scope.** 84 days in six 14-day analysis windows:
  - R1 (round 1);
  - R2 W1–W3, three consecutive windows of round 2, also analysed as one 42-day period;
  - R3 (round 3);
  - R4 (round 4).
- **Invocations.**
  - **Offered:** 368,642,621, including invocations with missing token counts.
  - **Analysed:** 340,263,645 eligible recorded-token invocations, with both token counts recorded and input ≤ 131,072
    tokens.
  - **Excluded:** the remainder (missing-token invocations and other ineligible records). They contribute no
    workload to the primary analysis.
- **Accounts.** Accounts are anonymized platform identifiers, re-hashed each round and never linked across rounds.

## Principal findings

All findings use the illustrative workload index W = I + 10·O and a capacity level exceeded in fewer than 1% of
minutes. They are descriptive and conditional on the stated counterfactuals; see the memo for qualifications.

1. **Contrasts vary substantially across workloads.**
   - **R1.** Under whole-day re-timing, randomized traffic needs 18.6% less capacity than the observed traffic.
     Equivalently, observed capacity is about 23% above the mean randomized capacity.
   - **Other positive windows.** 6.4% (R2 W1), 5.9% (R4) and 2.9% (R3).
   - **Most concentrated windows.** Randomization needs more capacity: −2.8% (R2 W2) and −1.0% (R2 W3).
2. **Longer-timescale structure is associated with larger contrasts than the tested within-hour alignment.**
   Within-hour re-timing changes capacity by −0.6% to +0.6% at the reference weighting. This does not establish that
   sub-hourly alignment can generally be ignored.
3. **Larger Chutes accounts show smaller contrasts and greater individual steadiness.** Concentration (1.2–10.2
   effective accounts in the large groups) and unknown contract status limit any generalization to enterprise
   clouds.
4. **Demand alignment changes modeled demand-side utilization and conditional economics.** Utilization here is a
   modeled ratio, not measured GPU or billable utilization.

**Decision C is retained.** None of the reviewed public benchmarks establishes latency-qualified throughput for this
model, hardware and request mix. No calibrated GPU, dollar or MW estimate is given.

**Rental-price illustrations are not ownership costs.**
- **What the dollar figures are.** Rental-price equivalents under hypothetical throughput: 6,000 W-units/s per
  8×H200 replica, valued at a published CoreWeave rental price with an illustrative discount. They are conditional
  scenarios, not estimates, bounds or confidence intervals.
- **What they are not.** They are not calibrated infrastructure ownership costs.
- **Ownership cost.** The ownership cost per replica is an interchangeable, externally sourced parameter. No value is
  used.

## Documents

| File | Contents |
|---|---|
| [research_memo.md](research_memo.md) | Final memo: findings, exhibits, limitations, references |
| [research_memo_technical.md](research_memo_technical.md) | Technical appendix: full sensitivity tables, validation, latency and benchmark evidence, derivations |
| [research_notes.md](research_notes.md) | Chronological research record: every step, decision, validation and result |
| [assumptions.md](assumptions.md) | Assumptions, definitions and limitations, by step |
| [related_work.md](related_work.md) | Literature and source review |
| [AGENTS.md](AGENTS.md) | Project protocol for literature updates |

## Repository structure

| Path | Contents |
|---|---|
| `src/` | Pure library code: data catalog, filtering and extraction, rotation counterfactuals, capacity statistics, convergence, diagnostics, machine-state checks |
| `scripts/` | Runners and analyses, named by research step (`run_step_*`, `run_gate_*`, `analyze_step_*`, `validate_*`, `profile_*`) |
| `tests/` | Pytest suite (mostly synthetic data) |
| `plans/` | Predeclared, SHA-256-bound extraction and screening plans, each pinning the dataset revision |
| `configs/` | Locked analysis configuration (Step 9 temporal scale) |
| `outputs/` | Local only, Git-excluded: request-level sources, derivatives, randomization draws, tables |
| `data/`, `reference/`, `recovery/` | Local only, Git-excluded |

## Environment

- **Tested platform.** Only macOS (Darwin), with Python 3.12.16. Cross-platform compatibility has not been
  established.
- **Setup.** Exact package versions are in `requirements.txt`. Standard virtual-environment setup, from the
  repository root:

  ```bash
  python3.12 -m venv .venv
  ```

  ```bash
  .venv/bin/pip install -r requirements.txt
  ```

- **macOS-specific requirements.**
  - The resource gate (`src/machine_state.py`) reads `sysctl` (`kern.memorystatus_vm_pressure_level`,
    `vm.swapusage`) and `pmset -g batt`.
  - Several Step 2–3 scripts write temporary files under `/private/tmp`.

## Tests

```bash
.venv/bin/python -m pytest -q
```

The suite (285 tests at the final commit) runs on synthetic data. A few tests check local artifacts and skip when
the Git-excluded outputs are absent.

## Data access and reproduction

Raw trace data and all generated empirical outputs are excluded from Git, so a fresh clone contains no data.
Reproducing the results requires rebuilding them locally, step by step, as recorded in `research_notes.md`.

**Data access**
- **Remote reads.** Trace shards are read from the Hugging Face dataset at the pinned revision, using DuckDB `httpfs`.
  Network access is needed.
- **No full download.** The full dataset is never downloaded. Each extraction projects only the needed columns and row
  groups, under a predeclared plan in `plans/`. Extraction runs are bound to those plans by SHA-256.
- **Local sources.** The request-level sources are stored locally as Parquet: R1 about 1.69 GB (103M rows), the 42-day
  R2 period about 3.58 GB (225M rows), R3 0.41 GB and R4 0.23 GB.

**Resource considerations** (as used for this project, on a 16 GiB-RAM laptop)
- **Safeguards.** Each run applies the same limits:
  - AC power;
  - at least 2.5 GiB available memory;
  - memory pressure not critical;
  - disk headroom;
  - DuckDB limited to 1 thread, 2 GB memory and 30 GB temporary disk;
  - process RSS reviewed at 4 GiB and stopped at 6 GiB.
- **Disk.** Full validation of R1 peaked at about 24 GB of temporary disk. The complete local `outputs/` directory is
  about 16 GB.

**Workflow** (stages and scripts as recorded in `research_notes.md`)
1. **Discovery and selection** (Step 1, Gates A–C). File listing, footer inspection, model ranking, round discovery
   and candidate locking: `inspect_trace_footers.py`, `run_gate_a_round_discovery.py`, `run_gate_b_screening.py`,
   `plan_gate_c.py`, `run_gate_c_acquisition.py`.
2. **Extraction and filtering** (Steps 2 and 5, Gate D). Request-level extraction, token filtering and account-minute
   aggregation: `run_step_2_*`, `run_step_5_blockwise_extraction.py`, `run_step_5_b2_filtering.py`, `run_gate_d.py`.
3. **Randomization** (Steps 3, 5 and 9). Checkpointed circular-rotation draws:
   `run_step_3_checkpointed_randomization.py`, `run_step_5_b3_randomization.py`, `run_gate_d_randomization.py`,
   `run_step_9_temporal_scale.py`.
4. **Synthesis and analysis** (Steps 7–10). `run_empirical_synthesis.py`, `run_step_8_mechanisms.py`,
   `analyze_step_9_temporal_scale.py`, `run_step_10a_latency.py`, and the analyses below.

The exact invocations, plan hashes, seeds and approvals are recorded in `research_notes.md` where applicable. Many runners
refuse to start without the matching approved plan or locked configuration. Two examples, as recorded there:

```bash
.venv/bin/python scripts/run_step_3_checkpointed_randomization.py run --run-dir outputs/step_3_runs/<run-name> --target-draws 100 --master-seed <seed>
```

```bash
.venv/bin/python scripts/run_step_3_checkpointed_randomization.py status --run-dir outputs/step_3_runs/<run-name> --verify
```

**Final analyses.** The Step 10 analyses take no arguments. They read only the saved local outputs of the earlier
stages and write to Git-excluded `outputs/step_10*/` directories:

```bash
.venv/bin/python scripts/analyze_step_10b_joint_capacity.py
```

```bash
.venv/bin/python scripts/analyze_step_10c_dollars.py
```

```bash
.venv/bin/python scripts/analyze_step_10c_account_size.py
```

```bash
.venv/bin/python scripts/analyze_step_10d_utilization.py
```

## Status and access

- **Frozen.** The research and the memo are final as of December 7, 2026.
- **Private.** This repository is a private backup. It contains draft documents marked not for distribution, and
  records of private correspondence. Do not share it without review.
