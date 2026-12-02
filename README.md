# Chutes capacity research

## Question
How much additional GPU capacity is associated with accounts' demand coinciding, relative to a randomized traffic scenario? Convert the difference to annualized dollars and MW.

## Approved pilot
One model, 14 complete consecutive days within one rehash round. Select the model with the most distinct valid active accounts in that window. Use one-minute arrival-work buckets, retaining input, output and cached tokens separately. Size a fixed ready-to-serve fleet so demand exceeds capacity in strictly fewer than 1% of minutes. Independently permute each account's whole daily blocks among weekdays and among weekends, including zero-demand days. Use 100 trials initially; keep the same sizing rule for each. Compare real capacity with the mean shifted capacity and report the distribution. Keep negative differences if observed.

This pilot excludes pricing design, contracts, cost allocation, dynamic startup simulation and the four-week surprise-baseline analysis. It measures alignment relative to the chosen counterfactual, not causal proof or actual installed fleet utilization.

## Reproduce environment
Python 3.12.16. In Terminal, enter the repository and activate `.venv` with `source .venv/bin/activate`. Exact installed packages are in `requirements.txt`.

## Workflow
Inspect metadata and file layout before downloading; never download the full dataset. Select a window and model, validate requests, aggregate demand, calibrate GPU throughput, size real capacity, randomize, size shifted capacity, calculate dollars and MW, validate and report. One function and one test at a time.

Original notes are stored locally in `reference/` and should not be shared without review.
