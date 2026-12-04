# Assumptions register

| Item | Status / value | Source or validation |
|---|---|---|
| Request timestamps, tokens, IDs | Data fields; not yet inspected | Chutes schema and trace |
| User ID | Account, not necessarily independent company | Confirm rehash metadata |
| Window | 14 complete days, one rehash round | Approved design; exact dates pending |
| Model | Most distinct active accounts in window | Data-driven; pending |
| Minute buckets | Incoming work assigned to request start | Approved approximation; not actual execution timing |
| Input/output/cache | Retain separately | Benchmark-compatible workload conversion pending; output-only exploratory analysis first |
| Capacity | Fixed ready-to-serve replicas | Simplifying assumption |
| Exceedance target | Strictly below 1%; sensitivity 0.1%, 5% | Research choice; 201 of 20,160 minutes maximum |
| Shift | Independent within weekday/weekend day-block permutations per account | Approved; preserve totals and time-of-day profiles within each group; cross-midnight bursts and trends may change |
| Calendar / weekday labels | Blocked: released timestamps preserve relative timing but not original dates | Dataset README, verified December 3, 2026. Do not label normalized days as weekdays or weekends without a released mapping. Seven-day-offset swaps are a candidate alternative only; not approved. |
| Random trials | 100 initially | Check convergence; record seed later |
| GPU type, GPUs per replica, sustainable throughput | Pending | Match model, workload, hardware and latency target; use InferenceX, NVIDIA or other matching benchmarks |
| Cost per GPU-hour | Pending | Document provider cost vs rental-price proxy |
| Watts per GPU | Pending | Hardware specifications; GPU-only power capacity, not actual consumption |
| Annualization | 8,760 hours | Continuous year-round capacity scenario, not measured annual cost |

Use replica-level sustainable capacity and round up to whole replicas. Compare real capacity minus mean shifted capacity. Annual dollars = difference × cost/GPU-hour × 8,760. GPU-only MW = difference × watts/GPU ÷ 1,000,000. Facility power, if estimated later, must include explicit server overhead and PUE assumptions.
