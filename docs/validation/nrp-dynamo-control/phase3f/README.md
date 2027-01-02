# RQ1 Phase 3F · Load selection and held-out repeatability

**70% cleared both 6 ms checks on two fresh worker pairs. NRP remains on
hold.** The second confirmation's closed-loop capacity increased 13.33%,
above the existing 10% drift limit. No NRP resources were requested.
The independent audit verified 48 passes, 159,008 successful requests,
106,000 scored requests, unique worker IDs across restarts, worker matches,
token counts, frozen inputs, routing decisions and paced probe measurements.

## Protocol fixed before screening

Use the [Phase 3E](../phase3e/README.md) service curves and reference
capacity of 93 requests/s in the [frozen input](frozen/report.json).
Set α to zero. Live queue and concurrency information remain enabled.
A is feedback compute and B is feedback endpoint. Endpoint delay is zero,
so B minus A estimates the sensitivity of this control to execution history.
There is no physical or injected network treatment.

The real Dynamo 1.4.2 KV frontend used two simulated workers with file
discovery, TCP, ZMQ and Qwen3-1.7B tokenizer/configuration. Each seed had
a fresh frontend and mocker process hosting two workers. Use 32 slots per
worker, six seconds of recovery, a new router and 15 seconds warm-up plus
30 seconds scored. Each pass has balanced 16- and 64-token counts in both
windows, rounded to even counts. Percentages refer to the fixed reference.
The probes did not reset the rate.

Seed 554 screened 70, 80, 90 and 95% in ascending order. Seed 654 reversed
the load order, first policy and worker mapping at each load. Each load
therefore has one ABBA and one BAAB block across the two pairs.
A block contrast is mean B JCT minus mean A JCT. A repeat difference is
the absolute difference between the two middle pass means. Average the
two signed contrasts and separately average the two absolute repeats.
Require the magnitude of the first and the value of the second to be
at most 6 ms. Retain the admission guard of 2 s. Choose the highest passing
load once. The two held-out pairs each repeat both blocks, with the mapping
reversed at the block boundary and the initial order reversed across pairs.
No re-selection after confirmation. [Pass-level measurements](passes.csv)
include the order, swap indicator, workload digest and length-specific means.

## Screening

| Reference load | Offered requests/s | B − A (ms) | Repeat (ms) | Mean JCT (ms) | Admission (ms) |
|---|---:|---:|---:|---:|---:|
| 70% | 65.10 | −2.56 | 2.51 | 516.69 | 0.36 |
| 80% | 74.40 | −5.80 | 6.26 | 559.69 | 0.45 |
| 90% | 83.70 | −0.72 | 17.01 | 625.38 | 4.86 |
| 95% | 88.35 | −7.50 | 13.13 | 650.17 | 9.87 |

At 80% the repeat estimate was 6.25854 ms. At 90% two large effects
(+10.39 and −11.83 ms) largely canceled. At 95% both gates failed.
The [screen](screen.csv) supports 70% among these four points only.
The same mapping and order changes also coincide with a different seed
and restart. They balance comparisons but cannot isolate the causal
contributions of identity, seed or order.

## Held-out checks

| Seed | B − A (ms) | Repeat (ms) | Mean JCT (ms) | Paced drift | Closed-loop drift |
|---|---:|---:|---:|---:|---:|
| 754 | −1.24 | 0.95 | 523.01 | −1.84% | +6.88% |
| 854 | −2.70 | 1.03 | 518.97 | −1.31% | +13.33% |

In [confirmation.csv](confirmation.csv), passed denotes the repeatability
and admission checks. Both that field and capacity_ok must be true for
each seed. The maximum paced service p95 was 1,135.96 ms (limit 1,200).
The largest closed-loop p95 was 619.06 ms. Both paced capacities stayed
within 10%. [Probe rates](capacity.csv) show that seed 854's closed-loop
estimate moved from 161.07 to 182.53/s while paced capacity changed from
95.75 to 94.50/s. The closed-loop test immediately replaces each completion.
The paced check counts completions between seconds 4 and 12 of a 12-second
scheduled replay. They exercise different arrival processes. The measurements
cannot establish the cause of their divergence.

At 70% the admission component was below 0.4 ms on average in each
confirmation. Increasing the load from 70% to 95% in screening added
133.48 ms of mean completion time. About 123.98 ms came from the HTTP
interval, which combines transport, the frontend and simulated inference.
The mean for long requests increased about 215 ms versus 52 ms for short
requests. Request length remains a relevant stratification variable.
Worker token-share deviation stayed near 8.5 percentage points in both
confirmations. Repeatability does not imply balanced token work.

The result supports 70% as a candidate for further testing. Two held-out
pairs are too few to infer population equivalence. No GPU utilization or
topology advantage was measured. Before another allocation, test whether
repeated closed-loop probes following a fixed warm-up stabilize across
fresh starts. Preserve the first probe and both drift thresholds.

## Reproduce

Use a dedicated Linux Python 3.12 environment with ai-dynamo 1.4.2 and
the four [Phase 3C model configuration files](../phase3c/recovery/README.md)
in /model. Leave port 8081 free. The runner manages its own frontend and
workers. RAW must be a fresh existing directory and OUT a separate directory.

```sh
python -m unittest discover -s tests
python -m examples.phase3f "$RAW" docs/validation/nrp-dynamo-control/phase3f/frozen
python -m examples.phase3f_results "$RAW" "$OUT"
```

The optional live diagnostic load flag now supports the four tested levels
and retains 95% as its default. The local raw archive contains worker IDs
and is excluded from version control.

[Phase 3G warm-up screening and held-out controls](../phase3g/README.md)
