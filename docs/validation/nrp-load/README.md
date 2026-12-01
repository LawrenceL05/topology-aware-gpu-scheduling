# Competing warm inference requests on two GPUs

A single client beside an A10 on hcc-nrp-shor-c5925.unl.edu replayed identical scheduled arrivals against that GPU and an A100 PCIe 40 GB on oru.gp-argo.greatplains.net. Both ran Qwen3-0.6B revision c1899de289a04d12100db370d81485cdf75e47ca with vLLM 0.26.0 and prefix caching disabled. Each replica had one client-side FIFO admission slot. Jobs competed in those queues while work on different replicas could overlap.

Half the jobs requested 32 input/8 output tokens and half requested 512 input/32 output tokens. Per-endpoint service-time calibration used three timed observations per shape after one discarded request. Arrival rates were fixed at 60% and 130% of estimated aggregate capacity. Each trace contains 16 arrivals; four repeated shuffles were replayed by both policies at both loads. The first policy alternates between repetitions. Each trace drains completely before the next. Round-robin alternates endpoints. Earliest-predicted-finish tracks per-endpoint predicted availability and uses frozen workload-specific service estimates.

Queue delay runs from scheduled arrival to actual dispatch. JCT runs from scheduled arrival through the complete HTTP response. Throughput counts successful requests per elapsed trace second, including queue drainage. Normalized JCT divides by round-robin for the same job in the same trace. GPU activity uses timestamped NVML samples at roughly one-second intervals, time weighted over the entire trace including interarrival gaps. The benchmark measures client admission queues and batch-one latency; it does not exercise vLLM continuous batching inside each endpoint. The high-load setting targets overload relative to calibrated capacity; 16-job bursts do not establish steady-state limits.

Start sample.py on each GPU host before the first trace. Run the driver on the client:

    python docs/validation/nrp-load/run.py LOCAL_URL REMOTE_URL results.json

Save the samples as a.csv (local) and b.csv (remote) beside results.json and run analyze.py. [Raw arrivals, placements, errors and JCT](results.json)

## NRP results

All 256 requests completed. a is the A10 and b the A100. Normalized JCT is a mean of paired request ratios; a value above 1 means the policy took longer by that metric.

| Offered load | Rule | Successful req/s | Median / p95 JCT (s) | Mean queue (s) | Mean normalized JCT | GPU activity a / b |
|---|---|---:|---:|---:|---:|---:|
| 60% | Round-robin | 1.623 | 0.736 / 2.495 | 0.202 | 1.000 | 7.3% / 6.8% |
| 60% | Earliest finish | 1.797 | 0.647 / 1.769 | 0.206 | 1.043 | 14.3% / 2.9% |
| 130% | Round-robin | 1.894 | 1.281 / 4.849 | 0.972 | 1.000 | 9.4% / 9.0% |
| 130% | Earliest finish | 2.691 | 1.471 / 2.516 | 0.729 | 1.092 | 16.4% / 8.1% |

At the higher load, earliest finish drained the traces faster and reduced p95 latency. Its median latency and mean paired JCT ratio increased. The outcome depends on which objective the scheduler optimizes. GPU activity stayed low under this serial admission design; the observation does not establish GPU saturation or a general utilization improvement.

## Why normalized JCT rose at high load

At 130% offered load, earliest-finish reduced mean request completion time from 1.7361 to 1.3425 seconds. Yet the mean of the 64 individual completion-time ratios was 1.09232. Each ratio divides by that request's own round-robin completion time. A second of delay therefore contributes more to the metric for a request that completed quickly under round-robin.

| Request shape (input/output tokens) | Pairs | Mean JCT, round-robin → earliest-finish (s) | Queue contribution within group | Post-dispatch contribution within group | Contribution to overall change |
|---|---:|---:|---:|---:|---:|
| 32/8 | 32 | 1.241 → 0.918 | +20.23 pp | −2.34 pp | +8.95 pp |
| 512/32 | 32 | 2.231 → 1.767 | +5.56 pp | −4.99 pp | +0.29 pp |
| All | 64 | 1.736 → 1.343 | +12.90 pp | −3.66 pp | +9.23 pp |

For each matched request, subtract baseline queue delay from selected-policy queue delay and divide by baseline JCT. Repeat for post-dispatch time (JCT minus queue delay). The two terms sum to the fractional change in JCT for that request. Average each term within shape, then multiply by the shape's share of all requests to obtain its contribution to the overall result. Totals use unrounded values. Post-dispatch time includes transport and serving.

The 16 short requests with the fastest observed round-robin completions went from 0.386 to 0.665 seconds on average. Their mean paired JCT penalty was 67.1%, with queue delay contributing +72.6 percentage points. The other 16 short requests went from 2.096 to 1.172 seconds, offsetting part of that penalty. This retrospective split explains the weighting in these four traces. Baseline completion time is only known after execution and cannot serve as a live routing feature.

Run the [decomposition script](decompose.py) with Python to reproduce the table and short-request breakdown from [the raw traces](results.json). It matches by repetition, request index, shape and scheduled arrival offset, checks for missing counterparts, duplicates and errors, and verifies the additive identity.

## Short-request queue-delay replay

![Measured completion-time ratios and offline queue-delay replay](high-load.png)

The replay uses the four high-load arrival sequences and the original median service times. If the predicted wait for a short request exceeds 162.85 ms (about 163 ms), the rule chooses the replica with the shortest predicted wait. Both replicas can still be busy. Twenty of 32 short requests exceeded the threshold under each policy. The live follow-up stopped before either GPU pod was scheduled.

Run `python docs/validation/nrp-load/replay_queue_limit.py` with Matplotlib installed to reproduce the figure from the saved traces.
