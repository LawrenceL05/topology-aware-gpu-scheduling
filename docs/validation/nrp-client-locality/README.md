# Reversing client locality for warm Qwen inference on NRP

Two vLLM 0.26.0 replicas served Qwen3-0.6B at revision c1899de289a04d12100db370d81485cdf75e47ca, with the same eager-mode and prefix-cache settings as the [prior benchmark](../nrp-warm-curves/README.md). Both pods had one CPU. The A40 ran at bak-hpc1.csub.edu and the A10 at hcc-nrp-shor-c6021.unl.edu. The A10 used a different physical host from the prior experiment. The within-run comparison keeps both replicas and hosts fixed.

We ran the client in each pod in turn. Each client submitted the same prompt token IDs concurrently to both servers, creating a new HTTP connection per request. The client read the entire response and verified both token counts. We warmed up each input/output combination from each location. Ten measured blocks followed, alternating the first client and shuffling the order of the eight workload shapes. Each replica processed one request at a time. Timings exclude model loading, warm-up and client-side tokenization.

One sampler per GPU read NVML utilization approximately once per second. Here utilization is sampled GPU activity; it is not occupancy or percentage of peak compute throughput. The evaluation window includes time between measured requests and excludes setup and warm-up. The active-window summaries align sample timestamps with the request-pair windows recorded by each client.

To reproduce, run sample.py on each host, then run client.py with the client GPU label, the remote server URL and the block index (-1 for warm-up, 0 through 9 for measurement). Alternate which client goes first. Save each client's JSON lines as a10.jsonl or a40.jsonl and its sampler output as a10-util.csv or a40-util.csv. Run analyze.py with Matplotlib to regenerate the plot and summaries.

## Results

With the client on the A40, the A40 finished first in 80 of 80 pairs. With the client on the A10, the A40 won 24 of 40 short-output pairs and all 40 long-output pairs. For 128 input tokens and 16 output tokens, median latency was 373 ms on the local A10 and 379 ms on the remote A40. This small reversal in one setting warrants replication. Long outputs consistently favored the A40 on this allocation.

Average utilization over the whole measured interval was 14.2% on the A40 and 16.3% on the A10, below the NRP 40% target. Running one matched request concurrently per replica did not keep the devices busy enough. These results characterize low concurrency.

![Latency with client location reversed](locality.png)

## Does a directional path estimate improve routing?

Run `python docs/validation/nrp-client-locality/path_cost_replay.py --output pairs.csv` to reproduce the [80 held-out routing comparisons](path-cost-pairs.csv) from the two client traces above. Blocks 0–4 calibrate the router. Blocks 5–9 supply the arrivals and both observed endpoint durations. Each replay starts with empty queues and uses the original within-block arrival offsets.

Both policies estimate each replica's service time from its local-client median for the request shape. The path-aware policy adds the median remote residual across calibration requests for that client and destination, floored at zero. This estimates incremental end-to-end overhead above local service, including host and HTTP effects. It is an indirect estimate of network cost. Each replay scores the selected replica with its held-out duration. Outcome timings include the path already.

| Client | Remote increment | Changed routes | Mean change in completion time | Range of block means |
| --- | ---: | ---: | ---: | ---: |
| A10 | 93.8 ms | 15/40 | +14.5 ms | −8.7 to +26.5 ms |
| A40 | 100.4 ms | 0/40 | 0 ms | 0 to 0 ms |

Positive values mean slower completion with the path term. All 15 changes occurred on 16-output-token requests. For 32, 128 and 2048 input tokens, mean completion time rose by 36.3, 28.4 and 51.2 ms respectively on the A10 client. Other shapes had identical placements. Both policies had zero modeled queue delay at these recorded arrival intervals. All expected paired observations were present.

This offline comparison assumes the selected replica would retain its observed latency if it received only the routed traffic. The original client waited for each concurrent request pair before starting the next. A live comparison with independently scheduled arrivals, alternating policy order and fresh path measurements remains open under [issue #58](https://github.com/LawrenceL05/topology-aware-gpu-scheduling/issues/58).
