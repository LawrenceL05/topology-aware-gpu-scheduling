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

This offline comparison assumes the selected replica would retain its observed latency if it received only the routed traffic. The original client waited for each concurrent request pair before starting the next. The live comparison below uses independently scheduled arrivals, alternating policy order and fresh path measurements for [issue #58](https://github.com/LawrenceL05/topology-aware-gpu-scheduling/issues/58).

## Live paired path-cost protocol

Use two warm replicas of the pinned model, with the client running on each GPU host in turn. On each host run `python live_path_cost.py calibrate CLIENT PEER_URL /tmp/path58-CLIENT.json`, replacing CLIENT with a10 or peer. Copy both calibration files to both hosts before replay. Each client measures 12 fresh HTTP round trips to each replica. The probe reads the model-list response and uses the same new-connection behavior as inference. Local inference calibration covers each of the eight request shapes. Drop the first probe and the first inference observation for each setting.

Both policies use the same median local inference cost per replica and shape. The enabled policy adds the client-to-destination HTTP probe median minus that destination's loopback probe median, floored at zero. This models incremental endpoint and network overhead for a small HTTP response. It does not measure one-way propagation or workload-specific transfer throughput.

Run `python live_path_cost.py replay CLIENT PEER_URL live-CLIENT.json` on each client in turn. Four independently seeded blocks each contain 16 arrivals at fixed 450 ms intervals. Each policy receives the same request shapes, order and offsets within a block. Policy order alternates and both queues drain between traces. Time starts at scheduled arrival and ends after the full response. Run `python summarize_live.py live-a10.json live-peer.json` to verify matching, count failures and compare completion time and queue delay by request shape.



### Live NRP result, December 1, 2026

The A10 ran on hcc-nrp-shor-c6029.unl.edu (driver 595.91.07). The peer was an RTX 3090 on uicnrp-fiona2.evl.uic.edu (driver 615.71.09). The A40 used for the historical replay was unavailable. Both policies used the same two pods, vLLM 0.26.0 and the pinned Qwen3-0.6B revision above. Each replica had one CPU and 8 GiB of host memory. The A10 client ran first. All 256 timed requests completed. Each client contributed 64 matched pairs.

| Client | Remote HTTP increment | Placements changed | Mean queue delay, off → on | Mean completion time, off → on |
| --- | ---: | ---: | ---: | ---: |
| A10 | 42.67 ms | 3/64 | 2.629 → 2.442 s | 4.282 → 4.010 s (−6.3%) |
| RTX 3090 | 43.04 ms | 1/64 | 2.209 → 2.341 s | 3.713 → 3.856 s (+3.9%) |

The four block mean completion-time changes were −611, −446, −12 and −17 ms for the A10 client and −49, −54, +31 and +645 ms for the RTX 3090 client. The RTX 3090 block with the largest slowdown had identical placements under both policies. An A10 block with identical placements also improved by 446 ms. Run-to-run variation can therefore exceed the mean policy difference. This allocation establishes that the path term can change routes. It gives inconclusive evidence for a repeatable latency benefit.

The [A10 calibration](live-58/path58-a10.json) and [RTX calibration](live-58/path58-peer.json) include every raw probe and service sample in seconds. The [A10 traces](live-58/live-a10.json) and [RTX traces](live-58/live-peer.json) include the scheduled offsets, input and output sizes, selected replicas, queue delays, completion times and errors. Run `python summarize_live.py live-58/live-a10.json live-58/live-peer.json` from this directory for the per-shape and per-block results.
