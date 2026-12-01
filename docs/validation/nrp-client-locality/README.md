# Reversing client locality for warm Qwen inference on NRP

Two vLLM 0.26.0 replicas served Qwen3-0.6B at revision c1899de289a04d12100db370d81485cdf75e47ca, with the same eager-mode and prefix-cache settings as the [prior benchmark](../nrp-warm-curves/README.md). Both pods had one CPU. The A40 ran at bak-hpc1.csub.edu and the A10 at hcc-nrp-shor-c6021.unl.edu. The A10 used a different physical host from the prior experiment. The within-run comparison keeps both replicas and hosts fixed.

We ran the client in each pod in turn. Each client submitted the same prompt token IDs concurrently to both servers, creating a new HTTP connection per request. The client read the entire response and verified both token counts. We warmed up each input/output combination from each location. Ten measured blocks followed, alternating the first client and shuffling the order of the eight workload shapes. Each replica processed one request at a time. Timings exclude model loading, warm-up and client-side tokenization.

One sampler per GPU read NVML utilization approximately once per second. Here utilization is sampled GPU activity; it is not occupancy or percentage of peak compute throughput. The evaluation window includes time between measured requests and excludes setup and warm-up. The active-window summaries align sample timestamps with the request-pair windows recorded by each client.

To reproduce, run sample.py on each host, then run client.py with the client GPU label, the remote server URL and the block index (-1 for warm-up, 0 through 9 for measurement). Alternate which client goes first. Save each client's JSON lines as a10.jsonl or a40.jsonl and its sampler output as a10-util.csv or a40-util.csv. Run analyze.py with Matplotlib to regenerate the plot and summaries.

## Results

With the client on the A40, the A40 finished first in 80 of 80 pairs. With the client on the A10, the A40 won 24 of 40 short-output pairs and all 40 long-output pairs. For 128 input tokens and 16 output tokens, median latency was 373 ms on the local A10 and 379 ms on the remote A40. This small reversal in one setting warrants replication. Long outputs consistently favored the A40 on this allocation.

Average utilization over the whole measured interval was 14.2% on the A40 and 16.3% on the A10, below the NRP 40% target. Running one matched request concurrently per replica did not keep the devices busy enough. These results characterize low concurrency.

![Latency with client location reversed](locality.png)
