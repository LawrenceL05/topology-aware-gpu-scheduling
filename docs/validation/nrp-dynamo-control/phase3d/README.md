# Phase 3D · RQ1 repeatability on simulated inference

**Hold NRP.** The primary eight-pass control had zero endpoint cost.
The absolute mean contrast was 20.36 ms and the mean absolute adjacent
repeat difference was 13.47 ms. Both exceed the 6 ms limits from
[Phase 3B](../phase3b/README.md). All 32,320 requests succeeded, including
21,552 scored. No Kubernetes resources were requested.

## What changed

One Docker Desktop Linux container ran Dynamo 1.4.2 in KV mode with two
Dynamo mockers, file discovery, TCP, ZMQ, and Qwen3-1.7B tokenizer/config
revision 70d244cc86ccca08cf5af4e1e306ecf908b1ad5e. The frontend and
HTTP client are real. Generation, worker telemetry and GPU activity are
simulated. The rehearsal substitutes a fixed passing GPU guard and in-flight
counts for worker metrics. No GPU estimate can be inferred. Worker swaps
exchange logical mocker IDs on one host, with no physical network change.

### 1–2. Freeze assignments and exchange worker identities

[Controls 1–4](controls.csv) use pass 1 of the [Phase 3C CPU rehearsal](../phase3c/recovery/README.md).
Replay each prompt, arrival, requested length and lane exactly. Invert the
mapping to the two new worker IDs for the middle two passes only. Each pass
had 15 seconds of warm-up and 30 seconds scored at 91.2 requests/s.

| Mapping | Mean JCT by pass (ms) | Absolute repeat difference | Admission component |
|---|---|---:|---:|
| Original | 801.69, 883.78 | 82.09 | 73.75 |
| Swapped | 902.89, 885.25 | 17.64 | 13.55 |

Swapped minus original averaged +51.34 ms. The original assignment's
repeat difference exceeds that contrast. One ABBA sequence cannot separate
identity from time variation, cache state or warm-up. For example, passes
3 and 4 differed by only 1.48 ms despite the swap. Frozen routing still
permits queues to evolve differently. In the original mapping, 41.52% of
requests carried 66.39% of output tokens on worker 0. This is a replay
of one skewed assignment and does not represent every fixed schedule.

### 3. Output length

Controls 5–8 use round-robin, 5 seconds of warm-up and 15 scored.
At 91.2 requests/s the requested output rates were 1,459.2 and 5,836.8
tokens/s. Mean completion times were 380.84 ms for short and 5,059.83 ms
for long responses. Admission contributed 0.29 and 4,134.25 ms respectively.
The experiment counts all scored arrivals through drain. Long passes took
about 27 seconds to finish 20 seconds of arrivals.

As a follow-up after the eight-pass diagnostic, controls 17–20 matched
1,459.2 requested output tokens/s by taking every fourth prompt for long
requests (22.8/s) and all prompts for short ones (91.2/s). Both used
round-robin. Mean long JCT fell to 491.63 ms versus 380.66 ms short.
Mean admission was below 0.3 ms in each group. This supports queue buildup
under the heavier offered work as the main source of the five-second
result. Input prompt volume and concurrency also changed, so the remaining
111 ms cannot be assigned solely to decoding.

### 4. Feedback sensitivity

Controls 9–16 used the same 1,824 mixed requests per run and the Phase 3C
service curves. The update multiplies the prior scale by (1 − α) and adds
α times the observed-to-predicted service ratio clipped to [0.5, 2].
Zero disables that adaptation only. Live occupancy and queue feedback
remain active. The default is still 0.10.

| α | Mean JCT (ms) | Absolute repeat difference (ms) | Mean admission (ms) |
|---:|---:|---:|---:|
| 0 | 636.19 | 2.12 | 6.67 |
| 0.025 | 666.17 | 11.66 | 60.76 |
| 0.10 | 668.36 | 54.97 | 85.60 |
| 0.30 | 686.06 | 6.22 | 84.19 |

Each setting appears twice in mirrored order. With α = 0.025, worker 0
handled 5.42% then 96.15% of short requests. With α = 0 those shares
were 11.70% and 13.27%. This suggests service adaptation can reinforce
early choices. Two short trials per weight cannot establish an optimum.
The 0.025 weight was selected before observing the controls.

### 5. Fresh zero-delay diagnostic

The [eight passes](local-passes.csv) used ABBA BAAB, A compute and B
endpoint. Both rules picked the same worker on each observed state. Each
pass reset the router, drained the previous workload and replayed one
frozen trace with 32 slots per worker, seed 54, 15 seconds warm-up and
30 seconds scored. Pre/post closed rates were 172.93 and 187.73/s.
Paced rates were 94.50 and 95.00/s. Drift was 8.56% and 0.53% respectively,
within 10%. Maximum paced dispatch-to-finish p95 was 1,102.68 ms, below
1,200 ms. At 95% of the lower pre-run rate, count rounding yielded 2,694
scored arrivals per pass. [Connection logs](local-sockets.csv) recorded
no transport failures.

[Contrasts](local-contrasts.csv) were +16.39 ms in ABBA and +24.33 in BAAB.
Endpoint repeats differed by 16.25 ms and compute repeats by 10.69 ms.
The [length breakdown](local-lengths.csv) places +21.82 ms in the HTTP
interval, offset by −1.45 ms of admission delay. The +9.70 ms short and
+31.02 ms long gaps contribute equally weighted observations. Long requests
account for about 76% of the aggregate gap. HTTP includes frontend,
transport and simulated generation. These timings cannot isolate GPU cost.

Phase 3C measured +35.46 ms at 91.2/s. This run used a different calibration,
worker pair and load (89.8/s scored), so the smaller gap cannot be credited
to smoothing alone. A single simulation and correlated requests do not
give an independent allocation-level confidence interval. Test α = 0
against 0.025 on fresh, paired traces at fixed load before spending GPU
time. Retain both orders and report worker token shares and queue growth.

## Reproduce locally

Use the [Phase 3C mocker and KV frontend commands](../phase3c/recovery/README.md)
with two mock workers. SOURCE is the prior local paired directory containing
report.json and pass-001.json.gz. Use fresh output directories under RAW.
Run sequentially. No Kubernetes credentials are required.

```sh
python -m examples.phase3d "$SOURCE" "$RAW/controls" "$W0" "$W1"
mkdir -p "$RAW/main"
python -m examples.phase3c_recovery "$RAW/main/diagnostic" "$W0" "$W1" 0.025
python -m examples.phase3d "$SOURCE" "$RAW/equal" "$W0" "$W1" --equal
python -m examples.phase3d --audit "$RAW" "$OUT"
python -m examples.phase3c_local_report "$RAW/main" "$OUT"
python -m unittest discover -s tests
```

The audit checks all 42,864 control requests, including the supplemental
runs, for expected routing, order, inputs and successful worker matches.
The diagnostic separately checks the 32,320 replay requests. Counts exclude
calibration and capacity probes. Raw logs remain local.

[Phase 3E matched service correction and repeatability results](../phase3e/README.md)
