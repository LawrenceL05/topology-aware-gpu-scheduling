# RQ1 Phase 3 · first paired routing screen

**No reproducible endpoint advantage in this allocation.** The endpoint term
changed decisions, but the lower-latency policy switched with execution order.
Do not expand to five policies until repeat variability is addressed.

[Phase 3B offline diagnosis and next design](phase3b/README.md) · [Pass data](phase3.csv) · [Phase 2C qualification](phase2c.md)

## Measurements

On 1 January 2027 UTC one NRP Kata pod on a single host ran Qwen3-1.7B
on two distinct RTX 3090s with eight requested CPUs and 48 GiB system
memory. Each arm used a fresh feedback state, pooled HTTP, two-second
worker probes and 32 slots per replica. All 14 passes shared a warm
deployment. All 107,304 replay requests passed validation. The same input
trace was used within each block. The 71,536 scored arrivals exclude 15 s
of warm-up per pass. Service calibration, capacity probes and warm-up
are excluded from effect estimates.

The treatment adds the known penalty to the feedback score. Both policies
incur the same artificial post-response delay on the designated lane,
holding a client slot. This tests a controlled endpoint cost on one host.
No physical inter-host path was measured.

| Block | Penalized lane | First policy | Compute mean ms | Endpoint mean ms | Endpoint minus compute ms | p95 difference ms |
|---|---|---|---:|---:|---:|---:|
| 0 | 0 | Compute | 384.43 | 449.72 | +65.29 | +157.58 |
| 0 | Neither | Endpoint | 561.99 | 377.96 | −184.03 | −557.57 |
| 0 | 1 | Compute | 385.15 | 517.26 | +132.11 | +322.44 |
| 1 | 1 | Endpoint | 498.76 | 393.10 | −105.66 | −345.20 |
| 1 | Neither | Compute | 489.13 | 381.18 | −107.95 | −272.59 |
| 1 | 0 | Endpoint | 592.82 | 397.57 | −195.26 | −440.04 |

Every nonzero treatment was 12 ms. Negative differences favor endpoint
feedback. Equal weighting of the four nonzero pairs yields −25.88 ms mean
and −76.31 ms p95. These are descriptive means of paired statistics, not
a pooled request percentile or an estimate from independent allocations.
Compute feedback won both comparisons in block 0 and endpoint feedback
won both in block 1. Order, prompt permutation, rate and time vary with
block, so this does not identify the cause of the reversal.

In endpoint runs with delay, 21.26% of decisions on average disagreed with
the compute-only score evaluated on the same current state. This is not a
counterfactual trajectory. The paired difference in realized added delay
averaged only −0.28 ms per request. Mean admission, HTTP and added-delay
differences were −23.91, −1.68 and −0.28 ms respectively, with a small
timestamp residual. Admission includes scheduled arrival through dispatch.
Sampled engine waiting peaked at zero throughout. Polls may miss brief
engine queues.

At zero delay the two scoring rules coincide and no within-state choices
flipped. Their mean latency differences still exceeded 100 ms. A repeat
of the identical static compute lane assignments also moved from 717.96
to 771.35 ms. Treat these controls as evidence of background variation.
The apparent treatment average is smaller than either control difference.

## Calibration, efficiency and reproduction

Concurrent service curves used 1, 4, 8, 16 and 32 slots and selected 32
for each worker. The two closed-loop probes yielded 93.30/89.40 and
94.30/90.53 requests/s. The live pilot retained both probe records for
the second rate calculation. It used twice the smaller per-lane median
over probes seen so far, then 95% of that value. The resulting targets
were 169.86 and 170.94 requests/s before rounding to balanced counts.
The second probe alone would have yielded 172.01. No within-block rate
changed. Preserve this distinction when reproducing the experiment.

Average scored GPU activity across passes was 94.54% and 94.26%.
Across 2,504 one-second device observations the mean was 68.66%.
Container time was 07:11:09–07:32:03 UTC. Pod start to container exit was
1,301 s or about 0.723 GPU-hours for two devices. The warm deployment
read the CPU-staged model directly. Active-window utilization does not
establish compliance with any whole-allocation policy.

Use the [Phase 2 setup](phase2.md) with the 1.7B revision and a Ray head
advertising two GPUs, two CPUs and two topology_node:a slots. Use a fresh
result directory and the batch hook. The following runs only the bounded
screen. The legacy feedback parser requires six blocks, but the screen
overrides the schedule with two blocks and 14 passes. Each block has a
capacity probe. Two zero-delay static repeat passes are included in block 0.
The screen stops on errors, insufficient GPU samples, either scored GPU
below 60%, or mean scored admission over 2 s.

```sh
python -m examples.dynamo_live54 --run --allocation-id "$RUN" \
  --feedback-trial --phase3-screen --keepalive --concurrent-calibration \
  --rates 8 24 --requests 96 --blocks 6 --inflight 32 --outputs 16 64 \
  --sample-interval 2 --output "$out/report.json" --delay-ms 12 \
  --slow-lane 0 --request-timeout 15 --pass-timeout 65
python -m examples.phase3_results "$out" > phase3.csv
```

The verifier expects the container exit status in exit-code. Raw logs remain
local. Next, cross both orders within the same frozen trace and rate, match
recovery, and repeat identical feedback controls before interpreting a
treatment contrast. Use independent allocations to estimate uncertainty.
Physical endpoint validation and a full five-policy comparison remain open.
