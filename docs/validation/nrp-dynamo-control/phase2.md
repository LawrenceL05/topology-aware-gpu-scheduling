# RQ1 single-GPU workload screens

[Aggregate measurements](phase2.csv) · [Phase 1](phase1.md) · [Screening protocol](feedback-efficiency.md)

## Decision

Phase 3 is on hold. All three Phase 2B jobs finished successfully on
1 January 2027 UTC. All 17,548 replay requests passed worker and token
checks. All three optimized arms exceeded 85% active GPU utilization and
met the latency requirement. None met the two relative gain requirements,
so each stopped after one pair. No reversal ran. Each row below shows
baseline → optimized, although optimized always ran first.

| Screen | GPU | Offered/s | Busy % | Output tokens/s | Mean ms | p95 ms |
|---|---|---:|---:|---:|---:|---:|
| A · 0.6B short, earlier pilot | L40S | 122.74 | 52.79 → 56.69 | 4743 → 4935 | 1591 → 522 | 2228 → 795 |
| B · 0.6B long | L40S | 52.44 | 93.55 → 94.17 | 8484 → 8482 | 584 → 572 | 973 → 948 |
| C · 1.7B short | L40S | 96.30 | 92.67 → 92.78 | 3907 → 3865 | 490 → 331 | 1030 → 587 |
| D · 4B short | RTX 3090 | 46.23 | 97.03 → 99.17 | 1847 → 1838 | 684 → 670 | 1192 → 1155 |

Short denotes 16/64 and long denotes 64/256 output tokens. B and C ran
on the same host in separate allocations. D changed both device and model.
Neither the workload mix nor the calibrated rates are controlled across
screens. Compare clients within a row only. With one ordered pair per
workload, drift and run order could explain differences. Individual requests
are not independent replications.

### Implications for RQ1

C is the best candidate to confirm under a new protocol. It preserves the
original output mix and exposes admission delay while keeping the L40S busy.
For arrivals scheduled in the scoring window, mean latency fell from
486.39 to 330.96 ms. Executor wait fell from 170.16 to 24.24 ms, accounting
for 94% of that reduction. Post-dispatch time fell from 315.89 to 306.31 ms.
No sampled waiting gauge was positive in any arm, but polling can miss brief
queues. Track per-replica outstanding requests before dispatch and keep
engine wait separate. Exclude admission delay from service calibration.

On B and D executor wait fell by just 6.03 and 3.67 ms. On all three screens
full-replay token rates differed by less than 0.2% within pairs. For C the
completion-window deficit of 1.08% shrank to 0.18% after including drain.
These observations concern transport and monitoring. No replica selection
or physical endpoint contrast occurred. A routing claim requires matched
multi-replica trials, zero and reversed penalties, independent allocations
and replication with physical paths.

### Resource accounting

| Screen | Replay requests | Pod start to container exit | Container runtime |
|---|---:|---:|---:|
| B | 4,720 | 9m 27s | 8m 58s |
| C | 8,668 | 14m 54s | 14m 18s |
| D | 4,160 | 7m 56s | 7m 31s |

The pod intervals total 32m 17s (about 0.538 GPU-hours as a proxy, excluding
queue time and teardown). Only 180 seconds were scored. Setup, calibration,
warm-up, drain and shutdown account for the rest. The 1.7B download alone
took 336 seconds. Pre-stage weights on CPU, reuse a warm deployment for
matched repetitions, and record NVML from container start in future work.

## Design and interpretation

Each allocation used Kata, four requested CPUs, 24 GiB host RAM, one GPU,
Dynamo 1.4.2, vLLM 0.26.0, and one worker with 32 client slots. Each arm
replayed identical evenly paced prompts at 95% of a separate closed-loop
capacity estimate. For Phase 2B the estimate used 10 s of warm-up and 30 s of
measurement. The earlier Phase 2A pilot used 5 s and 15 s respectively.
Output limits were balanced and shuffled. Each completed request had to
match its worker and token target. The optimized client pooled direct HTTP
connections and polled worker metrics every two seconds. The baseline opened
a connection per request and polled every 200 ms. Both used the same batch
logger and approximately 200 ms NVML sampling.

Phase 2B scheduled optimized then baseline, followed by a reverse-order
pair only if the first pair passed. In each pair the optimized arm needed
at least 85% GPU utilization, a gain of at least five percentage points,
at least 10% more output tokens per GPU-second and no more than a 10% p95
increase. Errors, poor drain, missing telemetry, excessive backlog or low
completion volume could stop a run. Phase 2A stopped after the first pair
when optimized utilization was below 85%.

Each replay offered 45 seconds of work. The 15–45 s completion window
determines throughput, p95, mean latency and GPU busy percentage. The same
time interval by scheduled arrival determines arrival latency, executor
wait and post-dispatch time. The small residual is submission lateness.
Full throughput includes warm-up and final drain. Batches use host-side
execute_model timestamps. NVML busy percentage does not measure arithmetic
occupancy. CPU roles are heuristic. Whole-job GPU activity was not sampled
during provisioning and compilation. The figures cannot establish compliance
with an allocation-wide utilization requirement.

A fixed arrival rate limits the throughput contrast. With both arms keeping
up, both complete essentially the same work per second. A utilization gain
of five points is impossible above a 95% baseline, and a higher busy fraction
alone need not mean better performance. Preserve the original decision for
these data. A future design should separate workload eligibility from testing
a transport improvement. Measure sustainable capacity at a common latency
budget in a separate test, then freeze a shared rate for policy comparisons.

## Reproduction

Use the existing [setup script](prep.sh) on a fresh single-GPU deployment.
Use the model and revision below in both the setup script and the ephemeral
copy of deploy/dynamo-v1/contract.json. The pinned snapshots are:

| Model | Revision | Outputs |
|---|---|---|
| Qwen/Qwen3-0.6B | c1899de289a04d12100db370d81485cdf75e47ca | 16/64 (2A), 64/256 (B) |
| Qwen/Qwen3-1.7B | 70d244cc86ccca08cf5af4e1e306ecf908b1ad5e | 16/64 (C) |
| Qwen/Qwen3-4B | 1cfa9a7208912126459214e8b04321603b3df60c | 16/64 (D) |

Install deploy/measurement/sitecustomize.py on the worker Python path with
AA54_MEASURE=1 before launching Ray. Start with an empty output directory
and a fresh /tmp/aa54-batches.csv. The shared parser requires two rates,
but the pilot selects its rate by calibration. For B use the following command,
changing outputs to 16 64 for C and D.

```sh
python -m examples.phase2_single --run --allocation-id "$RUN" --rates 8 24 \
  --outputs 64 256 --output "$out/report.json"
```

Save /tmp/aa54-batches.csv, gpus.csv from nvidia-smi (index, name, uuid,
driver_version, memory.total with headers) and exit-code alongside each run.
The 4B weights were staged on CPU and copied to a local offline cache.
Use separate fresh allocations, no retries, and a 1,770 s pod deadline.
To check the retained raw directories and regenerate the table locally:

```sh
python -m examples.phase2_results "$A" "$B" "$C" "$D" > phase2.csv
```

Raw files include infrastructure identifiers and remain outside Git. The
aggregate CSV is sufficient to check the reported pairwise differences.
