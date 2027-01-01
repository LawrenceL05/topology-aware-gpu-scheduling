# Phase 2C confirmation protocol

Before GPU submission, fix Qwen3-1.7B at the Phase 2B revision, 16/64
output tokens, 32 slots and one L40S. Pre-stage weights on CPU. Use one
pod with a 1,770 s deadline and no retry. Start 1 Hz nvidia-smi at container
entry and retain the 200 ms NVML measurements for requests. Report startup
and whole-run activity separately from the active-window engineering target.

Run baseline then pooled closed-loop for 70 seconds each, 10 s warmup and
three 20 s windows. Require p95 at most 1,200 ms in every window for each.
Use 95% of the lower average completion rate for all four open-loop passes.
This tests sustained service at 32 slots, not the maximum capacity over
all concurrency settings. The probes use the respective transports without
HTTP metrics polling. Require healthy telemetry, valid worker identities,
matching outputs, successful drainage and no request failures.

Replay optimized/baseline then baseline/optimized. Each pair must match
traces, achieve at least 85% active GPU busy in the optimized arm, retain at
least 95% of baseline output throughput both in-window and including drain,
and keep optimized p95 at most 1.10 times baseline and at most 1,200 ms.
These are prospective engineering tolerances, not a significance test or
an NRP policy. They replace the Phase 2B relative gain requirements only
for this new confirmation. Retain both orders even if one misses a target,
except for resource or safety stops. Stop if mean activity over the last
250 samples of a probe is below 50%, on errors or failed drainage, or
if a replay exceeds 2 s mean client delay or half the intended request
volume is missing from its scoring window. No Phase 3 unless all checks pass.

## Verified results · 1 January 2027 UTC

Passed on one L40S with Qwen3-1.7B revision
`70d244cc86ccca08cf5af4e1e306ecf908b1ad5e`. The prospective protocol
was committed as c6348f7. [Replay aggregates](phase2c.csv) were recomputed
from raw request, GPU and batch logs. The warm deployment served 18,680
validated replay requests across four passes with no replay failures.
The model was staged by a CPU pod, then copied to the GPU pod.

| Closed-loop client | First 20 s req/s, p95 ms | Second | Third | Average req/s |
|---|---:|---:|---:|---:|
| Fresh | 110.70, 455 | 111.15, 461 | 110.45, 460 | 110.77 |
| Pooled | 106.70, 461 | 109.95, 463 | 111.05, 454 | 109.23 |

Replay rate was 103.772 requests/s for both pairs. The two blocks use
different shuffled traces. Within each block the prompts, arrival times,
worker and requested lengths match. The first 15 s warm the queue. The
following 30 s determine the completion-window means and nearest-rank p95.

| Order | Client | Busy % | Output tokens/s | Including drain | Mean ms | p95 ms | Executor wait ms¹ |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Pooled | 98.91 | 4158.9 | 4115.8 | 288.3 | 470.9 | 5.53 |
| 2 | Fresh | 96.18 | 4156.8 | 4115.0 | 528.9 | 1143.4 | 234.54 |
| 3 | Fresh | 97.87 | 4161.6 | 4114.6 | 299.4 | 498.9 | 10.96 |
| 4 | Pooled | 99.48 | 4161.1 | 4115.3 | 282.5 | 450.1 | 3.07 |

¹ Mean over arrivals scheduled within the window. Only the pooled client
uses two-second metrics polls. Fresh connections use 200 ms polling.

Pooled p95 fell 58.8% and 9.8% respectively. Executor waiting explained
229.0 of 241.2 ms in the first arrival-based mean improvement and only
7.9 of 16.8 ms in the second. No sampled engine waiting gauge was positive.
Throughput including drain changed by under 0.03% in each pair. These data
support retaining the pooled configuration for routing experiments, but
provide no evidence of a capacity gain. They cannot isolate polling from
transport, separate drift from trace effects or prove a routing advantage.

From 06:51:31 to 07:06:48 UTC the container ran 917 s. Of 914 one-second
samples, 570 read zero and the overall mean was 34.99%. The longest sample
gap was 1.384 s. The first capacity telemetry began 568.8 s after container
start. Pod start to exit was 953 s (0.265 GPU-hours as an allocation proxy).
The 99.19% optimized replay mean cannot represent whole-job utilization.
EngineDeadError was logged after the engine manager shut down, following
the final drain. The container exited zero. There was also a shared-memory
cleanup warning. Review teardown before making long-lived deployments.

Run the [Phase 2 command](phase2.md) with `--confirm --outputs 16 64`.
Capture 1 Hz nvidia-smi timestamp, utilization.gpu and memory.used as
whole.csv without headers or units and the Kubernetes container termination
record as timing.json. Run `python -m examples.phase2c_audit RUN_DIRECTORY`
for the timeline audit and `python -m examples.phase2_results RUN_DIRECTORY`
for the aggregate CSV. Raw logs stay local.
