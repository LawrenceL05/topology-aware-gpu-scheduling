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
