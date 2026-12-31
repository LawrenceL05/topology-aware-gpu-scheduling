# RQ1 resource efficiency protocol

[Phase 1 local results](phase1.md) cover connection reuse, probe frequency and
logging. Per-process CPU sampling is implemented for feedback trials. Live
verification and the direct backend remain open. Generate the proposed order
with `python examples/feedback_pilot_plan.py`. The CSV is a design matrix.
Use `python -m examples.feedback_cpu_audit RUN_DIRECTORY` after feedback_results.

## Evidence from the 31 December RTX 3090 pair

216 passes, including the repeated static compute control. At 105% of the initial
pilot rate, 36 passes averaged 1.802 ms before submission and 19,934.744 ms from
submission to dispatch. Engine queue deltas averaged 0.041 ms over complete passes.
No successful scored snapshot saw vLLM waiting work. The admission cap can hide
upstream demand from the engine. HTTP service still averaged 1,179 ms.

Round-robin only at this load, in chronological block order:

| Block | Completed/s | Batch | Median step interval ms | GPU % | Frontend cores |
|---|---:|---:|---:|---:|---:|
|1|53.3|26.6|19.8|17.1|0.333|
|2|44.1|26.9|24.7|14.2|0.334|
|3|37.5|26.4|25.9|11.8|0.315|
|4|40.2|26.8|27.5|12.6|0.307|
|5|79.2|23.3|11.2|26.6|0.320|
|6|84.9|26.0|12.2|26.8|0.307|

Step intervals use consecutive worker execute_model start timestamps with
16–32 requests in the first step. These are host timestamps, not kernel timings.
GPU and completion statistics use scored windows. CPU counter differences cover
the entire pass, including warm-up and drain. Repeated blocks have different
prompt permutations. CPU scope is uncertain under Kata. The observed cgroup
averaged 2.744 cores despite a 2-core container request and one runtime overhead
core. Both quota periods and throttling counters stayed zero. Do not infer an
exact saturation percentage. The named frontend process averaged 0.291 cores.
Only that process was sampled. Worker CPU, host steal time, device clocks,
network latency and frontend residence times were not isolated.

## Proposed screening sequence

1. Offline first. Exercise a local mock server under the same 32-client limit.
   Compare fresh versus pooled connections, 200 ms versus 2 s polling and
   a synthetic no-poll control. Validate request identity, output lengths,
   timer resolution, open-loop pacing and retry behavior.
2. If authorized later, start with one GPU, current 0.6B model, mixed 16/64
   output tokens, identical prompts, verified cache state and fixed offered
   rate from a separate single-device pilot. First test sparse polling, then
   connection reuse. Skip remaining contrasts as soon as an acceptable
   configuration is reproduced. Cap total allocated time including startup
   at 30 minutes. Stop on request errors, missing core telemetry, failed
   drainage, sustained low useful throughput or excessive queue growth.
3. The full design has 16 windows of 51 s each, 13.6 min before extra drain,
   setup and reconfiguration. CPU changes require separate allocations unless
   enforced with verified local CPU quotas. Match hardware and record host
   differences. Direct vLLM is diagnostic only. Match backend configuration,
   tokenization, output verification, arrival trace and cache state. Treat
   restarts and different hosts as confounders. Stop at the budget even if
   contrasts remain incomplete.
4. Measure useful output tokens per allocated GPU-second including startup,
   per-process CPU time for driver, frontend and workers, CPU pressure and
   throttling, device clocks, power, GPU utilization, batch cadence, TTFT,
   p95 JCT and dispatch lag. Record effective CPU limits and process scope.
   Compare matched pairs in both orders. The offline screen requires at least
   85% sampled GPU utilization, a five percentage point increase, 10% more useful
   tokens per GPU-second and at most 10% higher p95 in both pairs. These are
   proposed engineering targets. A good baseline may be retained without
   requiring further improvement. Check whole-job utilization separately.
5. If still inefficient, test a longer representative input or larger model
   as a distinct workload. Do not add dummy work. Preserve low-load questions
   in simulation and label any resulting change to the live RQ1 scope.
6. Only after screening, compare feedback compute and feedback endpoint on
   two GPUs with one static compute repeat pair, zero and reversed 12 ms
   controls, short interleaved blocks and fixed recovery plus verified drain.
   Estimate capacity again before each block with an independent probe.
   Freeze the rate within each matched set. Flag drift above 10% for the
   entire block and report all observations. Predefine the budget and paired
   precision target using pilot variation before expanding to five policies.
   Never silently pool different hardware or model sizes.
