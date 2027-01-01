# Phase 3C · RQ1 zero-delay diagnostic

[Local recovery and completed CPU rehearsal](recovery/README.md) · GPU retry on hold after both repeatability checks failed.

**Stopped before pass 1 of 8.** Both allocations ended with errors. No
policy contrast, repeatability estimate, scored GPU measurement or capacity
drift estimate exists. The [Phase 3B gates](../phase3b/README.md) remain open.
No signed-delay treatment was run.

## What happened on NRP

Both attempts used the same host with two A100 SXM4 80 GB GPUs under Kata,
5 CPU cores requested and 6 allowed, 48 GiB memory, one replica per GPU.
Dynamo vLLM runtime 1.4.2 image digest
`sha256:b23ce9e87c413725024ddfd2e06c1e7da220eb48f8a93037f0b01d564b54bd13`,
vLLM 0.26.0, Qwen3-1.7B revision `70d244cc86ccca08cf5af4e1e306ecf908b1ad5e`.
The prior 3090 experiment used eight cores. Differences between these
allocations cannot isolate a hardware or instrumentation effect.

| Attempt | Pod start to container exit, UTC 2027-01-01 | GPU-hours | Outcome |
|---|---|---:|---|
| 1 | 08:15:33–08:31:36 | 0.535 | Three calibration rounds and capacity traffic. Missing percentile import prevented the pilot decision. |
| 2 | 08:45:45–08:56:13 | 0.349 | Completed the first concurrency sweep. Broken pipe while writing a priming POST for the next sweep. |

Two GPUs times 1,591 seconds gives **0.884 GPU-hours** including startup,
excluding queue time. This is an allocation estimate, not provider billing.
[Container samples](attempts.csv) cover 0.697 GPU-hours. Their means include
model loading, priming, low concurrency and shutdown. The second trace has
only 548 device samples over 559 seconds, so its 8.45% mean is especially
sensitive to uneven sampling. The first averaged 19.22%. Neither qualifies
as scored utilization. Early sequential reading on attempt 2 still left
roughly 124 seconds of weight loading versus 130 seconds on attempt 1.
Both jobs terminated and the staged model cache was removed.

The first fix adds the import and uses the same completion instant for the
rate and p95 windows. A regression test executes both sides of the 1.2 s
gate. Attempt 2 stopped before reaching it. Worker logs show graceful shutdown
before the engine health errors. A stale pooled socket is plausible but
unconfirmed. After attempt 2 the client now discards readable idle sockets
before sending. A local socket-pair test covers remote closure and checks
that an attempted POST is never replayed. Closure during send remains possible.
A local HTTP/1.1 server expired each connection after 200 ms of idle time.
All four requests succeeded over four separate connections. The final local
suite passed 239 tests with five skips. The transport change has yet to be
tested against the NRP frontend.

## What the worker evidence means

[Per-worker counts](startup-workers.csv) cover all available pre-pass traffic,
including warm-up and changes in calibration concurrency. We joined scheduler
admissions to the first schedule returning work for that local sequence
number. All 10,557 admissions matched. The four lane-specific p95 values
were 9.67 and 6.45 ms, then 2.80 and 4.37 ms. Waiting queue snapshots after
schedule returned were always zero. This timing excludes the client queue,
frontend and transport. Short waits before a snapshot remain possible.

Across both attempts, 204 intervals between consecutive nonempty worker
starts exceeded 150 ms after that lane's first admission. Only nine preceding
worker calls themselves exceeded 150 ms. Of the 204 intervals, 192 had a new
scheduler admission and 190 had their first such admission more than 100 ms
after the preceding worker start. Twelve had none. These categories can
overlap with a long call. Host call duration does not measure GPU kernel time.
Closed-loop priming and barriers can create quiet intervals by design.
Existing work can also be in flight before a new admission.

For RQ1, this supports measuring time before scheduler admission alongside
worker time. It cannot attribute the earlier scored pauses to frontend CPU,
network delay or GPU saturation. Driver timestamps and scheduler-local keys
do not provide an end-to-end request join. There is no evidence here to
rank feedback policies. Zero delay makes both rules choose the same lane
for identical state, while different completions can change subsequent state.
A difference would measure residual run variability under this control.

## Protocol and reproduction

Set `AA54_MEASURE=1` and `AA54_DIAGNOSTIC=1` with the measurement
sitecustomize module on the worker Python path. Keep the single-host
two-GPU service contract, pinned weights and default system ports 18301–2.
The driver invocation inside the prepared allocation was

```sh
python -u -m examples.dynamo_live54 --run --allocation-id "phase3c-$RUN" \
  --feedback-trial --phase3-screen --keepalive --concurrent-calibration \
  --rates 8 24 --requests 96 --blocks 6 --inflight 32 --outputs 16 64 \
  --sample-interval 2 --output "$out/report.json" --phase3c --delay-ms 0 \
  --slow-lane 0 --request-timeout 15 --pass-timeout 65
```

The diagnostic overrides the legacy six-block schedule with one ABBA BAAB
sequence. A uses feedback compute and B uses feedback endpoint. Replay one
trace at 95% of twice the slower lane's closed-loop completion rate. Each
pass drains, resets feedback, warms for 15 s and scores for 30 s. Stop for
request or probe failure, failed drainage, incomplete telemetry, either
GPU below 60% during scoring or mean client admission above 2 s.
Require absolute B minus A mean and the mean absolute adjacent repeat
difference (2–3 and 6–7) each at most 6 ms, pre/post rate drift at most
10%, and per-lane capacity p95 at most 1.2 s. Retain failed attempts.

From the repository root with private artifacts in stopped and stopped2
under RAW, reproduce the two published CSVs with

```sh
python -m unittest discover -s tests
python -m examples.phase3c_results "$RAW" docs/validation/nrp-dynamo-control/phase3c --stops
```

The stop analysis needs timing.json, report.json, whole.csv, aa54-batches.csv
and aa54-sched-*.csv per attempt. For a future complete allocation, omit
`--stops`, supply the single run directory and a fresh destination. Retain
the same telemetry plus exit-code, gpu.csv, run.log and pass-*.json.gz.
Raw records stay outside Git because they contain infrastructure identifiers.

Before another allocation, exercise the actual frontend with an idle
connection sweep, record socket age and closure events, and verify the
pilot on the exact packaged code. The remaining 209 two-GPU seconds under
the one-GPU-hour plan cannot cover even the 360 s of warm-up and scoring.
