# RQ1 · Phase 3C local recovery

**Hold the GPU retry.** The corrected rehearsal completed eight passes. Both
repeatability checks exceeded the 6 ms limits in the [Phase 3B plan](../../phase3b/README.md).
We applied those limits conservatively to the CPU rehearsal to decide whether
to spend another allocation. No NRP job or cache pod was started during recovery.

## Environment and limits

Docker Desktop, Linux x86-64, Python 3.12, ai-dynamo and ai-dynamo-runtime
1.4.2. A real Dynamo frontend routed requests in KV mode to two vLLM-style
Dynamo mockers using the Qwen3-1.7B tokenizer and configuration at revision
`70d244cc86ccca08cf5af4e1e306ecf908b1ad5e`. File discovery, TCP and ZMQ
replace cluster discovery and NATS. No inference weights, GPUs or Ray
allocation were involved. A default routing smoke test returned the wrong
workers. KV mode matched the production setting and verified worker identity.

The rehearsal runs the packaged collector, calibration, capacity, routing,
transport, trace, deadlines and drains. Its test harness substitutes client
in-flight counts for worker probes, placeholder files for scheduler hooks
and a fixed passing value for the GPU guard. Ignore all GPU lines in the
local console log. The saved summaries omit those values. No local result
validates CUDA utilization, vLLM scheduling or physical topology.

## Recovery checks

1. **Idle connections.** Two clients sent requests before and after pauses of
   0.25, 2, 6, 16 and 35 seconds. All 20 requests succeeded. The control
   retained its socket. The diagnostic discarded three connections idle for
   at least four seconds. Stopping a separate frontend reproduced BrokenPipeError
   on an unguarded socket. The guarded client observed the closure and completed
   its next request after restart. Normal idling alone did not reproduce the
   [original NRP failure](../README.md). The sweep shared mock workers during
   calibration for the first replay. The corrected run was separate.
2. **[Connection telemetry](local-sockets.csv).** The completed run recorded
   55,651 reuses and 1,005 new connections across 56,656 POSTs including probes
   and calibration. 941 expired and 64 closed at shutdown. There were no
   recorded transport failures or POST retries. The 95th percentile age at
   reuse was 42.33 s and idle time was 253 ms. Socket age and inactivity
   are different. The four-second limit is a precaution, not a measured
   Dynamo timeout. Only event times, local connection counters, usage counts
   and error classes are logged.
3. **[Packaged replay](local-passes.csv).** The original closed-loop pilot
   suggested 186.67 requests/s. Offering 177.33/s produced 6,665 successes
   in 65 seconds, 64 deadline timeouts and 1,251 requests that expired
   before dispatch. The failed row in the CSV reports successful scored requests
   only. It is excluded from contrasts. A short follow-up bracketed two
   2,124-request replays at 177/s with closed-loop rates of 166.4 and
   182.4/s. Round-robin achieved 96.56/s and feedback 93.96/s including
   drain. The discrepancy persists without adaptive routing. These checks
   do not isolate why the delivery modes differ.
4. **Startup and calibration.** A pinned Ray 2.55.0 wheel took 4.58 s to
   download locally and 3.98 s to install offline. Stage the download on
   CPU and set AA54_WHEELS to that directory. The startup script verifies
   the hash and needs no Ray network fetch in this mode. GPU startup savings
   remain unmeasured. Priming now sends eight prompts per lane at a time,
   retaining all 576 priming requests and all 15 measured sweeps. Priming
   totaled 15.55 s versus 74.32 s for the same workload at concurrency one.
   The estimated 58.76 s saving uses the level-one sweep as a proxy for
   sequential priming. Cache state and dispatch order may differ.

## Protocol amendment before the second run

The opt-in `--phase3c --paced-check` keeps the original closed-loop probe
and adds a separate 12 s round-robin replay with balanced token counts per
worker. Count completions from seconds 4 through 12. Use the lower of the
closed-loop rate and twice the slower paced worker's rate. Measure p95
from dispatch to completion in the paced check. Backlog during that probe
is excluded from this service metric. Repeat both checks after the eight
passes. This change affects load selection, so do not pool results with
the old protocol. The original 6 ms thresholds were unchanged.

| Check | Before | After |
|---|---:|---:|
| Closed-loop capacity, requests/s | 169.60 | 182.67 |
| Paced worker rates, requests/s | 48.625, 48.000 | 50.125, 50.750 |
| Selected capacity, requests/s | 96.00 | 100.25 |
| Maximum closed-loop p95, ms | 535.36 | 520.79 |
| Maximum paced service p95, ms | 1132.59 | 1103.88 |

Drift was 4.43% for paced capacity and 7.70% for closed-loop capacity.
The fixed rate was 91.2/s. Seed 54, 32 slots per worker, 15 s warm-up
and 30 s scoring produced 4,104 requests per pass, 2,736 scored. All
32,832 succeeded. Every decision matched both rules on its realized state.
The input digest was `d08b4c28be87a001eb7c06678391de43cc2dcb12df541428c542cccbb974e127`.

## Implications for RQ1

[Contrasts](local-contrasts.csv) use equal pass weights, A for feedback
compute and B for feedback endpoint. The B minus A differences were +32.72 ms
in ABBA and +38.20 ms in BAAB. The pooled +35.46 ms and adjacent repeat
differences of 15.30 and 14.15 ms show that this setup can generate sizable
apparent effects with the endpoint cost set to zero. One mock allocation
provides no independent uncertainty estimate or causal policy ranking.

[Latency by output length](local-lengths.csv) places the difference in
the client HTTP interval (+46.58 ms), partially offset by shorter admission
waits (−11.12 ms). HTTP includes frontend, transport and simulated service.
The total difference was +19.77 ms for 16 tokens and +51.14 ms for 64.
With equal counts, long outputs contribute about 72% of the pooled contrast.
Completions stayed within 90.73–91.00/s during scoring.

In pass 1, lane 0 received 41.5% of requests and 66.4% of output tokens.
In pass 2 it received 60.9% of requests and 37.6% of tokens. In passes
2–3 it served almost every short request, while in passes 5 and 8 the
same policy sent none of the short requests there. Identical decisions
on identical state allow different trajectories when completion times
change. This pattern motivates a fixed-assignment control. It does not
establish that routing caused the observed latency spread.

Next, freeze one assignment trace and repeat it with swapped worker IDs
and identical prompts. Compare within-assignment variability against live
feedback, separating length and worker. Keep the 6 ms checks and report
all runs before considering GPU validation.

## Reproduction

Use a disposable Linux environment with `ai-dynamo==1.4.2` and the model's
config.json, tokenizer_config.json, tokenizer.json and generation_config.json
in /model. Run the first two processes separately. Obtain both numeric
worker IDs from the mocker's WorkerKvQuery lines. Run the remaining scripts
from the repository root. Use fresh output directories.

```sh
python -m dynamo.mocker --model-path /model --num-workers 2 --discovery-backend file \
  --request-plane tcp --event-plane zmq --num-gpu-blocks-override 4096 --max-model-len 4096
python -m dynamo.frontend --router-mode kv --http-port 8081 --discovery-backend file \
  --request-plane tcp --event-plane zmq
python -m examples.phase3c_idle /idle "$W0" "$W1"
python -m examples.phase3c_recovery /local/paired "$W0" "$W1"
python -m examples.phase3c_local_report /local /aggregates
python -m unittest discover -s tests
```

The published CSVs also include the initial failed archive under trial.
Raw requests, worker identifiers and infrastructure logs remain local.

[Phase 3D fixed replays, output-length controls and feedback sensitivity](../../phase3d/README.md)
