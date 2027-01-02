# Phase 3G · RQ1 capacity stabilization

The selected **30 s closed-loop warm-up** passed both screening trials and
both held-out eight-pass controls at 70% load. The independent audit verified
46,848 policy requests, including 31,232 scored arrivals. Probes and
readiness traffic are excluded. These are CPU simulation results.

## Design

The local setup follows [3F](../phase3f/README.md). It uses the real
Dynamo 1.4.2 KV frontend with file discovery, TCP, ZMQ and two Dynamo
mockers in a single Linux container. Each trial restarts both the frontend
and mocker process and verifies new worker IDs. There is no GPU telemetry
in these local runs. All admission and service estimates use the
[frozen calibration](../phase3f/frozen/report.json) with α = 0. Workload
generation uses 70% of 93 requests/s, or 65.1/s before rounding.

The treatment changes only the closed-loop capacity warm-up. Keep its
30 s measurement window, 32 concurrent streams per worker, alternating
16 and 64 token outputs, and twice the slower worker's completion rate.
Immediately replenishing completed requests holds concurrency high.
The paced check uses a scheduled 12 s round-robin trace at the closed-loop
estimate with equal token counts per lane and scores completions in [4,12)
seconds. Its capacity is capped at the closed-loop estimate. The two
estimators see different workloads and should be reported separately.

Each pair gets eight readiness requests, a first closed and paced probe,
then a second set. In screening, a six-second pause separates the probes.
For confirmation, eight policy passes intervene before that pause.
Each closed-to-paced transition also includes the existing drain interval.
Local probe samples are placeholders. Completion, target and output
checks come from HTTP replies and the driver. The 30 s setting is specific
to capacity measurement. Policy warm-up remains 15 s with 30 s scored.

## Screening

Use 15, 30, 60 seconds on seed 1054 and reverse order on 1154. Each trial
uses a separate worker pair. Reject settings with either absolute drift
over 10% or maximum per-worker capacity p95 over 1,200 ms in either trial.
Among eligible settings minimize maximum absolute drift across the two
estimators and two trials, breaking ties in favor of the shorter duration.
Ineligible settings remain in [the screen](screen.csv). The predeclared
fallback permits diagnosis only if none qualifies.

| Warm-up | Seed | Closed change | Paced change | Maximum p95 (ms) | Passed |
|---:|---:|---:|---:|---:|---|
| 15 s | 1054 | +17.48% | +0.51% | 1155.22 | No |
| 30 s | 1054 | +4.35% | +0.26% | 1187.67 | Yes |
| 60 s | 1054 | +0.57% | +1.86% | 1171.90 | Yes |
| 60 s | 1154 | +21.48% | +6.34% | 1172.13 | No |
| 30 s | 1154 | +4.27% | +7.52% | 1172.22 | Yes |
| 15 s | 1154 | +4.91% | 0.00% | 1172.28 | Yes |

The highest worst-case drift at 30 s was 7.52%. The 60 s result rules
out assuming a monotonic relationship between warm-up and stability.
The treatment is confounded with fresh process state in each individual
trial. Two trials per setting do not establish a universal optimum.

## Examining the drift

[Frontend timing](timing.csv) uses five-second completion bins. We
identify probe bursts from pauses over three seconds, remove the eight
initial readiness replies, and approximate each start from the earliest
completion timestamp minus logged elapsed time. These are combined
frontend rates, while [the decision probes](probes.csv) use the slower
lane and client timestamps. The following timing figures average the
six complete bins in each scored window, giving bins equal weight.

* Pair 0, 15 s. Mean reported inter-token time fell from 10.38 to
  7.98 ms. First-token latency changed from 41.87 to 42.99 ms.
* Pair 3, 60 s. Inter-token time fell from 10.13 to 8.07 ms. First-token
  latency changed from 42.83 to 42.95 ms. The first closed probe stayed
  near 153–157 total completions/s across all six 15 s intervals.

The fraction of long outputs stayed within 0.2 percentage points of 50%
in these four scored windows. This associates faster simulated token
generation with the drift. The logs do not identify why generation sped
up. No conclusion about physical GPU clocks or real decoding follows.

## Held-out zero-delay controls

On two further fresh pairs, swap worker mapping and reverse initial policy
labels across blocks and seeds. A is compute-aware, B endpoint-aware.
For each seed, require both absolute B minus A mean JCT and mean absolute
adjacent repeat difference to be at most 6 ms. Retain the two capacity
drift checks, latency guard and 2 s mean admission guard. Do not reselect.

| Seed | Order | B − A | Repeat | Closed drift | Paced drift | Peak probe p95 |
|---|---|---:|---:|---:|---:|---:|
| 1254 | ABBA BAAB | +1.69 ms | 1.42 ms | +2.94% | −0.78% | 1139.95 ms |
| 1354 | BAAB ABBA | −2.22 ms | 3.91 ms | −2.27% | +1.34% | 1123.95 ms |

The [16 passes](passes.csv) average 518.93 ms for A and 518.67 ms for B.
Mean admission was 0.38 ms for both. For seed 1354 the individual absolute
adjacent gaps were 7.18 and 0.64 ms. The gate uses their mean. See
[confirmation](confirmation.csv) for the separate blocks. The two signed
contrasts point in opposite directions. Treat the pooled −0.26 ms as a
descriptive negative control, not a routing benefit. With no endpoint
penalty, the two rules agree on identical state. Two local pairs cannot
establish equivalence across independent physical allocations.

## Reproduction

Use the [Phase 3C environment](../phase3c/recovery/README.md), with a
fresh Linux Python 3.12 container, four model metadata files in /model
and port 8081 free. The program starts its own workers. Use a new private
RAW directory and a separate OUT directory. Keep large frontend logs in
RAW for timing analysis. The audit can run without the frontend logs.

```sh
python -m unittest discover -s tests
python -m examples.phase3g "$RAW" docs/validation/nrp-dynamo-control/phase3f/frozen
python -m examples.phase3g_results "$RAW" "$OUT"
python -m examples.phase3g_timing "$RAW" "$OUT"
```

The live driver adds `--capacity-warmup 30` alongside `--diagnostic-load 70`,
`--phase3c --paced-check --feedback-alpha 0 --delay-ms 0`. It calibrates
on its own hardware. Other runs retain the prior 15 s default.
