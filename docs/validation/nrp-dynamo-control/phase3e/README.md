# RQ1 Phase 3E · Service correction and worker specialization

**Hold NRP.** Disabling the adaptive service correction reduced mean job
completion time (JCT) in every matched seed. The primary zero-delay contrast
and adjacent repeat difference both exceeded the existing 6 ms limits.
No NRP resources were requested.

## Primary test

The [primary sequence](primary.csv) used seed 54, α = 0, and ABBA BAAB
where A is compute-aware and B is endpoint-aware. Both policies still use
the frozen concurrency curves, length, active work and pending queues.
Only the multiplier learned from completed HTTP requests is fixed at one.
Endpoint cost was zero. On every realized decision both rules agreed.
Because completions change future state, this does not force identical
routing trajectories.

| Check | Measurement | Limit | Result |
|---|---:|---:|---|
| Absolute B minus A mean JCT | 10.445 ms | 6 ms | Fail |
| Mean absolute adjacent repeat difference | 6.301 ms | 6 ms | Fail |
| Paced capacity drift | +1.61% | 10% magnitude | Pass |
| Closed-loop capacity drift | +4.88% | 10% magnitude | Pass |
| Maximum capacity probe service p95 | 1168.69 ms | 1200 ms | Pass |
| Request failures | 0 | 0 | Pass |

[Contrasts](local-contrasts.csv) were +10.03 and +10.86 ms across the
two halves. B repeats differed by 8.72 ms and A repeats by 3.88 ms.
[By output length](local-lengths.csv), B minus A was +4.34 ms for 16
tokens and +16.55 ms for 64. Of the overall +10.45 ms, +9.43 ms came
from the client HTTP interval and +1.02 ms from admission. HTTP includes
frontend, transport and simulated generation. No topology penalty was
present, so these are control differences. See [pass details](local-passes.csv)
and [socket counts](local-sockets.csv).

[Phase 3D](../phase3d/README.md) reported 20.36 and 13.47 ms at α = 0.025.
Both numbers decreased here, but calibration, arrival rate and worker
instances also changed. Use the separate matched comparison below to
evaluate the effect of α within this simulation.

## Four matched workload seeds

Each new seed had four compute-aware trials, twice per α. The α sequence
was 0, .025, .025, 0 for seeds 154 and 354 and reversed for 254 and 454.
Each setting appears twice in each position across seeds. These are
different workload streams on one pair of mockers. They do not provide
independent infrastructure replications. The two repeats of each α within
a seed are a sensitivity check, separate from the primary adjacent-repeat gate.

| Seed | JCT at 0 (ms) | JCT at .025 (ms) | .025 minus 0 (ms) |
|---|---:|---:|---:|
| 154 | 645.11 | 697.26 | 52.15 |
| 254 | 653.53 | 681.63 | 28.10 |
| 354 | 644.91 | 709.12 | 64.21 |
| 454 | 650.82 | 706.44 | 55.61 |
| Mean | 648.59 | 698.61 | 50.02 |

[Paired runs](paired.csv) and [per-seed aggregates](seeds.csv) weight
passes and seeds equally. Mean JCT fell 7.16% relative to .025. An
exploratory paired t interval across seeds is 25.41–74.63 ms (95%, 3 df).
It assumes independent, approximately normal seed differences. With
only four seeds and shared workers this is fragile. A two-sided exact
sign test gives 0.125 for four concordant differences. Avoid claims of
general statistical significance or physical GPU improvement.

| Matched metric | α = 0 | α = .025 |
|---|---:|---:|
| Mean of pass p95 JCT (ms) | 1120.79 | 1203.60 |
| Admission (ms) | 10.01 | 81.35 |
| HTTP (ms) | 638.57 | 617.26 |
| Short JCT (ms) | 283.61 | 310.44 |
| Long JCT (ms) | 1013.57 | 1086.79 |
| Absolute within-seed repeat gap (ms) | 10.34 | 29.48 |
| Request share deviation (pp) | 0.61 | 8.44 |
| Requested token share deviation (pp) | 5.34 | 16.33 |
| Mean 5 s token share deviation (pp) | 5.38 | 16.39 |
| Length specialization (pp) | 19.83 | 82.58 |

Share deviation is the absolute difference between worker 0's share and
50%, in percentage points, computed before averaging. Specialization is
the absolute difference between the percentages of all short and all long
requests assigned to worker 0. A value of 100 means complete segregation.
The round-robin assignment computed offline on the same inputs had 0.68 pp
token deviation and 1.27 pp in five-second windows. It was not executed
for latency. Requested output tokens omit prompt cost, batching and
partially completed work. Balanced shares alone do not establish optimality.

With α = 0 the admission reduction of 71.33 ms outweighed a 21.31 ms
increase in HTTP duration. This pattern is consistent with less queue
buildup when workers specialize less by length. It does not isolate
specialization as the causal mechanism. The current router logs outstanding
tokens but its lane score uses length-conditioned service and queue estimates.
No new explicit token-balancing penalty was tested.

## Scope and reproduction

A fresh Linux Python 3.12 container ran the real Dynamo 1.4.2 KV frontend
and two simulated workers with the Qwen3-1.7B tokenizer and config. Use
the [Phase 3C setup](../phase3c/recovery/README.md) with file discovery,
TCP and ZMQ. The primary CPU harness stubs GPU activity and worker probes.
Ignore the fixed GPU guard in the raw console log. No physical inference,
network topology, GPU occupancy or real vLLM queue measurements are claimed.

Fresh closed-loop capacity was 174.93/s before and 183.47/s after the
primary sequence. Paced capacity was 93.0/s and 94.5/s. The offered rate
was 95% of 93.0, or 88.35/s, with balanced count rounding. All 24 passes
used the same calibration, 32 slots per worker, six seconds of recovery,
15 seconds of warm-up and 30 seconds of scoring. The 16 supplemental passes
followed the primary post-probe without another calibration. Each pass
had 3,976 requests including 2,650 scored. The audit checked 95,424
requests including 63,600 scored, excluding probes and calibration.
Workload digests in the CSVs exclude the selected route.

Run sequentially with fresh directories and worker IDs W0 and W1.
Use a separate RAW directory for each complete experiment.

```sh
python -m examples.phase3c_recovery "$RAW/primary" "$W0" "$W1" 0
python -m examples.phase3e "$RAW/primary" "$RAW/paired" "$W0" "$W1"
python -m examples.phase3e --audit "$RAW" "$OUT"
python -m examples.phase3c_local_report "$RAW" "$OUT"
python -m unittest discover -s tests
```

For the next control, repeat α = 0 with fresh worker pairs and
counterbalance initial policy label. Compare lower and current loads
with fixed arrivals inside each pair. Retain the original 6 ms limits.
No policy advantage can be attributed to endpoint awareness here.

[Phase 3F load screening and independent confirmation](../phase3f/README.md)
