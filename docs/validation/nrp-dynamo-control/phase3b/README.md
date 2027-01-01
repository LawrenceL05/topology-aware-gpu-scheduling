# RQ1 Phase 3B · offline diagnosis and next design

**The measured 25.88 ms average advantage does not establish a topology
benefit.** In the [Phase 3 screen](../phase3.md) each of the six slower
feedback passes had a long worker interval. All six faster passes avoided
one. This association includes both zero-delay comparisons. Execution order,
trace, evolving feedback, rate and timing remain competing explanations.
A routing policy could itself contribute to a pause. Retain every pass.

![Matched latency and longest worker interval](pairs.svg)

## Data and checks

One two-RTX-3090 allocation, Qwen3-1.7B, 14 passes, 107,304 replay
requests, 71,536 scored arrivals including 61,344 feedback decisions. The
other two passes are static repeats. The audit checks worker and token
identity, trace fingerprints, timestamps, sample coverage, worker-to-GPU
mapping and reconstructed policy choices. There were 249,686 batch records
overall including setup and probes. The 30 s scoring windows contain
107,785 batch starts and 4,144 GPU samples across devices. Windowed
quantities are descriptive. Neither requests nor windows are independent
replications. The unit for a future uncertainty estimate is the allocation.

## 1. Latency drift

[Five-second arrival windows](windows.csv) show bursts rather than a
uniform first-to-last trend. The six window means in zero-delay pass 5
were 421, 665, 1,000, 535, 416 and 336 ms. In pass 14 the means were
335, 471, 400, 1,031, 739 and 580 ms. Admission contributed 680 ms
in the peak window of pass 14, compared with 7 ms immediately before it.

Across 72 feedback windows, the Pearson correlation of mean latency with
admission was 0.993 and with HTTP duration 0.454. Admission is a component
of latency, so the first correlation is partly mechanical. Equal weighting
of windows gives the following descriptive comparison. The grouping is
exploratory and was identified after looking at the traces.

| Feedback pass group | Mean latency ms | Admission ms | HTTP ms | GPU busy % | Mean of window median step intervals ms |
|---|---:|---:|---:|---:|---:|
| No interval over 150 ms | 386.57 | 41.64 | 340.80 | 95.66 | 7.379 |
| At least one interval over 150 ms | 518.28 | 160.93 | 353.27 | 93.05 | 7.393 |

Admission accounts for about 91% of the 131.71 ms group difference.
Admission spans scheduled arrival to dispatch. HTTP excludes the artificial
post-response sleep. This comparison does not estimate a treatment effect.

## 2. Replica backlog

[Lane windows](lanes.csv) pair each five-second period with its GPU and
worker. Excess is max(outstanding minus 32, 0) on the selected lane before
assignment. It is a lower bound on pending work, not a direct count of the
engine queue. Across the 144 feedback lane-windows, mean excess correlated
with mean executor delay at 0.986. The long-interval group had 13.23 excess
requests on average versus 3.22 in the other group. Selected lanes were at
or above 32 outstanding on 66.3% vs 48.0% of decisions, averaging lane
windows equally. The sampled engine waiting gauge never rose above zero.

Two distinct behaviors matter. In pass 14, request-weighted executor waits
were 246 and 223 ms, so congestion affected both lanes. Static passes 3
and 6 instead concentrated long generations on lane 0. Only 1.23% of that
lane's requests were short versus 80.08% on lane 1. Executor waits were
982 vs 4.8 ms and 1,115 vs 7.7 ms. Track token mix as well as request count.

## 3. Feedback errors

[Prediction aggregates](predictions.csv) use the realized chosen lane only.
Wait is decision to dispatch. HTTP is a service proxy including the serving
stack. MAE is mean absolute error in milliseconds, weighted by request count.

| State at assignment | n | Actual wait | Predicted wait | Wait MAE | HTTP MAE |
|---|---:|---:|---:|---:|---:|
| Below 32 outstanding | 26,607 | 0.32 | 0.00 | 0.32 | 25.22 |
| At least 32 outstanding | 34,737 | 176.08 | 171.07 | 50.66 | 40.51 |
| All feedback | 61,344 | 99.85 | 96.87 | 28.83 | 33.88 |

Of 28,682 zero predictions, 610 (2.13%) waited over 10 ms, including
485 at or above the cap. The small aggregate bias hides much larger errors
under contention. HTTP MAE was 20.47 ms for short outputs and 47.29 ms
for long outputs. Combined wait plus HTTP MAE was 55.65 ms excluding the
known injected penalty. It exceeds 12 ms, but chosen-lane error does not
directly measure error in the difference between lanes. Validate a
remaining-service estimate conditioned on age, length and observed
completion cadence on held-out data before changing production routing.

## 4. GPU activity and batch cadence

[All pass maxima](maxima.csv) and [intervals over 150 ms](pauses.csv)
use consecutive host execute_model start timestamps within the same
45 s pass including warm-up. GPU timestamps and request clocks are
aligned at recorded pass start. Treat sub-millisecond alignment as approximate.

Nine intervals lasted 427–1,297 ms across passes 2, 5, 8, 10, 11 and 14.
The split persists with thresholds from 100 through 800 ms. The minimum
observed outstanding count on the affected lane at decisions inside each
interval was at least 41. The preceding logged calls had only one or two
scheduled requests and took 0.8–2.5 ms. Almost all the interval occurred
between calls. In pass 14, lane 1 had 35 new assignments and no dispatch
or completion during a 1.297 s interval. One gap began during warm-up at
14.60 s. The slower passes were not identified by a gap filter in the
original experiment.

The main diagnostic is a gap in logged nonempty steps despite client
demand. The logs cannot distinguish transport stalls, frontend residence,
engine scheduling, omitted empty steps or a logging pause. Median cadence
alone hides this tail. Collect synchronized frontend receive, queue
entry, worker dispatch, token progress, response release, empty-step
counts and GPU clocks in the next pilot. Do not discard slow passes.

## 5. Penalty sensitivity

[Fixed-state choices](choices.csv) recompute ranking at the recorded
state without feeding changes back. [Dynamic replays](replay.csv) run the
actual feedback router in a local event loop with two 32-slot FCFS lanes.
Each of four zero-delay traces is replayed with both policies at zero and
at five penalties in both directions (88 runs). A penalty occupies the slot
after HTTP. Time ties use request index. The 0 ms control gives identical
simulated choices and latency under either policy. Negative deltas favor
endpoint feedback.

| Penalty ms | Immediate changes, slow lane 0 / 1 | Mean endpoint minus compute ms | Range across source and direction ms | Endpoint wins |
|---:|---:|---:|---:|---:|
| 0 | 0 / 0% | 0 | 0 | 0/4, all ties |
| 3 | 5.94 / 6.32% | −0.04 | −1.16 to +2.30 | 4/8 |
| 6 | 11.15 / 11.63% | +1.12 | −0.52 to +6.74 | 3/8 |
| 12 | 19.89 / 20.66% | +2.04 | −7.62 to +10.41 | 1/8 |
| 24 | 31.82 / 32.81% | +3.92 | −3.55 to +10.28 | 2/8 |
| 48 | 40.53 / 43.75% | +33.32 | +7.45 to +150.13 | 0/8 |

At 12 ms the simulation saved 0.26 ms of direct penalty on average but
added about 2.30 ms of waiting. The event loop holds each request's
observed HTTP duration fixed even when its endpoint and batch change.
It omits new hardware contention, host scheduling and batch formation.
Zero-delay means were within 5.1 ms of the four source means, in part
because service times are reused. These are sensitivity scenarios, not
validated counterfactuals, independent trials or a replacement for the live
result. The disagreement in sign is a reason to measure queue dynamics.

## 6. Prospective counterbalanced design

[Design matrix](design.csv) is an offline plan only. A is feedback compute
and B is feedback endpoint. Positive delay adds 12 ms to lane 0, negative
to lane 1. Use six independent same-hardware allocations for a complete
cycle of the six delay permutations. Each allocation uses one frozen
16/64-token trace, with one seed per allocation, and one common rate
for all three conditions. Within each condition run ABBA and BAAB on the
exact same inputs. This balances each policy at every position, crosses
both orders with the same rate and trace and supplies identical-policy
adjacent repeats. This balances positions and condition order, but it
does not remove every carryover effect.

- **Budget.** The 144-pass matrix is a ceiling for one cycle, not permission
  to launch it. First use one eight-pass zero-delay diagnostic at 95% of
  a fresh two-worker sustainable rate with the Phase 2C latency bound.
  Use a 30-minute two-GPU pod cap (one GPU-hour maximum) and stop on
  errors, incomplete telemetry, failed drainage, either scored GPU below
  60%, or mean admission over 2 s. No automatic expansion. Retain every
  observation and document stops. If the controls remain noisy, resolve
  the worker gaps before allocating more GPUs.
- **Comparability.** Fix rate within allocation, use the same pool warm-up,
  reset feedback state, prime both workers symmetrically, verify drain,
  use six seconds of recovery and 15 s warm-up plus 30 s scoring. Probe
  capacity again after the allocation and flag drift above 10% without
  dropping the allocation. Log whole-container activity and startup cost.
- **Primary estimand.** Within each allocation average B minus A mean
  arrival-based completion time over both orders and nonzero directions.
  Report zero-delay B minus A separately and subtract it in a prespecified
  sensitivity contrast. Report p95, throughput, queueing and step gaps
  separately. Preserve the full data in the primary comparison. Treat gap
  strata as diagnostics only.
- **Precision.** The proposed minimum useful effect is 12 ms. For planning,
  target an allocation-level 95% interval half-width of 6 ms. Require the
  absolute zero contrast and mean absolute adjacent repeat difference to
  be at most 6 ms in the diagnostic before expansion. Estimate uncertainty
  across independent allocations with a paired t interval and show each
  allocation. Six allocations balance order but cannot guarantee precision.
  If intervals remain wide report uncertainty and plan a new cycle rather
  than sampling until a favorable result. A separate physical-path experiment
  is required before generalizing beyond synthetic post-response delay.

## Reproduce

From the repository root with the original Phase 3 artifacts, run:

```sh
out=docs/validation/nrp-dynamo-control/phase3b
python -m examples.phase3b "$RUN_DIRECTORY" "$out"
python -m examples.phase3b_chart "$out"
python -m unittest discover -s tests
```

The raw directory includes report.json, exit-code, pass-*.json.gz, gpu.csv
and aa54-batches.csv. The published CSVs omit infrastructure identifiers.
They support aggregate analysis without access to the raw allocation logs.

[Phase 3C instrumentation and pre-pass stops](../phase3c/README.md)
