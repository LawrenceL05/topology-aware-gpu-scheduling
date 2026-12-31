# Matched routing comparison (#54)

The driver reuses [the concurrent control](concurrent.md) for deployment, worker
verification, open-loop arrivals, sampling and cleanup. No live result is claimed.
Before evaluation, use #66 to choose rates, blocks and admission limits. Repeat
on independent allocations and compare block differences against matched A/A
variation. Keep raw logs and review engine batching and queue metrics separately.

## CPU example

Save this illustrative calibration as synthetic.json in the working directory.
Each pair follows the --nodes order. Replace these values with independently
measured, frozen estimates for the exact serving configuration before a live run.

    {"compute_ms":{"16":[10,12],"64":[40,48]},"endpoint_ms":[5,1],"near_ms":2}

    python -m examples.dynamo_policy_compare --plan-only --allocation-id synthetic --rates 10 200 --requests 12 --blocks 6 --inflight 2 --service-slots 2 --calibration synthetic.json --output plan.json

The plan uses symbolic target IDs and contains no measurements. On prepared
Linux GPU hosts, use --run with a fresh output path and allocation ID. Keep the
control's environment variables and dedicated frontend. Each exact prompt is
primed on both replicas before the three timed passes, whereas the A/A control
primes only the fixed target. Check warm-cache comparability before interpreting
small differences.

## Reading the decisions

Round-robin alternates A and B, starting at A. Compute minimizes estimated wait
plus service time. Endpoint adds fixed per-replica overhead to that sum. For an
idle pair with 10 and 12 ms compute and 5 and 1 ms overhead, compute chooses A
and endpoint chooses B (13 ms versus 15 ms). Exact ties follow round-robin.

Each policy starts a fresh virtual queue at each block. At each scheduled arrival
the earliest free slot on each replica determines the predicted wait. Assignment
occupies that slot for the calibrated service time. Endpoint delay only affects
ranking. Set --service-slots explicitly for a fixed-width model (default 1). A frozen profile overrides this per replica. --inflight only limits actual HTTP dispatch. This is an approximation of concurrent
service, not a measurement of vLLM queues. Plans never consume evaluation timings.
The six block orders cover all permutations before repeating.

Each block records mean per-request JCT ratios relative to matched round-robin
requests, mean and nearest-rank p95 JCT, and endpoint minus compute differences.
Negative differences favor endpoint. Same-state flips compare both scores on
the endpoint policy's own queue history. Actual route changes compare independent
policy histories. Near decisions use an inclusive absolute compute-score gap
of near_ms. Failed passes halt the replay and incomplete blocks have no comparison.


## Concurrent service calibration

On a prepared two-GPU single host, run the following command from the
repository root with the worker instrumentation from deploy/measurement
enabled and AA54_MEASURE=1. Use a fresh output directory per allocation.

    python -m examples.dynamo_live54 --run --concurrent-calibration --allocation-id example --rates 8 24 48 128 --requests 96 --blocks 6 --inflight 32 --outputs 16 64 --sample-interval 0.2 --output report.json --delay-ms 12 --slow-lane 0

Both workers concurrently replay 96 primed prompts per level at 1, 4, 8, 16
and 32 outstanding HTTP calls per worker. Three repetitions use forward,
reverse and mixed order. Rate includes drain time. Fit the smallest level
that reaches 90% of the best median rate separately on each GPU. This
operational width is a workload-specific proxy, not hardware capacity.
Interpolation uses the median across repetitions of the mean HTTP duration
for each length, excluding time waiting in the submission pool.

At arrival, predict the earliest slot release, count still-busy slots at
that time, add the arriving request and interpolate its duration. Prior
reservations retain their original duration. Endpoint cost affects ranking
only, while the live response delay holds a client slot. Predicted backlog
is virtual. It need not equal the vLLM WAITING phase.

Freeze profiles before evaluation and retain the calibration digest.
Replay the isolated 32-slot predictor, a curve-only 32-slot predictor and
the fitted model on identical observed paths. Compare prediction error on
round-robin and its repeat first, as these paths do not depend on either
predictor. Report the 128 requests/s burst separately from the original
load grid. Do not tune model thresholds on the evaluation results.
