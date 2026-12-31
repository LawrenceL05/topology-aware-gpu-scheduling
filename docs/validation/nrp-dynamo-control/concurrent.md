# Concurrent same-policy control tooling

This is an **unvalidated experiment runner** for
[#66](https://github.com/LawrenceL05/topology-aware-gpu-scheduling/issues/66).
Its CPU tests and local HTTP fixtures do not supply new GPU measurements.
The [published light-load control](README.md), its driver and results remain
unchanged. Completing #66 requires actual concurrent serving evidence and a
reviewed choice of load points and repetition budget for
[#54](https://github.com/LawrenceL05/topology-aware-gpu-scheduling/issues/54).

The new [entry point](../../../examples/dynamo_aa_control.py) is run as a module
from the repository root. It uses the same pinned `DynamoConfig.from_contract`
and `DynamoService` lifecycle as the earlier control, two independent TP=1
replicas, and explicit Dynamo worker-ID routing through a KV frontend. It adds
multiple client admission slots per replica and preserves failed requests.
The [core mechanics](../../../examples/_dynamo_aa.py) are tested without Ray or
CUDA in [the test suite](../../../tests/test_dynamo_aa_control.py).

## Prepare without hardware

From the repository root, use a new artifact path outside the checkout:

```bash
python -m examples.dynamo_aa_control --help
python -m examples.dynamo_aa_control --plan-only --allocation-id planned-allocation --rates 2 8 --requests 48 --blocks 4 --inflight 4 --output /tmp/aa-plan.json
```

The example rates are **illustrative inputs**, not measured light/saturated
load points. Plan-only mode imports no Ray, contacts no endpoint, reserves no
GPU, and writes no timing results. IDs 0 and 1 in the manifest denote symbolic
replica slots, not physical workers. Existing output files are refused.

## Run only on an allocated cluster

Use the [pinned image and model revision](../../../deploy/dynamo-v1/contract.json)
and the [earlier bootstrap instructions](README.md). Prepare two GPU nodes
with distinct `topology_node:a` and `topology_node:b` markers and an otherwise
idle, dedicated KV frontend on port 8001. The driver runs on the head node with
the repository importable and `ETCD_ENDPOINTS` and `NATS_SERVER` set. Workers
use namespace `dyn-aa`; the caller-owned frontend must use the same namespace.
Use fresh system ports or verify the previous deployment is completely stopped.
Check model access, available GPU memory, port reachability and worker health
before generating load. Record the actual physical hosts separately: different
Ray node IDs or pod hostnames alone do not prove physical separation.

```bash
python -m examples.dynamo_aa_control --run --allocation-id actual-allocation-label --rates 2 8 --requests 48 --blocks 4 --inflight 4 --outputs 16 64 --sample-interval 1 --output /tmp/aa-live.json
python -m examples.dynamo_aa_control summarize /tmp/aa-live.json
```

`--run` explicitly enables GPU reservations and real inference load; there is
no simulated fallback. Options select node markers, namespace, frontend,
system-port base, rates, request count, block count, output lengths and limits.
The runner does not install software or provision a cluster. It reserves one
GPU per selected node through the existing adapter and uses its readiness,
heartbeat and cleanup mechanisms. Caller-owned frontend, etcd and NATS remain
the operator's responsibility. Preserve their configuration, image digest,
launch commands and logs alongside the output for comparison with #54.

Every pass has a finite trace (at most 10,000 requests) and at most
`--inflight` active HTTP calls per replica. Future arrivals are not delayed by
waiting for a free admission slot: they accumulate in the bounded-by-trace
client queue. The pass deadline stops new dispatch; already running calls use
the remaining socket timeout. This is not a hard process wall-clock deadline:
socket timeouts are inactivity limits and cleanup can take longer. Start with
small trials on a controlled allocation. Do not interpret client admission
backlog as evidence of a server queue.

## Frozen pairs and timing definitions

- Fixed round-robin uses request index modulo two. There is no calibrated
  service-time model or adaptive routing in this control. Model revision,
  worker command, serving configuration and fingerprint, node/worker identity,
  installed versions and source hashes are recorded.
- A seeded block fixes prompts, requested output lengths, placement and arrival
  offsets. Both passes reuse the exact trace and its SHA-256 digest. At different
  offered rates only the offsets change; the request shapes and placement stay
  fixed. Raw request records contain target and observed worker IDs and usage.
- Before each pair, every exact prompt/output is primed on its selected worker.
  Both passes therefore target a warm-prefix workload. The second pass follows
  completion of the first; there is no cache reset. Cache residency and server
  batching can still vary and must not be interpreted as independent allocations.
- `offset_s` is intended arrival relative to the pass's monotonic start;
  `submit_s`, `dispatch_s`, `finish_s` and metric sample start/finish timestamps
  use that same driver clock. The UTC start/finish fields locate the pass in
  external logs; remote sampling intervals include RPC delay and are not exact
  server timestamps.
- JCT is completion minus intended arrival, including driver scheduling lag,
  client admission wait, HTTP/serving time and network transit. `client_queue_s`
  is dispatch minus intended arrival, **not vLLM queue delay**. Dispatch lag and
  the arrival-quarter mean client delays expose a saturated load generator.
- Achieved successful throughput is successful responses divided by elapsed
  time from pass start through the final terminal request record, including
  draining. Offered requests/s is the configured arrival rate. Failed requests
  remain in raw records and failure counts; successful-only latency summaries
  are labeled as such, never substituted for failed requests.

Mean and nearest-rank p95 JCT differences are **second minus first**, by block
and requested output length. They are produced only when the entire pair
succeeds with matched traces, worker identities, prompt-token counts and
completion-token counts. An incomplete/failed pair has no paired timing delta;
successful-only diagnostics and failure counts remain available. The summary
reports signed mean, median absolute and p95 absolute differences across trace
blocks within this allocation. These are descriptive statistics, not confidence
intervals or evidence about independent allocations. With four blocks, p95 is
the maximum. This tool does not calculate normalized JCT against another policy.

## Server queueing, GPU activity and batching evidence

During each pass the driver samples each node's worker system `/metrics` through
hard Ray node affinity. It preserves the raw Prometheus exposition, worker IDs,
driver-relative sample intervals and `nvidia-smi` GPU UUID/utilization/memory
samples. Node probes use zero CPU reservations so they do not deadlock behind
the GPU worker's CPU bundle. Sampling still consumes resources and adds overhead;
use the identical sampler/settings for #54. Sampling or GPU-query failures are
retained, and missing evidence is not treated as zero utilization or zero queue.

Metric names differ by serving build. Inspect the pinned deployment's actual
exposition before passing `--running-metric` and `--waiting-metric` with exact
per-worker gauge names. The parser preserves individual series rather than
summing workers. Missing names produce empty arrays, not invented observations.
Use raw labels to establish which series represent the intended serving worker.

Concurrent HTTP calls, GPU utilization and a running-request gauge greater than
one do **not** alone prove that a single engine iteration batched those requests.
If the deployed engine exposes an actual per-iteration batch-size gauge, pass
its exact name through `--batch-size-metric` and a versioned semantic reference
through `--batch-metric-evidence`. Running/waiting gauge names cannot be reused
as batch-size evidence. This records a candidate signal and its provenance; it
does not automatically validate the claim. Histogram counters require raw
before/after analysis rather than being interpreted as gauges. If no suitable
metric is exported, collect an engine trace externally and link it in the run
report. Batching remains unverified until that evidence is reviewed.

## Failures, artifacts and next experiment

The runner checkpoints warmup and each pass with atomic file replacement,
preserves partial request records on interruption, and attempts adapter cleanup
before disconnecting Ray. Any request timeout, invalid worker identity, output
mismatch or warmup failure stops subsequent passes: a timed-out client does not
prove the server drained its request. Cleanup errors are recorded alongside
the original failure and cause a nonzero exit. Abrupt process/host termination
can lose the active pass; previous checkpoints remain. Keep the adapter snapshot
and apply the [lifecycle recovery procedure](../../dynamo-lifecycle.md) when
shutdown is not confirmed.

`completed` means the requested HTTP runs finished, not that #66 is scientifically
complete. `hardware_validated` stays false pending review; raw traces, metric
coverage, batch evidence and cleanup status must be checked before publication.
Store artifacts outside the repository and review hostnames/addresses before
sharing. Preserve the exact source commit and report, allocation identity,
frontend/worker logs and any external batch trace.

For #54, first inspect pilot runs to identify a genuinely light load and sustained
server queue growth, verify actual worker routing and batching, and decide how
many trace blocks are needed relative to the effect size of interest. Record
that decision before comparing policies, freeze all serving/load-generation
settings, and repeat on independent allocations. This PR supplies tooling only;
it neither selects a statistically justified repetition budget nor closes #66.

See the [three-policy comparison](policies.md) for the #54 replay and scoring rules.
## Single-GPU calibration for constrained allocations

Run one real TP=1 replica with the same frontend, driver and model contract.
This is an A/A measurement of one worker. No routing decision is possible.
It does not complete #66 or establish a topology effect.

    python -m examples.dynamo_aa_control --single-gpu --plan-only --allocation-id offline --rates 1 4 12 24 --requests 48 --blocks 2 --inflight 8 --outputs 16 64 --sample-interval 0.5 --output one-plan.json

For live execution use the head (marker a) only, replace --plan-only with
--run, and supply a fresh allocation ID and output path. The rates are half
the original aggregate round-robin rates. This matches mean offered load per
worker, not the exact subsequence of lengths routed to either worker.
Each rate has two independently shuffled blocks. Reuse each block across
rates and run it twice after serial warmup. Exclude the 384 warmup requests
from the 768 timed requests. Preserve raw errors and missing pairs.

Report paired differences in mean and p95 completion time, throughput and
client admission delay per block. Check the worker ID and exact token counts.
Inspect raw server metrics and verify metric semantics before labeling a
regime as queued or batched. If no server queue is visible, report that
limitation. One CPU may also limit dispatch. Inspect submission lag and
client queue time before attributing a plateau to GPU saturation.
Two blocks are exploratory. Use separate allocations to assess variability.
Only use the results to nominate loads for a two-replica control. Recheck
those loads on the actual pair before comparing routing policies.

## Isolating client admission on one two-GPU Ray host

Use the same-host Ray head with two CPUs, two GPUs and two units of
`topology_node:a`. The following command only creates a schedule.

    python -m examples._admission_sweep --plan-only --allocation-id example --rates 24 48 --requests 96 --blocks 6 --sample-interval 0.2 --output schedule.json

Live mode requires replacing --plan-only with --run and choosing a fresh
output and allocation ID. The driver must be on the worker host. Two TP=1
workers each serve half of every trace. Each shuffled block visits both
rates (alternating which comes first). At each rate, prime the trace once,
then replay it at caps 8, 16 and 32 per worker. Each order appears once
per rate. The same 96 arrivals are repeated for every cap within a block.
Keep raw failures. Do not pair traces with mismatched hashes.

Split latency into arrival-to-submit, submit-to-dispatch and
dispatch-to-response. The overlap calculation integrates reconstructed
in-flight intervals on the target lane only. This describes time spent
waiting while all slots were occupied. It is not an estimate of the
latency saved by adding slots. Compare end-to-end differences within
blocks to measure that effect. Compare 16 against 8 first, then 32
against 16. Check output length strata, p95, throughput and failed calls.

The local metrics probes record running and waiting gauges and cumulative
vLLM waiting-time sums and counts. Missing series, counter resets or
unexpected completed counts invalidate the per-pass queue estimate.
Running counts cannot identify batch size. A reduction in client delay
paired with a similar increase after dispatch indicates displaced backlog.
These finite bursts on one allocation cannot establish steady-state capacity.
