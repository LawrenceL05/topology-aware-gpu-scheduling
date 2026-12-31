# RQ1 Phase 1 · local client and telemetry benchmark

## Findings

All 57,600 requests passed validation. Connection reuse accounted for nearly
all the measured latency reduction. Keep sparse HTTP probes for diagnostics.
The local results do not justify another full GPU allocation.

| Offered/s | Client | Poll s | Slots | Client CPU ms/req | Mock CPU ms/req | Connections/trial | Mean ms | p95 ms | Dispatch delay ms | Done/s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|80|Fresh|0.2|32|2.207|1.237|400|42.94|64.99|0.555|79.48|
|80|Fresh|2|32|1.654|1.100|400|42.56|64.77|0.542|79.54|
|80|Pooled|0.2|32|1.146|0.898|4.3|27.00|42.67|0.523|79.76|
|80|Pooled|2|32|0.944|0.488|4.3|27.00|42.56|0.508|79.75|
|80|Pooled|off|32|0.703|0.332|4.7|27.27|42.84|0.560|79.75|
|80|Pooled|2|8|0.736|0.378|4.3|27.16|42.88|0.547|79.75|
|240|Fresh|0.2|32|1.024|0.723|1200|38.54|63.96|0.385|237.70|
|240|Fresh|2|32|1.029|0.675|1200|38.39|63.84|0.379|237.59|
|240|Pooled|0.2|32|0.599|0.358|10.7|26.55|42.19|0.409|238.20|
|240|Pooled|2|32|0.499|0.258|10.5|26.50|42.01|0.391|238.20|
|240|Pooled|off|32|0.584|0.352|10.3|26.56|42.16|0.401|238.20|
|240|Pooled|2|8|0.488|0.323|10.3|26.47|41.99|0.390|238.20|

Compared with fresh connections and 200 ms polling, pooling with 2 s
polling at 32 slots improved client CPU, mean and p95 in every matched block
at each rate. Client CPU fell 57.2% and 51.3% respectively. Paired savings
ranged from 0.469 to 2.656 and 0.299 to 0.898 CPU ms/request. Mean latency
fell 37.1% and 31.2%. Paired p95 savings were more consistent at 21.76–23.16
and 21.69–22.12 ms. Sparse polling reduced probe rounds from 22–23 on
average to three. Disabling probes gave no consistent extra benefit.

A separate sequential profile of 100 requests per client measured 1.435 s
in 100 connect calls versus 0.021 s in one. Receive waits stayed near 2.6 s.
Connection setup explains most of the 4.205 to 2.698 s wall time difference
on this host. These waits include OS behavior specific to this machine.
Across six alternating pairs of 2,000 writes, median batch logging cost
fell from 156.04 to 4.22 microseconds/row. Linux /tmp performance may differ.

### Implications for RQ1

Both clients already sustained nearly the offered rate. At 240/s the simulated
25 ms average service time implies about six active requests across both
targets. Even eight slots per target rarely face pressure here. Retain 32
for comparability until tested at realistic service times. Dispatch delay
improved in just three of six low-rate and two of six high-rate pairs. This
test did not recreate the previous 19.9 s live executor backlog. A faster
common client can reduce measurement overhead across policies, but this
experiment estimates neither the incremental benefit of endpoint information
nor GPU utilization. Recalibrate service and offered load before comparing
policies. First verify useful tokens per GPU-second, utilization, queue growth
and tail latency in a bounded single-device pilot under the linked protocol.

## What the test measures

Windows, Ryzen AI 9 365, Python 3.11.9. A separate HTTP/1.1 process on
loopback sleeps 10 or 40 ms for the two output classes and echoes worker
identity and usage. One warm-up precedes 72 trials. Each rate has six matched
blocks, each with all six configurations in counterbalanced order. Rate order
alternates. Every configuration replays the same five seconds of evenly spaced
arrivals per block, alternating targets with shuffled equal counts of 16 and
64 tokens. Each trial starts with an empty connection pool. The cap applies
per target. Checks require matching worker, output length, positive token
counts, nonempty text and successful probes.

The baseline uses urllib per request and polls every 200 ms. Each poll reads
two synthetic ~46 kB metrics responses and scans each for six metric names.
Polling intervals are waits after completion. The off control skips the HTTP
probes. Connection counts exclude the two sockets per poll. The pooled client
uses http.client directly, so the contrast also includes library overhead.
The mock omits token generation, real batching, CUDA, Ray, Kata, physical
network paths and policy-dependent routing.

Client and server process CPU include monitoring and are divided by request
count. Windows CPU counters are coarse and short trials are noisy. Elapsed
latency runs from scheduled arrival to completion, including scheduling
lateness. Queue time runs from scheduled arrival to dispatch. Throughput
includes final drain. Each table entry averages six trial statistics, including
the six nearest-rank p95 values. The experimental unit for paired comparisons
is the block. No trial was discarded.

## Reproduce locally

Run from the repository root with Python 3.11. Use a new output path each time.

```sh
python -m examples.local_phase1 new-run.csv
python -m examples.phase1_results new-run.csv
python -m examples.phase1_results docs/validation/nrp-dynamo-control/phase1.csv
python -m examples.phase1_profile
python -m unittest discover -s tests
```

[Trial data](phase1.csv) · [Resource efficiency protocol](feedback-efficiency.md)

## Live instrumentation

Use `--keepalive` for a direct frontend. This bypasses proxy discovery and
redirects. Failed POSTs are never automatically replayed. The live client
retains the pool across passes, so warm it consistently across all policies.
Use `--sample-interval 2` for sparse metrics and set `--gpu-interval` separately
on dynamo_live54 (default 0.2 seconds). Keep dense NVML data during validation.
The batch hook reuses an unbuffered append handle for each worker thread.

Feedback pass files now include cgroup quota and pressure when available,
per-process CPU snapshots and average cores by role. Matching requires PID,
start tick and stable role at both boundaries. Short-lived processes can be
missed. Roles are heuristic and namespace visibility may differ from cgroup
scope. Raw arguments are never stored. The Linux sampler and NVML timing have
fixture coverage and still need verification on the target stack.
