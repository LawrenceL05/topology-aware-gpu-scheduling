# Two-replica Dynamo routing and repeated-policy control

For the unvalidated concurrent runner proposed for #66, see
[concurrent control tooling](concurrent.md). It does not change the historical
single-slot experiment or results below.

On December 2, 2026, Ray 2.55.0 placed one independent Qwen3-0.6B replica on an A100 PCIe 40 GB at k8s-a100-01.suncorridor.org and one on an A40 at rci-nautilus01.msu.montana.edu. The shared Dynamo 1.4.2 frontend and test client ran on the A100 host. Both pods used the [pinned runtime image and model revision](../../../deploy/dynamo-v1/contract.json), two CPU cores and 12 GiB of host memory. Ray reserved one GPU on each node.

The client read the hexadecimal worker ID from each replica's local system metrics, sent the corresponding numeric ID in the routing header and checked the decode worker in the returned completion metadata. The shared frontend used KV router mode with an explicit worker and data-parallel rank. The preliminary default round-robin frontend returned a different worker during warm-up. We stopped that attempt before timing requests. An earlier setup attempt exposed the hexadecimal metric encoding and a subsequent immediate restart encountered a busy system port.

## Repeated-policy result

The fixed policy alternated replicas by request index. Each of four seeded blocks contained 12 independently scheduled arrivals, 250 ms apart, with six 16-token and six 64-token outputs. Each replica had a single client-side admission slot. The driver warmed both output lengths and primed each block's prompt prefixes before its first timed pass. It replayed each block twice on the same warm deployment and drained both lanes between passes.

| Block | First mean JCT (ms) | Second mean JCT (ms) | Second minus first (ms) |
| --- | ---: | ---: | ---: |
| 0 | 186.7 | 183.2 | −3.5 |
| 1 | 193.5 | 196.3 | +2.7 |
| 2 | 189.3 | 187.5 | −1.8 |
| 3 | 179.8 | 177.5 | −2.4 |

All 96 timed requests matched their target. The mean signed difference was −1.25 ms and the median absolute block difference was 2.55 ms. Mean client queue delay was 0.23 ms. Each pair matched on schedule, request size, replica and token counts. The adapter reported closed after the final pair.

These four repetitions characterize short-term variation for this allocation, client location and light queueing. The earlier [path-cost comparison](../nrp-client-locality/README.md) used different hardware, serving software paths and queue depths. Estimating its noise requires repeating its load conditions.

## Reproduction

Use two distinct Linux GPU pods that can reach one another. Place the repository's topology_scheduler and deploy/dynamo-v1 directories under /tmp on each host. Place the Linux amd64 etcd 3.5.21 and NATS Server 2.10.26 release archives under /tmp on the head as etcd.tgz and nats.tgz. Use the [bootstrap script](prep.sh) on each node with role a (head) or b and the head's pod IP. Wait for /tmp/aa-ready on both nodes. Run the [driver](run.py) on the head with the same HOME, HF_HOME, PYTHONPATH, ETCD_ENDPOINTS and NATS_SERVER as the bootstrap script. It writes /tmp/dynamo-control.json. The benchmark uses the KV frontend on port 8001. During the reported allocation the preliminary round-robin frontend remained idle on port 8000 during timing.

Run `python summarize.py results.json` beside the [raw traces](results.json) to verify placement, output sizes, successful shutdown and all 48 matched request pairs.
