# Fixed-endpoint Qwen prefill over two TCP paths

The RTX 2080 Ti at k8s-haosu-03.sdsc.optiputer.net computed Qwen3-0.6B transformer activations. A fixed A100 PCIe 40 GB at oru.gp-argo.greatplains.net applied the checkpoint's vocabulary projection and returned the greedy token ID for each input position. Both treatments used the same two GPUs, model revision, FP16 arithmetic and forwarding code. One relay ran beside the transformer. The other ran on k8s-3090-01.usd.edu. Both used a fresh TCP connection per request. Endpoint GPU UUIDs and returned IDs were checked for every pair.

| Input tokens | Activation payload | Source-host relay median JCT | Alternate relay median JCT | Median paired increase |
|---:|---:|---:|---:|---:|
| 32 | 64 KiB | 160.52 ms | 188.62 ms | 28.53 ms |
| 256 | 512 KiB | 289.77 ms | 330.32 ms | 38.96 ms |
| 512 | 1 MiB | 339.58 ms | 385.64 ms | 45.43 ms |

Each size had one warm-up pair and eight measured pairs with shuffled path order. The timer starts before transformer execution and ends after receiving and decoding the response. Activation bytes count application payload, excluding reply and protocol headers. The alternate path includes a different CPU host and different network links. This experiment tests an explicitly routed TCP prefill workload; it does not estimate a particular switch link's cost, NCCL performance, or multi-token decode latency.

## Reproduce

Use the digest-pinned image from deploy/dynamo-v1/contract.json and two authorized GPU pods. Export PHYSICAL_HOST from Kubernetes spec.nodeName on both, plus writable Hugging Face cache and home directories. Enable TCP between the experiment pods only. Run the following in order:

1. Start run.py --serve with Python on the projection GPU. Wait for READY.
2. Run relay.py PROJECTION_POD_IP on both the transformer pod and the alternate CPU host.
3. On the transformer pod run python run.py --near 127.0.0.1 --far ALTERNATE_RELAY_IP --output results.json.
4. Run python analyze.py next to the saved JSON.

[Raw observations](results.json) · [GPU stages](run.py) · [Relay](relay.py) · [Analysis](analyze.py)
