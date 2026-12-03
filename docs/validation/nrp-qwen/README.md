# Real inference on NRP, November 30, 2026 (Pacific)

The repository's Ray-managed Dynamo adapter started one independent vLLM replica on an NVIDIA A40 at CSU Bakersfield (driver 615.71.10). The model was Qwen3-0.6B at the revision in the [runtime contract](../../../deploy/dynamo-v1/contract.json). The pod used two CPUs, 10 GiB RAM, and the digest-pinned Dynamo base image with Ray 2.55.0 installed. The caller ran etcd 3.5.21, NATS 2.10.26 with JetStream and a Dynamo frontend in the same pod. The frontend and replica shared namespace nrp-qwen.

After model download and frontend startup, adapter startup through its readiness completion took 113.56 seconds. Three sequential greedy requests to the loopback completions endpoint each produced 16 tokens, in 61.1, 60.0 and 60.0 milliseconds. The model continued the first two prompts with Paris and Au and answered the arithmetic prompt incorrectly. These are functional smoke-test timings. The adapter reported closed after the requests. Worker logs included EngineDeadError during teardown.

The [driver](run.py) uses one planned GPU and the project adapter. Start the frontend and dependencies as described in the [lifecycle guide](../../../docs/dynamo-lifecycle.md) with namespace nrp-qwen, then run the driver from the repository root with the repository on PYTHONPATH. [Raw responses and timings](results.json) include every measured request. The updated driver discovers the local node's model and GPU memory through NVML. Set `--compute-seconds` to supply the planner profile. The default of one second is a smoke input. The archived A40 run predates this inventory change. The [two-host report](../nrp-dynamo-control/README.md) verifies repeated routing through one shared frontend.

## Inventory and rollback validation, December 2, 2026

Both checks passed on an NRP A40 at rci-nautilus01.msu.montana.edu with driver 595.91.07, the pinned model revision, Ray 2.55.0, Dynamo 1.4.2 and vLLM 0.26.0. Start the caller-owned services with namespace nrp-qwen and use the same model cache and environment for both commands:

```bash
PYTHONPATH=. python docs/validation/nrp-qwen/run.py --compute-seconds 1
PYTHONPATH=. python docs/validation/nrp-qwen/rollback.py
```

The [serving run](inventory-result.json) discovered the GPU and 48.306 decimal GB of memory, started the adapter in 159.48 s, then returned three nonempty 16-token responses in 68–70 ms each. The supplied one-second profile is an example planner input.

The [rollback driver](rollback.py) let the worker start and the frontend complete a real readiness request before injecting an exception. It checked the deployment-specific guardian receipt, called close again, waited for Ray to remove the placement group and launched a fresh GPU task. The [rollback result](rollback-result.json) records its successful reacquisition of GPU 0. The second command deliberately exercises failure handling on this dedicated allocation.
