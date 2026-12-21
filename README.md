# Topology and Workload Aware GPU Scheduling

See [current implementation, validation status, and versions](docs/current-status.md)
for the shared support summary and evidence boundaries.

Research on GPU scheduling for distributed large language model (LLM) inference across heterogeneous GPU clusters using **Ray**, **KAI Scheduler** and **NVIDIA Dynamo**.

## Overview

This research aims to develop topology- and workload-aware GPU scheduling strategies that improve cluster utilization and reduce job completion time. It evaluates distributed LLM inference scheduling across heterogeneous GPU clusters using **normalized Job Completion Time (JCT)**.

## Research Focus

- **Topology-aware scheduling:** Account for cluster topology when making GPU placement and scheduling decisions.
- **Workload-aware scheduling:** Incorporate inference workload characteristics into scheduling strategies.
- **Heterogeneous GPU clusters:** Study scheduling across clusters containing GPUs with different capabilities.
- **Distributed LLM inference:** Explore scheduling strategies using Ray and NVIDIA Dynamo.

## Objectives

1. Improve GPU cluster utilization.
2. Reduce job completion time for distributed LLM inference workloads.
3. Evaluate scheduling strategies using normalized JCT.

## How This Approach Differs

The baseline requests only a GPU count. Our policy also considers discovered
hardware, workload measurements, and communication cost before asking Ray to
reserve the selected nodes.

```mermaid
flowchart TD
    subgraph Placement["Ray job placement"]
        W["Job and GPU count"] --> B["GPU-count baseline"]
        W --> P["Cost-based node planner"]
        H["GPU inventory, workload profile and link costs"] --> P
        B --> R["Reserve nodes and execute with Ray"]
        P --> R
        R --> J["Compare matched job completion times"]
    end
    subgraph Routing["Warm inference request routing"]
        A["Recorded arrivals and request sizes"] --> RR["Round-robin"]
        A --> EF["Earliest predicted finish"]
        RR --> V["Measured on two NRP replicas"]
        EF --> V
        A --> Q["Queue-delay rule for short requests"]
        Q --> S["Offline replay with calibrated service times"]
    end
```

The Ray experiment chooses the nodes for a job. The routing experiment chooses between two running vLLM replicas for each request. The GPU inventory also records intra-node connectivity. Physical GPU-pair selection remains future work.

| | GPU-count baseline | Current policy |
| --- | --- | --- |
| Inputs | Requested GPU count | GPU inventory, workload profile, and link costs |
| Decision | Ray selects a feasible placement | Planner selects nodes; Ray reserves and executes |
| Objective | Satisfy the resource request | Minimize the planner's estimated compute + communication cost |

Ray already supports accelerator constraints and custom resources. This research
adds a workload-specific policy for choosing among feasible placements; Ray
still performs resource accounting and task execution. See [Ray accelerator
support](https://docs.ray.io/en/latest/ray-core/scheduling/accelerators.html).

See **[V1.2 workflow](docs/v1.2-workflow.md)** for the full order from cluster
startup and topology discovery through planning, reservation, execution, and cleanup.
The **[V1.2 topology guide](docs/v1.2-topology-discovery.md)** explains the new
GPU relationship graph and its current enforcement boundary. The
**[single-GPU validation report](docs/one-gpu-validation.md)** records the first
physical-GPU inventory, Ray assignment, oversubscription rejection, and direct
CUDA smoke test. The [NRP validation report](docs/validation/nrp-2026-11-29/README.md) adds two-GPU PCIe discovery, distributed CUDA execution and bidirectional TCP measurements on physical hosts.
The [one-worker follow-up](docs/validation/nrp-one-worker/README.md) compares model-specific placement and measured job completion time.

## Evaluation

The [concurrent same-policy control runner](docs/validation/nrp-dynamo-control/concurrent.md)
prepares paired load sweeps for #66 with worker verification, raw server metrics
and failure-aware timing summaries. It has CPU tests only; concurrent GPU
validation and the repetition budget for #54 remain outstanding.

At 130% of estimated capacity, earliest finish reduced mean completion time from **1.736 s to 1.343 s** over 64 matched requests. The mean of the per-request completion-time ratios rose **9.23%**. Short requests accounted for 8.95 percentage points of that increase. Each ratio gives equal weight to one request, so a delay for a fast request can outweigh a larger time saving on a slow request.

![Measured high-load completion-time ratios and modeled queue-delay trade-off](docs/validation/nrp-load/high-load.png)

In the offline replay, the short-request rule reduced mean short queue delay from **665 ms to 606 ms**. Mean long-request completion time rose from **1.639 s to 1.643 s**. Three direct routing overrides changed 12 placements across the four traces. The live follow-up ended while both GPU pods were pending. Hardware validation of the rule remains open. [High-load traces and analysis](docs/validation/nrp-load/README.md)

### Other measured NRP experiments

| Experiment | Question | Figure |
| --- | --- | --- |
| [One-worker size sweep](docs/validation/nrp-size-sweep/README.md) | At what workload size does the faster remote GPU offset placement overhead? | [Completion time by workload size](docs/validation/nrp-size-sweep/completion-time.png) |
| [Warm inference](docs/validation/nrp-warm-curves/README.md) | How does latency change with prompt and output length from one client? | [Latency curves](docs/validation/nrp-warm-curves/latency.png) |
| [Client locality](docs/validation/nrp-client-locality/README.md) | How does moving the client affect latency for the same requests? | [Latency by client location](docs/validation/nrp-client-locality/locality.png) |

The matched trace runner normalizes each successful job's observed JCT by the
same job's successful `gpu_count` run. The [baseline guide](docs/baseline-policies.md)
defines the timing boundary and failure handling. Real experiments must also
record aggregation, hardware, workload definitions, and matched conditions;
the synthetic trace example is not performance evidence.

Measured link costs can be supplied to the trace runner with
`link_costs=resolution.costs`. Every policy's success and failure records retain
the same bandwidth snapshot and its measured, advertised, fallback, or supplied
source; see the [link measurement guide](docs/link-measurement.md).

## Repository Status

This repository includes an initial Python placement policy, automatic
intra-node GPU topology discovery, a network interface inventory, opt-in
inter-node TCP link measurement, a Ray execution adapter, and a KAI Scheduler
lifecycle adapter. NRP experiments cover distributed CUDA execution, single-worker placement, and live Qwen3-0.6B inference. The [Dynamo smoke test](docs/validation/nrp-qwen/README.md) exercised one A40 replica. The [two-host Dynamo run](docs/validation/nrp-dynamo-control/README.md) verified 96 targeted completions on an A100 and an A40. The separate path-cost experiments used two direct vLLM endpoints and client-side admission queues.

See the **[changelog](CHANGELOG.md)** for version differences, improvements,
and known limitations. See **[Contributing](CONTRIBUTING.md)** to report issues,
propose scheduler changes, run validation, and prepare a pull request. See the
**[release process](docs/releasing.md)** for how a version number, changelog
section, annotated tag, and GitHub Release are produced.

The **[project roadmap](docs/roadmap.md)** defines Topology Discovery, Dynamo
Integration, Evaluation, and Next Release milestones, their dependencies, and
evidence required for completion. Track live assignments and progress in
[GitHub milestones](https://github.com/LawrenceL05/topology-aware-gpu-scheduling/milestones).

## Ray Source and Runnable Integration

- **[Complete Ray source code](https://github.com/ray-project/ray)** and **[the pinned Ray 2.55.0 source tree](https://github.com/ray-project/ray/tree/ray-2.55.0)**.
- **[Ray integration and source guide](docs/ray-integration.md)**: explains the relevant Python and C++ components, our cost model, setup, and limitations.
- **[Placement policy](topology_scheduler/policy.py)**: selects nodes using per-workload compute estimates, GPU memory/capacity and inter-node communication costs.
- **[Ray adapter](topology_scheduler/ray_backend.py)**: atomically reserves bundles on those nodes, launches one task per GPU and releases resources on completion or failure.
- **[V1.2 GPU inventory](topology_scheduler/inventory.py)**: probes every live GPU node and reads GPU identity plus pairwise PCI/NUMA ancestry and direct NVLink counts through Ray's bundled NVIDIA NVML support.
- **[NIC inventory](topology_scheduler/nic_inventory.py)**: reads each node's interfaces, their PCI function, NUMA node, driver, state, advertised speed, and RDMA devices, with per-field confidence; see the **[guide](docs/nic-inventory.md)** and run `python -m examples.nic_inventory`.
- **[V1 Dynamo contract](docs/dynamo-v1-contract.md)**: pins the Ray, Dynamo, vLLM, Python, CUDA, driver, Linux, model, ownership, readiness, and shutdown contract for independent single-GPU replicas.
- **[Inter-node link measurement](docs/link-measurement.md)**: opt-in TCP throughput and latency probes between Ray nodes, with NIC collector evidence on each endpoint and planner bandwidth provenance; missing identity stays explicit.

```bash
python -m pip install -e '.[ray]'
python -m examples.plan
python -m unittest discover -s tests -v
python -m examples.ray_smoke
```

The smoke example runs real Ray with simulated logical GPUs; it performs no CUDA work. The planner example uses synthetic inputs, not experimental results. See the guide for real-cluster setup and the distinction between node placement and physical GPU topology.

Five deterministic **[reference baseline policies](docs/baseline-policies.md)**
now support controlled comparisons through one planner interface and the same
Ray execution path. Run `python -m examples.compare_policies` to inspect their
machine-readable decisions on synthetic inputs. Run `python -m
examples.compare_policy_traces` to replay a shared serial job trace across all
five policies on two local Ray nodes with simulated GPUs. It records terminal
failures and matched GPU-count JCT ratios; these are integration checks, not
benchmark results.

The **[KAI Scheduler integration](docs/kai-integration.md)** maps the same
backend-neutral plan to an external KAI PodGroup and node-pinned GPU Pods. It
reads Nodes, Queues, GPU capacity, and RBAC from Kubernetes; then submits,
watches, cancels, and cleans up the workload. Run `python -m
examples.kai_manifest` to inspect objects without a cluster or `python -m
examples.kai_submit --help` for the live-cluster path.

On a running NVIDIA GPU cluster, V1.2 constructs planner node inputs without
manually entering GPU models, counts or memory:

```python
import ray
from topology_scheduler import Workload, choose_placement, discover_planner_nodes

ray.init(address="auto")
nodes = discover_planner_nodes()
plan = choose_placement(nodes, Workload(2, 40, {"H100": 10}), {})
```

The workload profile remains an explicit experimental input, not a GPU hardware
fact. Inter-node bandwidth is supplied as well, unless a controlled
[link measurement](docs/link-measurement.md) run produces it. Run
`python -m examples.ray_inventory` to print the detected hardware and
intra-node graph. Each GPU node must advertise exactly one
`topology_node:<name>` custom resource. The current Ray adapter reserves a node
but cannot select a particular physical GPU pair from this graph.

The [NRP size sweep](docs/validation/nrp-size-sweep/README.md) measures the one-worker placement crossover.

The [NRP inference smoke test](docs/validation/nrp-qwen/README.md) serves Qwen3-0.6B through the Ray-managed Dynamo adapter on an A40.
