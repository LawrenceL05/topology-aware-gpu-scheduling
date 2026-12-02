# NRP physical GPU validation, November 29, 2026

Ray 2.55.0 ran the scheduler at commit `3036a73` on NRP Coder and a two-host KubeRay cluster. All 176 tests passed in the Coder workspace. The planner example used synthetic inputs.

| Check | Result |
| --- | --- |
| Single GPU | A Ray worker computed the dot product of [1, 2, 3] with itself and returned 14 on a GTX 1080 Ti. Restricting Ray to one GPU caused the two-worker reservation to fail as expected. A separate A10 worker also returned 14. |
| Within one host | Two workers used distinct GTX 1080 Ti cards and each returned 14. Both NVML discovery and NVIDIA's topology matrix reported a single PCIe bridge (PIX). The collector returned an unknown direct NVLink count. |
| Across hosts | Kubernetes placed one pod per physical host. The head had an RTX 3090 and the worker had a GTX 1080 Ti. Each Ray task wrote to its assigned GPU and checked the value by reading it back. |

## Placement and link measurements

The GPU-count and combined policies both chose the RTX 3090 for a one-worker request. Both placed one task on each host for a two-worker request, the only feasible two-worker placement. Ray node IDs confirmed execution on the planned nodes.

| TCP direction | Throughput (decimal GB/s) | Median round-trip time |
| --- | ---: | ---: |
| RTX 3090 host to GTX 1080 Ti host | 1.101 | 4.44 ms |
| GTX 1080 Ti host to RTX 3090 host | 0.400 | 4.36 ms |

Each direction used a one-second measurement window after a 0.25-second warm-up. The planner received the lower directional rate. The placement workload specified zero cross-node traffic, so bandwidth did not affect these decisions.

Both GeForce cards mapped to the same planner accelerator type, `G`. The driver's per-type compute estimate therefore collapsed the two device measurements into one entry. These runs validate discovery, transport and placement execution. A comparison of scheduling speed or inference JCT requires workloads that distinguish the devices and repeated matched trials.

The [one-worker follow-up](../nrp-one-worker/README.md) tests distinct model profiles in repeated matched trials.

## Reproduce the two-host check

Use a dedicated two-node Ray 2.55.0 cluster with one NVIDIA GPU per node, working CUDA drivers and distinct physical hosts. Give each node a unique custom resource of capacity one: `topology_node:head` and `topology_node:worker`. The driver runs short TCP probes in both directions during the test window.

From the repository root on the Ray head, run:

```bash
PYTHONPATH=. python docs/validation/nrp-2026-11-29/run.py
```

The driver writes the full record to `/tmp/nrp-cross-result.json`. The [published measurement extract](results.json) retains policy decisions, observed node roles, elapsed times and directional link results. The [driver](run.py) contains the workload and assertions.

The [schema-1 TCP report](links.json) preserves the probe parameters, software versions, endpoint interface evidence and directional measurements from the original driver output. Ray node IDs, pod IP addresses and NIC MAC addresses use consistent placeholders in this public copy. Interface names and node roles are the observed values.

To reproduce the historical planner input from the repository root, resolve the report at its recorded finish time. For a scheduling decision today, omit the historical clock override so the resolver checks the actual age.

```python
from topology_scheduler.links import load_link_report, resolve_link_costs

report = load_link_report("docs/validation/nrp-2026-11-29/links.json")
end = max(item.finished_at for item in report.measurements)
costs = resolve_link_costs(report, ["head", "worker"], now=end, max_age_seconds=300)
assert costs.bandwidth_gbps == {("head", "worker"): 0.399891754}
```
