"""Run from the repository root with a caller-owned local Dynamo frontend."""
import argparse
import json
import time
import urllib.request
from importlib.metadata import version
from pathlib import Path

import ray

from topology_scheduler import DynamoConfig, DynamoService, Workload, choose_placement, discover_planner_nodes

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--compute-seconds", type=float, default=1.0,
                    help="Supplied single-worker profile estimate in seconds (smoke default: 1)")
args = parser.parse_args()
config = DynamoConfig.from_contract(namespace="nrp-qwen", replica_cpus=1)
ray.init(namespace="topology-scheduler-dynamo", num_cpus=1, num_gpus=1,
         resources={"topology_node:local": 1}, include_dashboard=False)

result = {"model": config.model, "revision": config.revision, "requests": [],
          "versions": {p: version(p) for p in ("ray", "ai-dynamo", "vllm")}}
try:
    nodes = discover_planner_nodes()
    if len(nodes) != 1 or nodes[0].available_gpus != 1:
        raise RuntimeError("Expected a single Ray node with one allocated NVIDIA GPU")
    profile = {nodes[0].gpu_model: args.compute_seconds}
    plan = choose_placement(nodes, Workload(1, 2, profile), {})
    result.update(gpu_model=nodes[0].gpu_model, gpu_memory_gb=nodes[0].memory_gb_per_gpu,
                  supplied_compute_seconds=profile, plan=plan.as_dict())
    service = DynamoService(plan, config)
    start = time.monotonic()
    with service:
        result["startup_seconds"] = time.monotonic() - start
        for prompt in ("The capital of France is", "The chemical symbol for gold is",
                       "Two plus two equals"):
            body = {"model": config.model, "prompt": prompt, "max_tokens": 16, "temperature": 0}
            req = urllib.request.Request("http://127.0.0.1:8000/v1/completions",
                                         json.dumps(body).encode(), {"Content-Type": "application/json"})
            start = time.monotonic()
            with urllib.request.urlopen(req, timeout=120) as response:
                reply = json.load(response)
            text = reply["choices"][0]["text"]
            assert text.strip() and reply["usage"]["completion_tokens"] > 0
            result["requests"].append(dict(prompt=prompt, output=text, usage=reply["usage"],
                                           seconds=time.monotonic()-start))
    result["shutdown"] = service.state
    Path("/tmp/qwen-result.json").write_text(json.dumps(result, indent=2))
finally:
    ray.shutdown()
