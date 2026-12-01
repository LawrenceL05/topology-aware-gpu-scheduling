"""Run from the repository root with a caller-owned local Dynamo frontend."""
import json
import time
import urllib.request
from importlib.metadata import version
from pathlib import Path

import ray

from topology_scheduler import DynamoConfig, DynamoService, Node, Workload, choose_placement

config = DynamoConfig.from_contract(namespace="nrp-qwen", replica_cpus=1)
ray.init(namespace="topology-scheduler-dynamo", num_cpus=1, num_gpus=1,
         resources={"topology_node:local": 1}, include_dashboard=False)
plan = choose_placement([Node("local", "A40", 1, 48)], Workload(1, 2, {"A40": 1}), {})
service = DynamoService(plan, config)
result = {"model": config.model, "revision": config.revision, "requests": [],
          "versions": {p: version(p) for p in ("ray", "ai-dynamo", "vllm")}}
try:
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
