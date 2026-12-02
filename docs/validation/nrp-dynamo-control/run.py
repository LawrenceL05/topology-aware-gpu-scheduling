"""Two-host Ray/Dynamo routing check followed by four warm A/A trace pairs."""

import json
import os
import random
import re
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen

import ray

from topology_scheduler import (
    DynamoConfig,
    DynamoService,
    Node,
    Workload,
    choose_placement,
)

MODEL = "Qwen/Qwen3-0.6B"
OUTPUT = Path("/tmp/dynamo-control.json")


@ray.remote(num_cpus=0)
def identify(port):
    with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=15) as response:
        metrics = response.read().decode()
    ids = sorted(
        set(
            re.findall(
                r'^dynamo_component_uptime_seconds\{[^}]*\bworker_id="([^"]+)"',
                metrics,
                re.MULTILINE,
            )
        )
    )
    gpu = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name,driver_version", "--format=csv,noheader"],
        text=True,
    ).strip()
    return {"host": socket.gethostname(), "gpu": gpu, "metric_worker_ids": ids}


def request(target, output, tag, arrival):
    start = time.monotonic()
    body = {
        "model": MODEL,
        "messages": [
            {
                "role": "user",
                "content": f"List successive positive integers. Trial {tag}.",
            }
        ],
        "temperature": 0,
        "max_tokens": output,
        "nvext": {"extra_fields": ["worker_id"]},
    }
    req = Request(
        "http://127.0.0.1:8001/v1/chat/completions",
        json.dumps(body).encode(),
        {
            "Content-Type": "application/json",
            "x-dynamo-dp-rank": "0",
            "x-dynamo-worker-instance-id": str(target),
        },
    )
    with urlopen(req, timeout=120) as response:
        reply = json.load(response)
    elapsed = time.monotonic() - arrival
    observed = reply["nvext"]["worker_id"]["decode_worker_id"]
    if int(observed) != target or reply["usage"]["completion_tokens"] != output:
        raise RuntimeError(f"Routing or output mismatch: {reply}")
    return {
        "target": target,
        "observed": observed,
        "usage": reply["usage"],
        "queue_s": start - arrival,
        "jct_s": elapsed,
    }


def main():
    config = DynamoConfig.from_contract(
        namespace="dyn-aa",
        frontend_url="http://127.0.0.1:8001",
        system_port_base=18301,
        etcd_endpoints=os.environ["ETCD_ENDPOINTS"],
        nats_server=os.environ["NATS_SERVER"],
        rpc_timeout=15,
        lease_timeout=90,
    )
    ray.init(address="auto", namespace="topology-scheduler-dynamo")
    nodes = [Node(n, "allocated", 1, 20) for n in ("a", "b")]
    plan = choose_placement(nodes, Workload(2, 2, {"allocated": 1}), {("a", "b"): 1})
    service = DynamoService(plan, config)
    result = {"model": MODEL, "revision": config.revision, "runs": []}
    try:
        with service:
            targets = []
            result["replicas"] = []
            for rank, node in enumerate(plan.workers):
                info = ray.get(
                    identify.options(
                        scheduling_strategy=ray.util.scheduling_strategies.NodeAffinitySchedulingStrategy(
                            service.records[rank]["node_id"], soft=False
                        )
                    ).remote(config.system_port_base + rank)
                )
                ids = info["metric_worker_ids"]
                if len(ids) != 1:
                    raise ValueError(
                        f"Expected one registered worker per endpoint: {info}"
                    )
                targets.append(int(ids[0], 16))
                result["replicas"].append(dict(rank=rank, role=node.name, **info))
            assert len(set(targets)) == 2
            result["warmup"] = [
                request(n, length, "warmup", time.monotonic())
                for n in targets
                for length in (16, 64)
            ]
            for block in range(4):
                lengths = [16, 64] * 6
                random.Random(58000 + block).shuffle(lengths)
                for i in range(len(lengths)):
                    request(targets[i % 2], 1, f"{block}-{i}", time.monotonic())
                for repeat in range(2):
                    with ThreadPoolExecutor(1) as a, ThreadPoolExecutor(1) as b:
                        lanes = (a, b)
                        rows = []
                        start = time.monotonic()
                        for i, length in enumerate(lengths):
                            offset = 0.25 * i
                            arrival = start + offset
                            time.sleep(max(0, arrival - time.monotonic()))
                            lane = i % 2
                            future = lanes[lane].submit(
                                request, targets[lane], length, f"{block}-{i}", arrival
                            )
                            rows.append(
                                (
                                    {"index": i, "offset_s": offset, "output": length},
                                    future,
                                )
                            )
                    result["runs"].append(
                        {
                            "block": block,
                            "repeat": repeat,
                            "rows": [dict(**m, **f.result()) for m, f in rows],
                        }
                    )
                    OUTPUT.write_text(json.dumps(result, indent=2))
        result["shutdown"] = service.state
        OUTPUT.write_text(json.dumps(result, indent=2))
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
