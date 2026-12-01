"""Validate KAI success, pod exit 17, physical placement, and observed cleanup."""

import argparse
import json
import re
import subprocess
import time
import uuid

from topology_scheduler import (
    KAIWorkload,
    KubernetesKAIClient,
    Node,
    Workload,
    choose_placement,
)
from topology_scheduler.kai_backend import cancel, status, submit


def kubectl(*args):
    return subprocess.check_output(["kubectl", *args], text=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--namespace", required=True)
    p.add_argument("--queue", required=True)
    p.add_argument("--node", required=True, help="GPU node hostname label")
    args = p.parse_args()
    resources = json.loads(kubectl("get", "--raw", "/apis/scheduling.run.ai/v2alpha2"))
    if "podgroups" not in {r["name"] for r in resources["resources"]}:
        raise RuntimeError("PodGroup API is unavailable")
    print(kubectl("version", "-o", "json"), flush=True)
    client = KubernetesKAIClient.from_environment()
    plan = choose_placement(
        [Node(args.node, "gpu", 1, 1)], Workload(1, 0, {"gpu": 1}), {}
    )
    for code in (0, 17):
        name = "kai-check-" + uuid.uuid4().hex[:12]
        pod = name + "-0"
        work = KAIWorkload(
            name=name,
            namespace=args.namespace,
            queue=args.queue,
            image="nvcr.io/nvidia/cuda:12.8.1-base-ubuntu24.04",
            command=(
                "sh",
                "-ec",
                f"nvidia-smi --query-gpu=uuid --format=csv,noheader; exit {code}",
            ),
        )
        submit(plan, work, client)
        try:
            deadline = time.monotonic() + 600
            while status(work, client, expected_workers=1).phase not in (
                "succeeded",
                "failed",
            ):
                if time.monotonic() >= deadline:
                    raise TimeoutError(name)
                time.sleep(1)
            obj = json.loads(
                kubectl("get", "pod", pod, "-n", args.namespace, "-o", "json")
            )
            group = json.loads(
                kubectl(
                    "get",
                    "podgroups.scheduling.run.ai",
                    name,
                    "-n",
                    args.namespace,
                    "-o",
                    "json",
                )
            )
            if (
                obj["spec"]["schedulerName"] != "kai-scheduler"
                or group["spec"]["queue"] != args.queue
            ):
                raise RuntimeError("Unexpected scheduler or admitted queue")
            actual = obj["status"]["containerStatuses"][0]["state"]["terminated"][
                "exitCode"
            ]
            gpu = kubectl("logs", pod, "-n", args.namespace).strip()
            if (
                actual != code
                or obj["spec"]["nodeName"] != args.node
                or not re.fullmatch(r"GPU-[0-9a-fA-F-]{36}", gpu)
            ):
                raise RuntimeError(f"Unexpected execution on {pod}: {actual}, {gpu}")
            print(
                json.dumps(
                    dict(
                        pod=pod,
                        scheduler=obj["spec"]["schedulerName"],
                        pod_group=group["metadata"]["uid"],
                        group_status=group.get("status"),
                        node=args.node,
                        gpu=gpu,
                        exit_code=actual,
                    )
                ),
                flush=True,
            )
        finally:
            cancel(work, client, worker_count=1)
            for kind, key in (("pod", pod), ("podgroups.scheduling.run.ai", name)):
                kubectl(
                    "wait",
                    "--for=delete",
                    f"{kind}/{key}",
                    "-n",
                    args.namespace,
                    "--timeout=120s",
                )
            print(f"Verified deletion of {pod} and {name}", flush=True)


if __name__ == "__main__":
    main()
