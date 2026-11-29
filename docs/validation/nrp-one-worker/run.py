"""Matched one-worker GPU memory-fill benchmark. Run from the repo root on Ray."""
import ctypes as c
import json
import os
import time
import uuid
from dataclasses import asdict
from pathlib import Path
from statistics import median

import ray
from topology_scheduler import Workload, choose_placement, discover_ray_gpu_inventory
from topology_scheduler.ray_backend import run


def fill(rank):
    driver = c.CDLL("libcuda.so.1")

    def check(status):
        if status:
            raise RuntimeError(f"CUDA driver status {status}")

    check(driver.cuInit(0))
    device = c.c_int()
    check(driver.cuDeviceGet(c.byref(device), 0))
    identifier = (c.c_ubyte * 16)()
    check(driver.cuDeviceGetUuid(c.byref(identifier), device))
    context = c.c_void_p()
    check(driver.cuDevicePrimaryCtxRetain(c.byref(context), device))
    check(driver.cuCtxSetCurrent(context))
    pointer = c.c_uint64()
    size = 128 * 1024**2
    words = c.c_size_t(size // 4)
    try:
        check(driver.cuMemAlloc_v2(c.byref(pointer), c.c_size_t(size)))
        check(driver.cuMemsetD32_v2(pointer, 0, words))
        check(driver.cuCtxSynchronize())
        start = time.perf_counter()
        for value in range(2048):
            check(driver.cuMemsetD32_v2(pointer, value, words))
        check(driver.cuCtxSynchronize())
        seconds = time.perf_counter() - start
        sample = c.c_uint32()
        check(driver.cuMemcpyDtoH_v2(c.byref(sample), pointer, c.c_size_t(4)))
        if sample.value != 2047:
            raise RuntimeError("Incorrect GPU output")
        return dict(node_id=ray.get_runtime_context().get_node_id(),
                    gpu_uuid="GPU-" + str(uuid.UUID(bytes=bytes(identifier))), gpu_seconds=seconds)
    finally:
        if pointer.value:
            driver.cuMemFree_v2(pointer)
        driver.cuCtxSetCurrent(None)
        driver.cuDevicePrimaryCtxRelease_v2(device)


def main():
    inventory = discover_ray_gpu_inventory(timeout=120)
    nodes = [entry.as_planner_node() for entry in inventory]
    if len(nodes) != 2 or len({node.gpu_model for node in nodes}) != 2:
        raise RuntimeError("Expected two distinct GPU models")
    by_name = {entry.node_name: entry for entry in inventory}

    def job(candidates, profile, policy):
        start = time.perf_counter()
        plan = choose_placement(candidates, Workload(1, 0.2, profile), {}, policy=policy)
        actual, = run(plan, fill)
        elapsed = time.perf_counter() - start
        selected, = plan.workers
        entry = by_name[selected.name]
        if actual["node_id"] != entry.node_id or actual["gpu_uuid"] not in {d.uuid for d in entry.devices}:
            raise RuntimeError("Execution differed from placement")
        return dict(policy=policy, model=selected.gpu_model, node=selected.name,
                    jct_seconds=elapsed, **actual)

    calibration = {node.gpu_model: [] for node in nodes}
    for i in range(6):
        for node in (nodes if i % 2 == 0 else nodes[::-1]):
            sample = job([node], {node.gpu_model: 1}, "combined")
            if i:
                calibration[node.gpu_model].append(sample["gpu_seconds"])
    profile = {key: median(values) for key, values in calibration.items()}
    pairs = []
    for i in range(20):
        order = ["gpu_count", "combined"]
        if i % 2:
            order.reverse()
        pairs.append([job(nodes, profile, policy) for policy in order])
        print("Completed pair", i + 1, flush=True)
    Path("/tmp/model-result.json").write_text(json.dumps(dict(
        inventory=[asdict(entry) for entry in inventory], calibration=calibration,
        profile=profile, pairs=pairs), indent=2) + "\n")


if __name__ == "__main__":
    ray.init(address="auto", runtime_env={"working_dir": os.getcwd()})
    try:
        main()
    finally:
        ray.shutdown()
