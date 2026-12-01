"""Matched one-worker GPU memory-fill benchmark. Run from the repo root on Ray."""
import ctypes as c
import json
import random
import os
import time
import uuid
from dataclasses import asdict
from pathlib import Path
from statistics import median

import ray
from topology_scheduler import Workload, choose_placement, discover_ray_gpu_inventory
from topology_scheduler.ray_backend import run


def fill(rank, *, fills):
    setup_start = time.perf_counter()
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
        for value in range(fills):
            check(driver.cuMemsetD32_v2(pointer, value, words))
        check(driver.cuCtxSynchronize())
        seconds = time.perf_counter() - start
        sample = c.c_uint32()
        check(driver.cuMemcpyDtoH_v2(c.byref(sample), pointer, c.c_size_t(4)))
        if sample.value != fills - 1:
            raise RuntimeError("Incorrect GPU output")
        return dict(node_id=ray.get_runtime_context().get_node_id(),
                    gpu_uuid="GPU-" + str(uuid.UUID(bytes=bytes(identifier))), setup_s=start - setup_start, gpu_s=seconds)
    finally:
        if pointer.value:
            driver.cuMemFree_v2(pointer)
        driver.cuCtxSetCurrent(None)
        driver.cuDevicePrimaryCtxRelease_v2(device)



SIZES = (512, 1024, 2048, 4096, 8192, 16384)


def main():
    inventory = discover_ray_gpu_inventory(timeout=120)
    nodes = [entry.as_planner_node() for entry in inventory]
    if len(nodes) != 2 or len({n.gpu_model for n in nodes}) != 2:
        raise RuntimeError("Two different GPU models required")
    entries = {entry.node_name: entry for entry in inventory}
    records = []
    fits = {}

    def score(node, fills, include_overhead):
        rate, overhead = fits[node.name]
        return fills * rate + (overhead if include_overhead else 0)

    def pick(candidates, scores):
        return choose_placement(candidates, Workload(1, 0.2, scores), {}, policy="combined")

    def execute(node, fills, phase, block, choices):
        start = time.perf_counter()
        # Execute each distinct placement once per pair, including the unused
        # candidate when both rules agree so the observed winner is available.
        if node.name in choices.values():
            adjusted = choices["adjusted"] == node.name
            plan = pick(nodes, {n.gpu_model: score(n, fills, adjusted) for n in nodes})
        else:
            plan = pick([node], {node.gpu_model: 1})
        timing = {}
        def worker(rank):
            return fill(rank, fills=fills)

        actual, = run(plan, worker, timings=timing)
        jct = time.perf_counter() - start
        entry = entries[node.name]
        if actual["node_id"] != entry.node_id or actual["gpu_uuid"] != entry.devices[0].uuid:
            raise RuntimeError("GPU placement mismatch")
        records.append(dict(phase=phase, block=block, fills=fills, node=node.name,
                            jct_s=jct, choices=choices, **timing, **actual))

    rng = random.Random(1130)
    for node in nodes:
        execute(node, 512, "warmup", 0, {})
    for phase, blocks in (("calibration", 6), ("evaluation", 10)):
        for block in range(blocks):
            sizes = list(SIZES)
            rng.shuffle(sizes)
            for fills in sizes:
                choices = {}
                if fits:
                    for rule in ("current", "adjusted"):
                        scores = {n.gpu_model: score(n, fills, rule == "adjusted") for n in nodes}
                        choices[rule] = pick(nodes, scores).workers[0].name
                order = nodes if (block + SIZES.index(fills)) % 2 == 0 else nodes[::-1]
                for node in order:
                    execute(node, fills, phase, block, choices)
            print(phase, block + 1, flush=True)
            Path("/tmp/sweep-results.json").write_text(json.dumps(dict(
                records=records, fits=fits, inventory=[asdict(e) for e in inventory]), indent=2))
        if phase == "calibration":
            for node in nodes:
                rows = [r for r in records if r["phase"] == phase and r["node"] == node.name]
                fits[node.name] = (median(r["gpu_s"] / r["fills"] for r in rows),
                                   median(r["jct_s"] - r["gpu_s"] for r in rows))
            print("Frozen fits", fits, flush=True)


if __name__ == "__main__":
    ray.init(address="auto", runtime_env={"working_dir": os.getcwd()})
    try:
        main()
    finally:
        ray.shutdown()
