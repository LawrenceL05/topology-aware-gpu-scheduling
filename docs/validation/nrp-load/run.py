"""Open-loop paired trace replay over two fixed, serial replica admission queues."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import random
from statistics import median
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nrp-warm-curves"))
from run import MODEL, request


def infer(url, length, output):
    reply, _ = request(
        url,
        "/v1/completions",
        dict(
            model=MODEL,
            prompt=[100] * length,
            temperature=0,
            max_tokens=output,
            min_tokens=output,
            ignore_eos=True,
        ),
    )
    if (reply["usage"]["prompt_tokens"], reply["usage"]["completion_tokens"]) != (
        length,
        output,
    ):
        raise RuntimeError("Token count mismatch")


def execute(url, shape, arrival):
    dispatch = time.monotonic()
    error = None
    try:
        infer(url, *shape)
    except Exception as exc:
        error = str(exc)
    return dict(
        queue_s=dispatch - arrival, jct_s=time.monotonic() - arrival, error=error
    )


def replay(urls, costs, trace, policy):
    lanes = {node: ThreadPoolExecutor(1) for node in urls}
    free = dict.fromkeys(urls, 0.0)
    records = []
    wall_start = time.time()
    start = time.monotonic()
    try:
        for i, (offset, shape) in enumerate(trace):
            arrival = start + offset
            time.sleep(max(0.0, arrival - time.monotonic()))
            node = (
                sorted(urls)[i % 2]
                if policy == "round_robin"
                else min(urls, key=lambda n: max(free[n], offset) + costs[n][shape])
            )
            free[node] = max(free[node], offset) + costs[node][shape]
            records.append(
                (
                    dict(index=i, offset=offset, shape=shape, node=node),
                    lanes[node].submit(execute, urls[node], shape, arrival),
                )
            )
        rows = [dict(**meta, **future.result()) for meta, future in records]
    finally:
        for lane in lanes.values():
            lane.shutdown()
    return dict(
        start=wall_start, end=time.time(), duration=time.monotonic() - start, rows=rows
    )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("a")
    p.add_argument("b")
    p.add_argument("output", type=Path)
    args = p.parse_args()
    urls = dict(a=args.a, b=args.b)
    shapes = ((32, 8), (512, 32))
    costs = {n: {} for n in urls}
    for node, url in urls.items():
        for shape in shapes:
            trials = []
            for _ in range(4):
                t = time.monotonic()
                infer(url, *shape)
                trials.append(time.monotonic() - t)
            costs[node][shape] = median(trials[1:])
    capacity = sum(
        1 / mean_cost for mean_cost in (sum(v.values()) / 2 for v in costs.values())
    )
    result = dict(
        capacity_estimate_rps=capacity,
        calibration={n: list(v.values()) for n, v in costs.items()},
        shapes=shapes,
        runs=[],
    )
    for repeat in range(4):
        for load in (0.6, 1.3):
            jobs = list(shapes) * 8
            random.Random(4500 + repeat).shuffle(jobs)
            trace = [(i / (capacity * load), job) for i, job in enumerate(jobs)]
            order = ["round_robin", "earliest_finish"]
            if repeat % 2:
                order.reverse()
            for policy in order:
                run = replay(urls, costs, trace, policy)
                result["runs"].append(
                    dict(repeat=repeat, load=load, policy=policy, **run)
                )
                args.output.write_text(json.dumps(result, indent=2))
                print(repeat, load, policy, flush=True)


if __name__ == "__main__":
    main()
