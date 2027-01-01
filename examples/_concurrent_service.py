"""Calibration from mixed-length, concurrent HTTP service on two warm replicas."""
from concurrent.futures import ThreadPoolExecutor
from statistics import mean, median
import random
import threading
import time

LEVELS = (1, 4, 8, 16, 32)


def profile(rounds, outputs):
    """Use the lowest tested limit delivering >=90% of peak median throughput.

    Each service point is the median across repetitions of the shape-specific
    mean dispatch-to-response time. The client submission queue is excluded.
    """
    curves, knees = [], []
    for lane in range(2):
        curve = []
        for level in LEVELS:
            groups = [[r for r in p["rows"] if r["lane"] == lane]
                      for p in rounds if p["level"] == level]
            if len(groups) != 3 or any(not g or any(r["status"] != "ok" for r in g) for g in groups):
                raise ValueError("three complete calibration repetitions required")
            rates = [len(g) / (max(r["finish_s"] for r in g) - min(r["dispatch_s"] for r in g))
                     for g in groups]
            costs = {str(shape): median(mean(r["http_ms"] for r in g if r["output"] == shape)
                                        for g in groups) for shape in outputs}
            curve.append(dict(level=level, rates=rates, rps=median(rates), service_ms=costs))
        threshold = 0.90 * max(p["rps"] for p in curve)
        knees.append(next(p["level"] for p in curve if p["rps"] >= threshold))
        curves.append(curve)
    return dict(service_slots=knees, curves=curves)


def estimate(curve, shape, concurrency):
    """Linear interpolation between adjacent observations. No extrapolation."""
    key = str(shape)
    if not curve[0]["level"] <= concurrency <= curve[-1]["level"]:
        raise ValueError("concurrency outside measured range")
    for a, b in zip(curve, curve[1:]):
        if concurrency <= b["level"]:
            w = (concurrency - a["level"]) / (b["level"] - a["level"])
            return (1 - w) * a["service_ms"][key] + w * b["service_ms"][key]
    raise ValueError("missing calibration levels")


def measure(args, targets, send, report, checkpoint):
    # Start both lanes together. Each lane has a separate bounded executor.
    rounds = report["concurrent_calibration"] = []
    for rep, levels in enumerate((LEVELS, LEVELS[::-1], (8, 32, 4, 16, 1))):
        lengths = list(args.outputs) * 48
        random.Random(args.seed + 10000 + rep).shuffle(lengths)
        # Prime the exact same prompts on each worker before sweeping limits.
        width = 8 if getattr(args, "phase3c", False) else 1
        prime_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=2*width) as primer:
            tasks = []
            for i, length in enumerate(lengths):
                for lane in (0, 1):
                    row = dict(index=i, target=targets[lane], lane=lane, output=length,
                               prompt=f"List successive positive integers. Concurrency {rep}-{i}.")
                    tasks.append((row, primer.submit(send, row, args.request_timeout)))
                if (i+1) % width and i+1 < len(lengths):
                    continue
                for row, task in tasks:
                    result = task.result()
                    report.setdefault("calibration_priming", []).append(dict(row, **result))
                    if result["status"] != "ok":
                        raise RuntimeError("invalid calibration priming")
                tasks.clear()
        report.setdefault("prime_seconds", []).append(time.perf_counter()-prime_start)
        for level in levels:
            barrier = threading.Barrier(2, timeout=30)
            start = time.perf_counter()

            def execute(lane, i):
                row = dict(index=i, target=targets[lane], lane=lane, output=lengths[i],
                           prompt=f"List successive positive integers. Concurrency {rep}-{i}.")
                t = time.perf_counter()
                response = send(row, args.request_timeout)
                end = time.perf_counter()
                return dict(row, **response, dispatch_s=t-start, finish_s=end-start,
                            http_ms=(end-t)*1000)

            def lane_run(lane):
                with ThreadPoolExecutor(max_workers=level) as pool:
                    barrier.wait()
                    return list(pool.map(lambda i: execute(lane, i), range(len(lengths))))

            entry = dict(level=level, repeat=rep, start_ns=time.time_ns())
            with ThreadPoolExecutor(max_workers=2) as pool:
                entry["rows"] = [r for rows in pool.map(lane_run, [0, 1]) for r in rows]
            entry["end_ns"] = time.time_ns()
            rounds.append(entry)
            checkpoint()
            if any(r["status"] != "ok" for r in entry["rows"]):
                raise RuntimeError("invalid calibration response")
            print("Concurrent calibration", rep, level, round(time.perf_counter()-start, 2), flush=True)
    return profile(rounds, args.outputs)
