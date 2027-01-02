"""Matched endpoint controls (A) and capacity-scaled sustained loads (B)."""
from concurrent.futures import ThreadPoolExecutor
import gzip
import itertools
import json
import math
import random
from statistics import mean, median
import time

from examples import dynamo_policy_compare as policy
from examples._admission import diagnose
from examples._admission_sweep import snapshot
from examples._dynamo_aa import fingerprint, make_trace, run_pass, pass_summary, percentile

WARM, WINDOW = 15, 30
CELLS = [(75, a, b) for a, b in [(0, 0), (12, 0), (0, 12), (24, 0), (0, 24)]]
CELLS += [(pct, 12, 0) for pct in (25, 50, 90, 105)]


def pilot(args, targets, send, out, *, repetitions=3):
    """Concurrent closed-loop workers. Count completions inside the window only."""
    warm = getattr(args, "capacity_warmup", WARM)
    for rep in range(repetitions):
        times = [[], []]
        start = time.perf_counter()
        def stream(i):
            lane = i % 2
            k = count = 0
            while time.perf_counter() - start < warm + WINDOW:
                row = dict(target=targets[lane], lane=lane, output=args.outputs[(i//2+k) % 2],
                           prompt=f"List successive positive integers. Pilot {rep}-{i}-{k}.")
                began = time.perf_counter()
                result = send(row, args.request_timeout)
                finished = time.perf_counter()
                if getattr(args, "phase3c", False) and warm <= finished-start < warm+WINDOW:
                    times[lane].append(1000*(finished-began))
                if result["status"] != "ok":
                    raise RuntimeError(f"pilot failure: {result}")
                count += warm <= finished - start < warm + WINDOW
                k += 1
            return count
        with ThreadPoolExecutor(max_workers=2*args.inflight) as pool:
            counts = list(pool.map(stream, range(2*args.inflight)))
        rates = [sum(counts[i::2])/WINDOW for i in (0, 1)]
        if getattr(args, "phase3c", False):
            latency = [percentile(v) for v in times]
            print("Capacity p95 ms", latency, flush=True)
            if hasattr(args, "probe_log"):
                args.probe_log.update(closed_p95=latency, closed_rates=rates)
            if any(v is None or v > 1200 for v in latency):
                raise RuntimeError("pilot exceeds 1.2s p95 budget")
        out.append(rates)
        print("Pilot", rep, rates, flush=True)
    # Balanced RR can send half the total rate to the slower replica.
    capacity = 2 * min(map(median, zip(*out)))
    if not math.isfinite(capacity) or capacity <= 0:
        raise ValueError("invalid pilot")
    return capacity


def schedule(seed):
    rng = random.Random(seed)
    orders = {}
    for cell in CELLS:
        orders[cell] = list(itertools.permutations(policy.POLICIES))
        rng.shuffle(orders[cell])
    for block in range(6):
        for cell in rng.sample(CELLS, len(CELLS)):
            yield block, cell, orders[cell][block]


def workload(args, targets, block, rate):
    # Balance lengths independently before and after warmup. Never reset queues.
    trace = []
    for phase, duration in enumerate((WARM, WINDOW)):
        count = 2 * round(rate * duration / 2)
        if not 2 <= count <= 10000:
            raise ValueError("unsupported pilot rate")
        part = make_trace(count/duration, count, 2*block+phase, args.seed, targets, args.outputs)
        for r in part:
            r.update(index=len(trace), offset_s=r["offset_s"] + phase*WARM, scored=bool(phase))
            trace.append(r)
    return trace


def experiment(args, report, targets, send, checkpoint, cal, timed_send):
    report["scope"] = "A/B, single host, synthetic post-response delay, sustained open-loop arrivals"
    capacity = pilot(args, targets, send, report.setdefault("pilot_rps", []))
    report.update(capacity=capacity, warm_seconds=WARM, window_seconds=WINDOW,
                  schedule=list(schedule(args.seed)))
    print("Frozen RR capacity", capacity, flush=True)
    checkpoint()

    def probe():
        return snapshot(args.system_port_base, targets)

    for block, (pct, a, b), order in report["schedule"]:
        profile = dict(cal, endpoint_ms=[a, b], near_ms=max(a, b))
        rate = capacity*pct/100
        base = workload(args, targets, block, rate)
        digest = fingerprint(policy.inputs(base))
        plans = {name: policy.route(base, name, targets, profile, args.inflight) for name in order}
        if not a and not b and plans["compute"] != plans["endpoint"]:
            raise RuntimeError("zero-delay plans diverge")
        for name in order:
            time.sleep(1)
            trace = plans[name]
            if fingerprint(policy.inputs(trace)) != digest:
                raise RuntimeError("unmatched inputs")
            number = len(report["runs"])+1
            entry = dict(block=block, policy=name, pct=pct, delay=[a,b], rate=rate,
                         workload_sha256=digest, before=probe(), start_ns=time.time_ns())
            def measured(row, timeout):
                return timed_send(send, row, timeout, profile["endpoint_ms"][row["lane"]])
            run_pass(trace, measured, inflight=args.inflight, request_timeout=args.request_timeout,
                     pass_timeout=args.pass_timeout, sample=probe, sample_interval=args.sample_interval,
                     record=entry)
            entry.update(end_ns=entry["start_ns"]+round(entry["duration_s"]*1e9), after=probe())
            file = args.output.parent/f"pass-{number:03}.json.gz"
            with gzip.open(file, "wt", compresslevel=2) as f:
                json.dump(entry, f, allow_nan=False)
            stats = pass_summary(entry)
            if stats["failures"] or report["gpu_errors"]:
                raise RuntimeError(f"incomplete pass {number}: {stats}")
            rows = [r for r in entry["rows"] if r["scored"]]
            ms = 1000*mean(r["jct_s"] for r in rows)
            report["runs"].append(dict(file=file.name, block=block, pct=pct, delay=[a,b],
                policy=name, rate=rate, actual_offered=len(rows)/WINDOW, n=len(rows),
                workload_sha256=digest, mean_ms=ms, full_pass=stats,
                admission=diagnose(entry, args.inflight)))
            print("AB", number, block, pct, a, b, name, len(rows), round(ms, 2), flush=True)
            checkpoint()
