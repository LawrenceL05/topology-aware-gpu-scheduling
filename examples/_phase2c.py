"""Admission-limited capacity probes and prospective Phase 2C decision."""
from concurrent.futures import ThreadPoolExecutor
import time

from examples._dynamo_aa import percentile


def confirm(pair):
    if len(pair) != 2 or {x["name"] for x in pair} != {"optimized", "baseline"}:
        return False
    base, opt = sorted(pair, key=lambda r: r["name"])
    return (base["block"] == opt["block"] and base["trace"] == opt["trace"]
            and opt["gpu"] >= 85 and opt["tokens_s"] >= .95 * base["tokens_s"]
            and opt["full_tokens_s"] >= .95 * base["full_tokens_s"]
            and opt["p95_ms"] <= min(1200, 1.1 * base["p95_ms"]))


def capacity_probe(send, target):
    start = time.monotonic()
    def stream(i):
        rows = []
        while time.monotonic()-start < 70:
            n = len(rows)
            row = dict(output=(16, 64)[(i+n)%2], target=target,
                       prompt=f"List successive positive integers. Capacity {i}-{n}.")
            begin = time.monotonic()
            if send(row, 15)["status"] != "ok":
                raise RuntimeError("capacity request failed")
            end = time.monotonic()
            rows.append((end-start, 1000*(end-begin), row["output"]))
        return rows

    with ThreadPoolExecutor(32) as executor:
        rows = [r for group in executor.map(stream, range(32)) for r in group]
    windows = []
    for offset in (10, 30, 50):
        sample = [x for x in rows if offset <= x[0] < offset+20]
        if not sample:
            raise RuntimeError("capacity probe stalled")
        windows.append(dict(rps=len(sample)/20, tokens_s=sum(x[2] for x in sample)/20,
                            p95_ms=percentile([x[1] for x in sample])))
    return windows


def sustained(windows):
    return len(windows) == 3 and all(x["p95_ms"] <= 1200 for x in windows)
