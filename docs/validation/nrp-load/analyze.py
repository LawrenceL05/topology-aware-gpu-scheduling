"""Report trace metrics and time-weighted NVML activity by policy and offered load."""

import csv
import json
from pathlib import Path
from statistics import mean, median, quantiles

root = Path(__file__).resolve().parent
data = json.loads((root / "results.json").read_text())
samples = {}
for gpu in ("a", "b"):
    with (root / f"{gpu}.csv").open() as stream:
        samples[gpu] = [(float(t), float(v)) for t, v in csv.reader(stream)]


def activity(points, start, end):
    # Hold each observation until the next one; clip boundary intervals.
    weighted = covered = 0.0
    for (t, value), (next_t, _) in zip(points, points[1:]):
        seconds = max(0, min(end, next_t) - max(start, t))
        covered += seconds
        weighted += seconds * value
    if covered < 0.97 * (end - start):
        raise ValueError("GPU sample coverage below 97%")
    return weighted / covered


for load in (0.6, 1.3):
    for policy in ("round_robin", "earliest_finish"):
        runs = [r for r in data["runs"] if r["load"] == load and r["policy"] == policy]
        assert len(runs) == 4
        latency = []
        queue = []
        ratios = []
        failures = 0
        for run in runs:
            base = next(
                x
                for x in data["runs"]
                if x["policy"] == "round_robin"
                and (x["load"], x["repeat"]) == (load, run["repeat"])
            )
            for row, ref in zip(run["rows"], base["rows"], strict=True):
                assert (row["offset"], row["shape"]) == (ref["offset"], ref["shape"])
                if row["error"]:
                    failures += 1
                    continue
                latency.append(row["jct_s"])
                queue.append(row["queue_s"])
                if not ref["error"]:
                    ratios.append(row["jct_s"] / ref["jct_s"])
        print(
            load,
            policy,
            "failures",
            failures,
            "rps",
            round(len(latency) / sum(r["duration"] for r in runs), 3),
            "median/p95 JCT",
            round(median(latency), 3),
            round(quantiles(latency, n=100, method="inclusive")[94], 3),
            "mean queue",
            round(mean(queue), 3),
            "mean normalized JCT",
            round(mean(ratios), 3),
            "utilization",
            {
                g: round(
                    sum(
                        activity(samples[g], r["start"], r["end"]) * r["duration"]
                        for r in runs
                    )
                    / sum(r["duration"] for r in runs),
                    1,
                )
                for g in samples
            },
        )
