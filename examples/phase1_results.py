"""Validate and summarize matched local HTTP trials. No third-party packages."""
import csv
from math import isfinite
from statistics import mean, median
import sys

ARMS = {
    ("False", .2, 32): "base",
    ("True", .2, 32): "pool",
    ("False", 2, 32): "sparse",
    ("True", 2, 32): "both",
    ("True", 0, 32): "off",
    ("True", 2, 8): "cap8",
}
FIELDS = "client_ms server_ms sockets probes mean_ms p95_ms queue_ms rps".split()


def load(rows):
    trials = {}
    for row in rows:
        arm = ARMS[row["reuse"], float(row["interval"]), int(row["cap"])]
        rate, block = int(row["rate"]), int(row["block"])
        key = rate, block, arm
        values = {k: float(row[k]) for k in FIELDS}
        if (key in trials or int(row["n"]) != rate * 5 or
                not all(isfinite(v) and v >= 0 for v in values.values())):
            raise ValueError(f"invalid trial {key}")
        trials[key] = dict(values, position=int(row["position"]))
    expected = {(r, b, a) for r in [80, 240] for b in range(6) for a in ARMS.values()}
    if set(trials) != expected:
        raise ValueError("missing or unexpected trials")
    for r in (80, 240):
        for a in ARMS.values():
            if {trials[r, b, a]["position"] for b in range(6)} != set(range(6)):
                raise ValueError("unbalanced order")
    return trials


def summarize(trials):
    print("rate arm", *FIELDS)
    for rate in (80, 240):
        for arm in ARMS.values():
            rows = [trials[rate, b, arm] for b in range(6)]
            print(rate, arm, *(f"{mean(r[k] for r in rows):.3f}" for k in FIELDS))
        for field in ("client_ms", "server_ms", "mean_ms", "p95_ms", "queue_ms"):
            base = [trials[rate, b, "base"][field] for b in range(6)]
            both = [trials[rate, b, "both"][field] for b in range(6)]
            delta = [x-y for x, y in zip(base, both)]
            print(field, f"reduction {100*mean(delta)/mean(base):.1f}%",
                  f"wins {sum(d > 0 for d in delta)}/6",
                  f"paired ms min/median/max {min(delta):.3f}/{median(delta):.3f}/{max(delta):.3f}")


if __name__ == "__main__":
    with open(sys.argv[1], newline="") as source:
        summarize(load(csv.DictReader(source)))
