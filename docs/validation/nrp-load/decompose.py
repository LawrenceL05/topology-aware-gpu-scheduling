"""Decompose the 130%-load matched JCT regression. Run alongside results.json."""

import json
from math import isclose
from pathlib import Path
from statistics import mean


def matched_rows(runs, policy):
    result = {}
    for run in runs:
        if run["load"] != 1.3 or run["policy"] != policy:
            continue
        for row in run["rows"]:
            key = run["repeat"], row["index"], tuple(row["shape"]), row["offset"]
            if key in result or row["error"] is not None:
                raise ValueError(f"Duplicate or failed request: {policy} {key}")
            if not 0 <= row["queue_s"] <= row["jct_s"] or row["jct_s"] == 0:
                raise ValueError(f"Invalid timing: {policy} {key}")
            result[key] = row
    return result


def summarize(pairs, total):
    baseline = [b["jct_s"] for b, _ in pairs]
    selected = [s["jct_s"] for _, s in pairs]
    queue = []
    after = []
    for b, s in pairs:
        queue.append((s["queue_s"] - b["queue_s"]) / b["jct_s"])
        after.append(
            ((s["jct_s"] - s["queue_s"]) - (b["jct_s"] - b["queue_s"])) / b["jct_s"]
        )
    ratio = mean(s / b for b, s in zip(baseline, selected))
    assert isclose(ratio, 1 + mean(queue) + mean(after))
    print(
        f"{len(pairs):2d} pairs | mean seconds {mean(baseline):.4f} -> {mean(selected):.4f} | "
        f"mean ratio {ratio:.5f} | queue {100 * mean(queue):+.3f} pp | "
        f"after {100 * mean(after):+.3f} pp | overall contribution "
        f"{100 * (ratio - 1) * len(pairs) / total:+.3f} pp"
    )


def main():
    runs = json.loads(Path(__file__).with_name("results.json").read_text())["runs"]
    base = matched_rows(runs, "round_robin")
    selected = matched_rows(runs, "earliest_finish")
    if base.keys() != selected.keys() or len(base) != 64:
        raise ValueError("Expected 64 matched high-load pairs")
    keys = sorted(base)
    for shape in sorted({k[2] for k in keys}):
        group = [k for k in keys if k[2] == shape]
        print("Shape", shape)
        summarize([(base[k], selected[k]) for k in group], len(keys))
        if shape == (32, 8):
            ordered = sorted(group, key=lambda k: base[k]["jct_s"])
            for label, half in (
                ("Faster baseline half", ordered[:16]),
                ("Slower baseline half", ordered[16:]),
            ):
                print(label)
                summarize([(base[k], selected[k]) for k in half], len(keys))
    print("All high-load requests")
    summarize([(base[k], selected[k]) for k in keys], len(keys))


if __name__ == "__main__":
    main()
