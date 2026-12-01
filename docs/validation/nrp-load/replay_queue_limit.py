"""Offline serial-lane replay using the pre-run median service times."""
import json
from pathlib import Path
from statistics import mean

data = json.loads(Path(__file__).with_name("results.json").read_text())
cost = data["calibration"]
# One short request's calibrated service time on the faster replica.
cap = min(times[0] for times in cost.values())
summaries = {}
for policy in ("round_robin", "earliest_finish", "bounded_wait"):
    rows = []
    switches = misses = 0
    for run in data["runs"]:
        if run["load"] != 1.3 or run["policy"] != "earliest_finish":
            continue
        free = dict.fromkeys(cost, 0.0)
        for job in run["rows"]:
            shape = data["shapes"].index(job["shape"])
            wait = {n: max(0, t - job["offset"]) for n, t in free.items()}
            finish = {n: w + cost[n][shape] for n, w in wait.items()}
            node = min(finish, key=finish.get)
            if policy == "round_robin":
                node = sorted(cost)[job["index"] % 2]
            elif policy == "earliest_finish":
                assert node == job["node"]
            elif shape == 0 and wait[node] > cap:
                earlier = min(wait, key=wait.get)
                switches += earlier != node
                node = earlier
            misses += shape == 0 and wait[node] > cap
            free[node] = job["offset"] + finish[node]
            rows.append((shape, wait[node], finish[node]))
    assert len(rows) == 64
    print(policy, "switches", switches, "short over cap", misses)
    summaries[policy] = []
    for shape in (0, 1):
        group = [r for r in rows if r[0] == shape]
        summaries[policy].append((mean(r[1] for r in group), mean(r[2] for r in group)))
        print(data["shapes"][shape], "mean queue / JCT", mean(r[1] for r in group), mean(r[2] for r in group))

# Use separate axes for measured request ratios and simulated durations.
import matplotlib.pyplot as plt
from decompose import matched_rows

baseline = matched_rows(data["runs"], "round_robin")
selected = matched_rows(data["runs"], "earliest_finish")
assert baseline.keys() == selected.keys() and len(baseline) == 64
fig, (live, replay) = plt.subplots(1, 2, figsize=(10, 4.1), layout="constrained")
ratios = [
    mean(selected[k]["jct_s"] / baseline[k]["jct_s"] for k in baseline if k[2] == tuple(shape))
    for shape in data["shapes"]
]
bars = live.bar(["Short", "Long"], ratios, color="#486f91", width=.5)
live.bar_label(bars, fmt="%.3f", padding=4)
live.axhline(1, color="#444444", linestyle="--", linewidth=1)
live.set(title="Measured on NRP", ylabel="Mean paired JCT ratio to round-robin", ylim=(0, 1.4))
for offset, policy, label, color in [
    (-.18, "earliest_finish", "Earliest finish", "#486f91"),
    (.18, "bounded_wait", "Queue-delay rule", "#b75e29"),
]:
    short, long = summaries[policy]
    bars = replay.bar([offset, 1 + offset], [short[0], long[1]], width=.36, label=label, color=color)
    replay.bar_label(bars, fmt="%.3f", padding=4)
replay.set(title="Offline replay", ylabel="Mean time (seconds)", ylim=(0, 2.15))
replay.set_xticks([0, 1], ["Short queue delay", "Long completion time"])
replay.legend(loc="upper left", frameon=False)
fig.savefig(Path(__file__).with_name("high-load.png"), dpi=180)
