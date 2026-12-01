"""Summarize paired holdout jobs; run alongside results.json."""
import json
from pathlib import Path
from statistics import median, quantiles

import matplotlib.pyplot as plt

folder = Path(__file__).resolve().parent
data = json.loads((folder / "results.json").read_text())
rows = [r for r in data["records"] if r["phase"] == "evaluation"]
names = {e["node_name"]: e["devices"][0]["name"] for e in data["inventory"]}
sizes = sorted({r["fills"] for r in rows})
fig, ax = plt.subplots(figsize=(8, 4.8))
for node, model in names.items():
    groups = [[r["jct_s"] for r in rows if r["node"] == node and r["fills"] == n] for n in sizes]
    quartiles = [quantiles(g, n=4, method="inclusive") for g in groups]
    line, = ax.plot(sizes, [median(g) for g in groups], marker="o", label=f"{model} ({node})")
    ax.fill_between(sizes, [q[0] for q in quartiles], [q[2] for q in quartiles],
                    color=line.get_color(), alpha=0.18)
ax.set_xscale("log", base=2)
ax.set_xticks(sizes, [f"{n:,}" for n in sizes])
ax.set(xlabel="Number of 128 MiB fills", ylabel="Job completion time (seconds)",
       title="Measured Ray job completion time · one GPU worker")
ax.legend()
ax.grid(axis="y", alpha=0.3)
fig.text(.5, .015, "Median and interquartile range across 10 fresh paired trials per size",
         ha="center", fontsize=9)
fig.tight_layout(rect=(0, .04, 1, 1))
fig.savefig(folder / "completion-time.png", dpi=160)
totals = dict(current=0., adjusted=0.)
wins = dict(current=0, adjusted=0)
for n in sizes:
    subset = [r for r in rows if r["fills"] == n]
    summary = {node: round(median(r["jct_s"] for r in subset if r["node"] == node), 4) for node in names}
    for block in range(10):
        pair = {r["node"]: r for r in subset if r["block"] == block}
        assert len(pair) == 2
        winner = min(pair, key=lambda node: pair[node]["jct_s"])
        choices = next(iter(pair.values()))["choices"]
        for rule, node in choices.items():
            totals[rule] += pair[node]["jct_s"]
            wins[rule] += node == winner
    print(n, summary, choices)
print("Total seconds", totals, "correct", wins)
rates = data["fits"]
local_rate, local_cost = rates["head"]
remote_rate, remote_cost = rates["worker"]
print("Fitted crossover (fills)", (remote_cost - local_cost) / (local_rate - remote_rate))
print("Aggregate JCT reduction (%)", 100 * (1 - totals["adjusted"] / totals["current"]))
for node in names:
    subset = [r for r in rows if r["node"] == node]
    print(node, "reservation/setup/remaining overhead (s)", [
        median(r[k] for r in subset) for k in ("reservation_s", "setup_s")],
        median(r["jct_s"]-r["gpu_s"]-r["setup_s"]-r["reservation_s"] for r in subset))
