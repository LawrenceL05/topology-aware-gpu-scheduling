"""Recreate the latency figure and paired summaries from results.json."""
import json
from pathlib import Path
from statistics import median, quantiles

import matplotlib.pyplot as plt

folder = Path(__file__).resolve().parent
data = json.loads((folder / "results.json").read_text())
rows = [r for r in data["records"] if r["block"] >= 0]
fig, axes = plt.subplots(1, 2, figsize=(10, 4.5), sharey=False)
names = {"local": "A40 (local)", "remote": "A10 (remote)"}
for ax, output in zip(axes, (16, 128)):
    sizes = sorted({r["input"] for r in rows})
    for node, label in names.items():
        groups = [[r["seconds"] * 1000 for r in rows if (r["input"], r["output"], r["node"])
                   == (size, output, node)] for size in sizes]
        if any(len(g) != 10 for g in groups):
            raise ValueError("Incomplete measurements")
        quartiles = [quantiles(g, n=4, method="inclusive") for g in groups]
        line, = ax.plot(sizes, [median(g) for g in groups], marker="o", label=label)
        ax.fill_between(sizes, [q[0] for q in quartiles], [q[2] for q in quartiles],
                        color=line.get_color(), alpha=.18)
    ax.set_xscale("log", base=2)
    ax.set_xticks(sizes, [str(s) for s in sizes])
    ax.set(title=f"{output} output tokens", xlabel="Input tokens", ylabel="End-to-end latency (ms)")
    ax.grid(axis="y", alpha=.25)
    ax.legend()
    for size in sizes:
        pairs = [{r["node"]: 1000*r["seconds"] for r in rows if
                  (r["input"], r["output"], r["block"]) == (size, output, block)} for block in range(10)]
        print(size, output, *(round(median(p[n] for p in pairs), 1) for n in names),
              "local wins", sum(p["local"] < p["remote"] for p in pairs))
fig.suptitle("Measured inference latency from the A40 client · Qwen3-0.6B")
fig.text(.5, .015, "Median and interquartile range across 10 pairs per setting; panel scales differ.",
         ha="center")
fig.tight_layout(rect=(0, .055, 1, .96))
fig.savefig(folder / "latency.png", dpi=180)
