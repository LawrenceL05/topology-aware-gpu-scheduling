"""Summarize paired latency and GPU activity sampled during concurrent requests."""
import csv
import json
from pathlib import Path
from statistics import mean, median, quantiles
import matplotlib.pyplot as plt

folder = Path(__file__).resolve().parent
fig, axes = plt.subplots(2, 2, figsize=(9, 6), sharex=True, sharey="row")
for column, client in enumerate(("a40", "a10")):
    rows = [json.loads(line) for line in (folder / f"{client}.jsonl").read_text().splitlines()]
    rows = [r for r in rows if r["block"] >= 0]
    assert len(rows) == 80 and len({(r["block"],r["input"],r["output"]) for r in rows}) == 80
    for gpu in ("a40", "a10"):
        samples = [(float(t), int(value)) for t,value in csv.reader((folder / f"{gpu}-util.csv").open())]
        active = [value for t,value in samples if any(r["start"] <= t <= r["end"] for r in rows)]
        print(client, gpu, "active-window mean utilization", round(mean(active),1), "samples",len(active))
    for rid, out in enumerate((16,128)):
        ax = axes[rid,column]
        sizes = [32,128,512,2048]
        for gpu in ("a40","a10"):
            groups = [[1000*r["latency"][gpu] for r in rows if r["input"] == n and r["output"] == out] for n in sizes]
            quart = [quantiles(g,n=4,method="inclusive") for g in groups]
            line, = ax.plot(sizes,[median(g) for g in groups],marker="o",label=gpu.upper())
            ax.fill_between(sizes,[q[0] for q in quart],[q[2] for q in quart],color=line.get_color(),alpha=.18)
            print(client,out,gpu,[round(median(g),1) for g in groups])
        print("A40 wins",sum(r["latency"]["a40"] < r["latency"]["a10"] for r in rows if r["output"]==out))
        ax.set_xscale("log",base=2)
        ax.set_xticks(sizes,[str(n) for n in sizes])
        ax.set_title(f"Client on {client.upper()} · {out} output tokens")
        ax.set_ylabel("Latency (ms)")
        ax.set_xlabel("Input tokens")
        ax.legend()
all_rows = []
for client in ("a40","a10"):
    all_rows.extend(json.loads(line) for line in (folder / f"{client}.jsonl").read_text().splitlines())
heldout = [r for r in all_rows if r["block"] >= 0]
first = min(r["start"] for r in heldout)
last = max(r["end"] for r in heldout)
for gpu in ("a40", "a10"):
    with (folder / f"{gpu}-util.csv").open() as stream:
        samples = [(float(t), int(value)) for t, value in csv.reader(stream)]
    measured = [v for t,v in samples if first <= t <= last]
    print(gpu, "whole evaluation-window mean", round(mean(measured),1), "samples", len(measured))
fig.suptitle("Measured latency by client location · Qwen3-0.6B")
fig.text(.5, .012, "Lines show medians. Bands cover the middle 50% of ten paired trials per setting.", ha="center", fontsize=9)
fig.tight_layout(rect=(0, .045, 1, .97))
fig.savefig(folder / "locality.png",dpi=165)
