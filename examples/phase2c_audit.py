"""Whole-container GPU activity and replay audit. Input timestamps are UTC."""
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import mean
import sys

from examples.phase2_results import summarize


def audit(root):
    runs = summarize(root)
    timing = json.loads((root/"timing.json").read_text())
    report = json.loads((root/"report.json").read_text())
    start, end = [datetime.fromisoformat(timing[k].replace("Z","+00:00")).timestamp()
                  for k in ("startedAt", "finishedAt")]
    with (root/"whole.csv").open() as f:
        data = [(datetime.strptime(t, "%Y/%m/%d %H:%M:%S.%f").replace(
            tzinfo=timezone.utc).timestamp(), int(u)) for t,u,_ in csv.reader(f)]
    with (root/"gpu.csv").open() as f:
        first = int(next(csv.DictReader(f))["ns"])/1e9
    gaps = [y[0]-x[0] for x,y in zip(data,data[1:])]
    if (not gaps or min(gaps) <= 0 or max(gaps) > 5 or abs(data[0][0]-start)>5
            or abs(data[-1][0]-end)>5 or any(not 0<=v<=100 for _,v in data)):
        raise ValueError("incomplete container monitoring")
    print("container seconds", end-start, "samples", len(data), "max gap", max(gaps))
    print("first probe offset", first-start, "mean busy", mean(x[1] for x in data),
          "zero samples", sum(v==0 for _,v in data))
    print("capacity probes", report["capacity_probes"])
    print("qualified", report["qualified"])
    for r in runs:
        print(r["block"], r["name"], "rps", r["completed"]/30,
              "mean arrival-based JCT", r["arrival_ms"], "executor", r["executor_ms"])


if __name__ == "__main__":
    audit(Path(sys.argv[1]))
