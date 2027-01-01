"""Summarize simulated replay and socket events, including failed passes."""
import csv
import gzip
import json
from collections import Counter
from pathlib import Path
from statistics import mean
import sys

from examples._dynamo_aa import percentile
from examples.phase3b import export
from examples.phase3c_results import contrasts


def summarize(root, out):
    out.mkdir(exist_ok=True, parents=True)
    rows, sockets, comparisons, shapes = [], [], [], []
    for run in sorted(root.iterdir()):
        if not (run/"connections.csv").exists():
            continue
        report = json.loads((run/"report.json").read_text())
        if not report.get("simulated"):
            raise ValueError("only local simulated evidence accepted")
        with (run/"connections.csv").open() as f:
            events = list(csv.DictReader(f))
        counts = Counter(r["event"] for r in events)
        ages = [float(r["age_ms"]) for r in events if r["event"]=="reuse"]
        idle = [float(r["idle_ms"]) for r in events if r["event"]=="reuse"]
        sockets.append(dict(trial=run.name, opened=counts["new"], reused=counts["reuse"],
                            expired=counts["expired"], peer_closed=counts["peer_closed"],
                            errors=counts["failure"], reuse_p95_age_ms=percentile(ages),
                            reuse_p95_idle_ms=percentile(idle), shutdown=counts["shutdown"]))
        means = []
        groups = {}
        for i,path in enumerate(sorted(run.glob("pass-*.json.gz")),1):
            with gzip.open(path) as f:
                p=json.load(f)
            all_rows=p["rows"]
            scored=[r for r in all_rows if r["scored"] and r["status"]=="ok"]
            status=Counter(r["status"] for r in all_rows)
            if not scored:
                raise ValueError("no successful scored requests")
            value=1000*mean(r["jct_s"] for r in scored)
            rows.append(dict(trial=run.name, number=i, policy=p["policy"], total=len(all_rows),
                             successes=status["ok"], failures=len(all_rows)-status["ok"],
                             scored_ok=len(scored), mean_ms=value,
                             p95_ms=1000*percentile([r["jct_s"] for r in scored]),
                             queue_ms=1000*mean(r["client_queue_s"] for r in scored),
                             http_ms=mean(r["http_ms"] for r in scored),
                             completed_rps=sum(r["status"]=="ok" and 15<=r["finish_s"]<45 for r in all_rows)/30,
                             lane0_pct=100*mean(r["lane"]==0 for r in scored),
                             short_lane0_pct=100*mean(r["lane"]==0 for r in scored if r["output"]==16),
                             long_lane0_pct=100*mean(r["lane"]==0 for r in scored if r["output"]==64),
                             lane0_token_pct=100*sum(r["output"] for r in scored if r["lane"]==0)/sum(r["output"] for r in scored)))
            if status["ok"]==len(all_rows):
                means.append(value)
                groups.setdefault(p["policy"], []).extend(scored)
        if len(means)==8 and report.get("post_capacity"):
            pre,post=report["block_rates"][0],report["post_capacity"]
            for policy, group in groups.items():
                for n in (0,16,64):
                    selected = [r for r in group if not n or r["output"]==n]
                    shapes.append(dict(trial=run.name,policy=policy,tokens=n or "all",n=len(selected),
                                       mean_ms=1000*mean(r["jct_s"] for r in selected),
                                       queue_ms=1000*mean(r["client_queue_s"] for r in selected),
                                       http_ms=mean(r["http_ms"] for r in selected)))
            diff = contrasts(means)
            drift = 100*(post/pre-1)
            closed = report["paced"]
            original = 100*(closed["post"]["closed"]/closed["pre"]["closed"]-1)
            ready = (abs(drift)<=10 and abs(original)<=10 and abs(diff["endpoint_minus_compute_ms"])<=6
                     and diff["mean_repeat_ms"]<=6 and not counts["failure"] and not report.get("stop_reason"))
            comparisons.append(dict(trial=run.name,pre=pre,post=post,drift_pct=drift,
                                    closed_drift_pct=original, repeatability_ok=ready, **diff))
    export(out/"local-passes.csv",rows)
    export(out/"local-sockets.csv",sockets)
    if comparisons:
        export(out/"local-lengths.csv", shapes)
        export(out/"local-contrasts.csv",comparisons)


if __name__ == "__main__":
    summarize(Path(sys.argv[1]),Path(sys.argv[2]))
