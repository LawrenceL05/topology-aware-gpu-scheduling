"""CPU-only Phase 3B. No cluster clients or network calls."""
from bisect import bisect_left
from collections import deque
import csv
import gzip
from heapq import heappop, heappush
from itertools import permutations
import json
from pathlib import Path
from statistics import fmean, median
import sys

from examples._dynamo_aa import percentile
from examples._feedback import Router
from examples.phase3_results import summarize


def export(path, records):
    with path.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(records[0]), lineterminator='\n')
        writer.writeheader()
        for row in records:
            writer.writerow({k: round(v, 5) if isinstance(v, float) else v for k,v in row.items()})


def plan():
    """Each allocation gets all three conditions and both orders."""
    for i, conditions in enumerate(permutations((0, 12, -12))):
        for j, delay in enumerate(conditions):
            for k in range(2):
                order = "ABBA" if (i+j+k)%2 == 0 else "BAAB"
                for pos, policy in enumerate(order):
                    yield dict(allocation=i+1, trace_seed=58000+i, condition=j+1,
                               delay_ms=delay, sequence=k+1, position=pos+1, policy=policy)


def replay(rows, cal, delay, endpoint):
    """FCFS simulation with measured per-request HTTP held fixed under reassignment."""
    cost = [max(delay, 0), max(-delay, 0)]
    router = Router([0, 1], dict(cal, endpoint_ms=cost), endpoint)
    queues = [deque(), deque()]
    events = []
    results = []

    def dispatch(lane, now):
        while queues[lane] and len(router.active[lane]) < 32:
            r = queues[lane].popleft()
            router.dispatch(r, now)
            end = now + (r["http_ms"]+cost[lane])/1000
            heappush(events, (end, r["index"], r))
            if r["scored"]:
                results.append(((end-r["offset_s"])*1000, (now-r["offset_s"])*1000,
                                cost[lane], lane))

    def advance(until):
        while events and events[0][0] <= until:
            now, _, r = heappop(events)
            router.complete(r, r)
            dispatch(r["lane"], now)

    for original in rows:
        r = original.copy()
        now = r["offset_s"]
        advance(now)
        router.assign(r, now)
        lane = r["lane"]
        queues[lane].append(r)
        dispatch(lane, now)
    advance(float("inf"))
    if any(router.counts()) or len(results) != sum(r["scored"] for r in rows):
        raise ValueError("incomplete replay")
    latency, wait, penalty, lanes = zip(*results)
    return dict(mean_ms=fmean(latency), p95_ms=percentile(latency), wait_ms=fmean(wait),
                penalty_ms=fmean(penalty), lane0_pct=100*(1-fmean(lanes)))


def errors(rows):
    waits = [(x["dispatch_s"]-x["decision_s"])*1000 for x in rows]
    pred = [x["queue_est_ms"][x["lane"]] for x in rows]
    http = [x["http_ms"] for x in rows]
    cpu = [x["compute_ms"][x["lane"]] for x in rows]
    return dict(n=len(rows), actual_wait_ms=fmean(waits), predicted_wait_ms=fmean(pred),
                wait_mae_ms=fmean(abs(a-b) for a,b in zip(waits,pred)),
                zero=sum(p==0 for p in pred),
                missed_10ms=sum(p==0 and a>10 for p,a in zip(pred,waits)),
                actual_http_ms=fmean(http), predicted_http_ms=fmean(cpu),
                http_mae_ms=fmean(abs(a-b) for a,b in zip(http,cpu)),
                end_mae_ms=fmean(abs(a+b-c-d) for a,b,c,d in zip(waits,http,pred,cpu)))


def audit(root, out):
    out.mkdir(parents=True, exist_ok=True)
    passes = list(summarize(root))
    if len(passes) != 14:
        raise ValueError("incomplete Phase 3 screen")
    report = json.loads((root/"report.json").read_text())
    devices = {x["rank"]: int(x["gpu_ids"][0]) for x in report["reservation"]["replicas"]}
    steps = [[], []]
    gpu = [[], []]
    with (root/"aa54-batches.csv").open() as f:
        for start,end,_,device,port,size,tokens in csv.reader(f):
            lane = int(port)-18301
            if devices[lane] != int(device) or int(end)<int(start):
                raise ValueError("worker mapping or interval")
            steps[lane].append((int(start),int(end),int(size),int(tokens)))
    with (root/"gpu.csv").open() as f:
        for r in csv.DictReader(f):
            gpu[int(r["index"])].append((int(r["ns"]),int(r["gpu_pct"])))
    for series in steps+gpu:
        series.sort()
    pauses, maxima = [], []
    windows, lanes, predictions, sensitivity, sources = [], [], [], [], []
    for i, (meta, check) in enumerate(zip(report["runs"], passes), 1):
        with gzip.open(root/meta["file"]) as f:
            data = json.load(f)
        base = dict(run=i, block=check["block"], delay=check["delay_ms"], policy=check["policy"])
        rows = data["rows"]
        if any(r["index"] != j or r["target"] != report["targets"][r["lane"]]
               or r["output"] != r["usage"]["completion_tokens"]
               or not r["offset_s"] <= r["submit_s"] <= r["dispatch_s"] <= r["finish_s"]
               or r["scored"] != (15 <= r["offset_s"] < 45) for j,r in enumerate(rows)):
            raise ValueError(f"bad request in pass {i}")
        scored = [r for r in rows if r["scored"]]
        feedback = base["policy"].startswith("feedback")
        for lane in (0,1):
            t = data["start_ns"]
            seq = steps[lane]
            active = seq[bisect_left(seq,(t,)):bisect_left(seq,(t+45*10**9,))]
            largest = 0
            for (start, end, size, _), (nxt, *_) in zip(active,active[1:]):
                duration = (nxt-start)/1e6
                largest = max(largest, duration)
                if duration <= 150:
                    continue
                a, b = (start-t)/1e9, (nxt-t)/1e9
                own = [x for x in rows if x["lane"]==lane]
                arrivals = [x for x in rows if a<=x.get("decision_s", x["submit_s"])<b]
                pauses.append(dict(**base, lane=lane, start_s=a, step_ms=duration,
                                   call_ms=(end-start)/1e6, gap_ms=(nxt-end)/1e6, size=size,
                                   assigned=sum(x["lane"]==lane for x in arrivals),
                                   dispatched=sum(a<=x["dispatch_s"]<b for x in own),
                                   completed=sum(a<=x["finish_s"]<b for x in own),
                                   min_outstanding=min((x["outstanding"][lane] for x in arrivals),
                                                       default=None) if feedback else None))
            maxima.append(dict(**base,lane=lane,longest_ms=largest))
        if feedback:
            for shape in (16,64):
                for full in (False,True):
                    group = [r for r in scored if r["output"] == shape and
                             (r["outstanding"][r["lane"]] >= 32) == full]
                    if group:
                        predictions.append(dict(**base, shape=shape, full=full, **errors(group)))
            for d in (0,3,6,12,24,48):
                for slow in (0,1):
                    changed = []
                    for r in scored:
                        a,b = [x+y for x,y in zip(r["compute_ms"],r["queue_est_ms"])]
                        if slow:
                            b += d
                        else:
                            a += d
                        pick = r["index"]%2 if a==b else int(b<a)
                        if (d==0 and pick!=r["compute_choice"]) or (
                                r["endpoint_ms"] == [d*(1-slow),d*slow] and pick!=r["endpoint_choice"]):
                            raise ValueError("choice mismatch")
                        changed.append(pick != r["compute_choice"])
                    sensitivity.append(dict(**base, penalty=d, slow=slow, n=len(changed),
                                            changed=sum(changed), flip_pct=100*fmean(changed)))
            if not base["delay"]:
                sources.append((i, rows))
        for left in range(15,45,5):
            period = [r for r in scored if left <= r["offset_s"] < left+5]
            windows.append(dict(**base, second=left,n=len(period),
                                mean_ms=fmean(r["jct_s"]*1000 for r in period),
                                p95_ms=percentile([r["jct_s"]*1000 for r in period]),
                                admission_ms=fmean(r["client_queue_s"]*1000 for r in period),
                                http_ms=fmean(r["http_ms"] for r in period)))
            lo = data["start_ns"]+left*10**9
            hi = lo+5*10**9
            for lane in (0,1):
                group = [r for r in period if r["lane"]==lane]
                def cut(series):
                    return series[bisect_left(series,(lo,)):bisect_left(series,(hi,))]
                samples, batches = cut(gpu[devices[lane]]), cut(steps[lane])
                if len(samples)<20 or len(batches)<2 or not group:
                    raise ValueError("incomplete interval")
                gaps = [(b[0]-a[0])/1e6 for a,b in zip(batches,batches[1:])]
                lanes.append(dict(**base, second=left, lane=lane, n=len(group),
                    short_pct=100*fmean(x["output"]==16 for x in group),
                    executor_ms=fmean(1000*(x["dispatch_s"]-x["submit_s"]) for x in group),
                    full_pct=100*fmean(x["outstanding"][lane]>=32 for x in group) if feedback else None,
                    excess=fmean(max(0,x["outstanding"][lane]-32) for x in group) if feedback else None,
                    gpu=fmean(x[1] for x in samples), samples=len(samples), steps=len(batches),
                    batch=fmean(x[2] for x in batches), step_ms=median(gaps),
                    step_p95_ms=percentile(gaps), longest_ms=max(gaps)))
    if not pauses:
        (out/"pauses.csv").write_text("")
    for name, records in (("pauses",pauses),("maxima",maxima),("windows",windows),("lanes",lanes),("predictions",predictions),
                          ("choices",sensitivity),("design",list(plan()))):
        if records:
            export(out/(name+".csv"),records)
    sims = []
    for i, rows in sources:
        for d in (0,3,-3,6,-6,12,-12,24,-24,48,-48):
            for endpoint in (False,True):
                sims.append(dict(source=i,delay=d,endpoint=endpoint,
                                 **replay(rows,report["calibration"],d,endpoint)))
    export(out/"replay.csv",sims)


if __name__ == "__main__":
    audit(Path(sys.argv[1]),Path(sys.argv[2]))
