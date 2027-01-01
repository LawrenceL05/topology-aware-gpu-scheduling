"""Validate the zero-delay ABBA/BAAB trial and join worker timelines locally."""
from bisect import bisect_left
import csv
import gzip
import json
from pathlib import Path
from statistics import mean, median
import sys

from examples._feedback import gpu_window, zero_schedule
from examples._dynamo_aa import fingerprint, percentile
from examples.dynamo_policy_compare import inputs
from examples.phase3b import export


def contrasts(values):
    if len(values) != 8:
        raise ValueError("eight means required")
    diffs = [mean(values[i+j] for j in (1,2))-mean(values[i+j] for j in (0,3))
             for i in (0,4)]
    repeats = [abs(values[i+1]-values[i]) for i in (1,5)]
    return dict(abba_ms=diffs[0], baab_ms=-diffs[1], endpoint_minus_compute_ms=(diffs[0]-diffs[1])/2,
                adjacent_b_ms=repeats[0], adjacent_a_ms=repeats[1], mean_repeat_ms=mean(repeats))


def scheduler(path):
    adds, steps, first = [], [], []
    pending = {}
    with path.open() as f:
        for row in csv.reader(f):
            kind, start, end = row[:3]
            start, end = int(start), int(end)
            if kind == "A":
                adds.append(start)
                pending[row[3]] = start
            elif kind == "S":
                work = row[5].split()
                steps.append((start, end, int(row[3]), int(row[4]), len(work)))
                for pair in work:
                    key = pair.split(":")[0]
                    if key in pending:
                        t = pending.pop(key)
                        first.append((t,(end-t)/1e6))
            else:
                raise ValueError("unexpected scheduler event")
    return sorted(adds), sorted(steps), sorted(first)


def check_drain(samples):
    if len(samples) != 2 or any(len(s) != 2 or any(
            r["num_requests_running"] or r["num_requests_waiting"] for r in s) for s in samples):
        raise ValueError("incomplete drain")


def audit(root, out):
    report = json.loads((root/"report.json").read_text())
    if (report["status"] != "completed" or report["gpu_errors"] or report.get("stop_reason")
            or (root/"exit-code").read_text().strip() != "0" or not report["settings"]["phase3c"]):
        raise ValueError("invalid diagnostic")
    import re
    probes = [json.loads(v) for v in re.findall(r"Capacity p95 ms (\[[^\n]+\])", (root/"run.log").read_text())]
    if len(probes) != 2 or any(len(p) != 2 or not all(0 < v <= 1200 for v in p) for p in probes):
        raise ValueError("capacity latency evidence missing or invalid")
    for drain in (report["final_drain"], report["post_drain"]):
        check_drain(drain)
    load = report["settings"].get("diagnostic_load",95)
    expected = next(zero_schedule(load))[2]
    if [m["policy"] for m in report["runs"]] != expected:
        raise ValueError("wrong order")
    devices = {r["rank"]: int(r["gpu_ids"][0]) for r in report["reservation"]["replicas"]}
    batches = [[],[]]
    clocks = [[],[]]
    engine = []
    for lane in (0,1):
        path, = root.glob(f"aa54-sched-{18301+lane}-*.csv")
        engine.append(scheduler(path))
    with (root/"aa54-batches.csv").open() as f:
        for start,end,_,device,port,size,tokens in csv.reader(f):
            lane = int(port)-18301
            if int(device) != devices[lane]:
                raise ValueError("wrong GPU mapping")
            batches[lane].append((int(start),int(end),int(size),int(tokens)))
    for seq in batches:
        seq.sort()
    from datetime import datetime, timezone
    with (root/"whole.csv").open() as f:
        for timestamp,busy,mem,index,sm,vram in csv.reader(f):
            t = datetime.strptime(timestamp,"%Y/%m/%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
            clocks[int(index)].append((int(t.timestamp()*1e9),int(busy),int(sm)))
    trace = None
    stats, details, gaps = [], [], []
    for i, meta in enumerate(report["runs"],1):
        with gzip.open(root/meta["file"]) as f:
            e = json.load(f)
        check_drain(e["drain"])
        if not e["metrics"] or e["pct"] != load or e["block"] != 0:
            raise ValueError("missing probes or unexpected condition")
        rows = e["rows"]
        digest = fingerprint(inputs(rows))
        trace = trace or digest
        if (digest != trace or digest != e["workload_sha256"] or e["delay"] or e["policy"] != expected[i-1]
                or any(r["status"]!="ok" for r in rows+e["metrics"]) or any(e["outstanding"])
                or any(not r["worker_matched"] or r["output"]!=r["usage"]["completion_tokens"]
                       or r["lane"]!=r["compute_choice"] or r["lane"]!=r["endpoint_choice"]
                       or r["endpoint_ms"]!=[0,0] or r["http_return_ns"] < r["http_start_ns"]
                       for r in rows)):
            raise ValueError(f"trace or request mismatch {i}")
        start = e["start_ns"]
        busy = gpu_window(root/"gpu.csv", start)
        scored = [r for r in rows if r["scored"]]
        before, after = e["cpu_before"], e["cpu_after"]
        def delta(key):
            if key in before and key in after:
                return after[key]-before[key]
        stats.append(dict(run=i, policy=e["policy"], n=len(rows), scored=len(scored),
                          mean_ms=1000*mean(r["jct_s"] for r in scored),
                          p95_ms=1000*percentile([r["jct_s"] for r in scored]),
                          admission_ms=1000*mean(r["client_queue_s"] for r in scored),
                          http_ms=mean(r["http_ms"] for r in scored),
                          lane0_pct=100*mean(r["lane"]==0 for r in scored),
                          completed_rps=sum(15 <= r["finish_s"] < 45 for r in rows)/30,
                          cpu_cores=(delta("usage_usec")/1e6/e["duration_s"] if delta("usage_usec") is not None else None),
                          throttled_usec=delta("throttled_usec"),
                          gpu0=busy[0],gpu1=busy[1]))
        for lane in (0,1):
            adds, steps, first = engine[lane]
            def cut(seq,a=15,b=45):
                return seq[bisect_left(seq,(start+a*10**9,)):bisect_left(seq,(start+b*10**9,))]
            work = cut(batches[lane])
            sched = cut(steps)
            delays = [r[1] for r in cut(first)]
            freq = cut(clocks[devices[lane]])
            if len(delays) != bisect_left(adds,start+45*10**9)-bisect_left(adds,start+15*10**9):
                raise ValueError("unmatched scheduler admission")
            if not delays or not work or not sched or len(freq) < 25:
                raise ValueError("missing worker coverage")
            allwork = [v for v in cut(batches[lane],0) if v[3]]
            intervals = [(b[0]-a[0])/1e6 for a,b in zip(allwork,allwork[1:])]
            details.append(dict(run=i,lane=lane,steps=len(work),empty=sum(not r[3] for r in work),
                                scheduler_steps=len(sched),idle_steps=sum(not r[4] for r in sched),
                                mean_size=mean(r[2] for r in work if r[3]),
                                scheduled_tokens=sum(r[3] for r in work),
                                first_count=len(delays),first_schedule_ms=mean(delays),
                                first_p95_ms=percentile(delays), peak_waiting=max(r[3] for r in sched),
                                sm_mhz=mean(x[2] for x in freq), median_ms=median(intervals),
                                longest_ms=max(intervals)))
            for a,b in zip(allwork,allwork[1:]):
                u,v = a[0],b[0]
                if v-u <= 150e6:
                    continue
                s = steps[bisect_left(steps,(u,)):bisect_left(steps,(v,))]
                own = [r for r in rows if r["lane"]==lane]
                gaps.append(dict(run=i,lane=lane,start_s=(u-start)/1e9,ms=(v-u)/1e6,
                                 preceding_call_ms=(a[1]-u)/1e6, preceding_size=a[2],
                                 http_starts=sum(u<=r["http_start_ns"]<v for r in own),
                                 http_returns=sum(u<=r["http_return_ns"]<v for r in own),
                                 scheduler_adds=bisect_left(adds,v)-bisect_left(adds,u),
                                 scheduler_steps=len(s),nonempty=sum(bool(r[4]) for r in s),
                                 worker_empty=bisect_left(batches[lane],(v,))-bisect_left(batches[lane],(u,))-1))
    out.mkdir(parents=True,exist_ok=True)
    export(out/"passes.csv",stats)
    export(out/"workers.csv",details)
    if gaps:
        export(out/"gaps.csv",gaps)
    else:
        (out/"gaps.csv").unlink(missing_ok=True)
    result = contrasts([x["mean_ms"] for x in stats])
    result.update(diagnostic_load=load, pre_p95_max_ms=max(probes[0]), post_p95_max_ms=max(probes[1]), trace=trace, pre=report["block_rates"][0],post=report["post_capacity"],
                  container_busy=mean(x[1] for series in clocks for x in series))
    result["drift_pct"] = 100*(result["post"]/result["pre"]-1)
    if report["settings"].get("paced_check"):
        for phase in ("pre","post"):
            probe = report["paced"][phase]
            if len(probe["rates"]) != 2 or len(probe["p95_ms"]) != 2 or not all(
                    0 < v <= 1200 for v in probe["p95_ms"]):
                raise ValueError("invalid paced capacity evidence")
            if result[phase] != min(probe["closed"],2*min(probe["rates"])):
                raise ValueError("paced rate mismatch")
            result[phase+"_closed"] = probe["closed"]
        result["closed_drift_pct"] = 100*(result["post_closed"]/result["pre_closed"]-1)
    result["pass"] = (abs(result["drift_pct"])<=10 and abs(result.get("closed_drift_pct",0))<=10
                      and abs(result["endpoint_minus_compute_ms"])<=6
                      and max(r["admission_ms"] for r in stats)<=2000
                      and result["mean_repeat_ms"]<=6 and min(min(r["gpu0"],r["gpu1"]) for r in stats)>=60)
    export(out/"decision.csv",[result])
    print(result)


def stops(root, out):
    """Report incomplete allocations separately. Never compute policy contrasts here."""
    from datetime import datetime
    attempts, lanes = [], []
    for i, folder in enumerate(("stopped", "stopped2"), 1):
        run = root/folder
        report = json.loads((run/"report.json").read_text())
        timing = json.loads((run/"timing.json").read_text())
        if report["status"] != "failed" or report["runs"] or timing["exitCode"] != 1:
            raise ValueError("expected a pre-pass stop")
        with (run/"whole.csv").open() as f:
            activity = [int(row[1]) for row in csv.reader(f)]
        with (run/"aa54-batches.csv").open() as f:
            batches = [list(map(int,row)) for row in csv.reader(f)]
        elapsed = (datetime.fromisoformat(timing["finishedAt"].replace("Z","+00:00")) -
                   datetime.fromisoformat(timing["startedAt"].replace("Z","+00:00"))).total_seconds()
        attempts.append(dict(attempt=i, error=report["error"].split(":")[0], passes=0,
                             container_s=elapsed, container_gpu_h=elapsed*2/3600,
                             mean_busy_pct=mean(activity), samples=len(activity)))
        for lane in (0,1):
            port = 18301+lane
            path, = run.glob(f"aa54-sched-{port}-*.csv")
            adds, steps, first = scheduler(path)
            work = sorted(r for r in batches if r[4]==port and r[0]>=adds[0] and r[6])
            gaps = [(a[0], b[0]) for a,b in zip(work,work[1:]) if b[0]-a[0]>150e6]
            long_starts = {a for a,b in gaps}
            lanes.append(dict(attempt=i,lane=lane,adds=len(adds),first=len(first),
                              first_p95_ms=percentile([v for t,v in first]),
                              scheduled_steps=len(steps),peak_waiting=max(r[3] for r in steps),
                              worker_steps=len(work),long_intervals=len(gaps),
                              with_admission=sum(bisect_left(adds,a)<bisect_left(adds,b) for a,b in gaps),
                              first_add_after_100=sum(a+100e6 < adds[k] < b for a,b in gaps
                                                      if (k := bisect_left(adds,a)) < len(adds)),
                              preceding_call_over_150=sum(r[1]-r[0]>150e6 for r in work[:-1]
                                                          if r[0] in long_starts)))
    out.mkdir(parents=True,exist_ok=True)
    export(out/"attempts.csv", attempts)
    export(out/"startup-workers.csv", lanes)


if __name__ == "__main__":
    (stops if sys.argv[3:] == ["--stops"] else audit)(Path(sys.argv[1]),Path(sys.argv[2]))
