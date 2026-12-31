"""Offline analysis of one completed sustained allocation, with blocks as units."""
from bisect import bisect_left
from collections import defaultdict
import csv
import gzip
import itertools
import json
import math
from pathlib import Path
from statistics import mean, median
import sys

from examples._dynamo_aa import fingerprint
from examples._sustained_ab import CELLS, schedule
from examples.dynamo_policy_compare import inputs, POLICIES


def write(path, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def effects(values):
    """Exploratory block sign-flip reference, conditional on exchangeable signs."""
    avg = mean(values)
    signs = itertools.product((-1, 1), repeat=len(values))
    tail = sum(abs(sum(s*v for s,v in zip(sign,values))) >= abs(sum(values))-1e-8
               for sign in signs)
    leave = [(sum(values)-x)/(len(values)-1) for x in values]
    return dict(gain=avg, median=median(values), wins=sum(x>0 for x in values),
                loo_min=min(leave), loo_max=max(leave), signflip=tail/2**len(values))


def analyze(root):
    d = json.loads((root/"report.json").read_text())
    assert d["status"] == "completed" and d["shutdown"]["state"] == "closed"
    assert not d["gpu_errors"] and not d.get("cleanup_error")
    assert (root/"exit-code").read_text().strip() == "0"
    assert fingerprint(d["calibration"]) == d["calibration_sha256"]
    assert len(d["runs"]) == 162 and len(set(d["targets"])) == 2
    assert sorted(r["gpu_ids"][0] for r in d["reservation"]["replicas"]) == [0,1]
    assert len({r["node_id"] for r in d["reservation"]["replicas"]}) == 1
    gpu = list(csv.DictReader((root/"gpu.csv").open()))
    assert len({g["uuid"] for g in gpu}) == 2
    batches = sorted((int(x[0]),int(x[5])) for x in csv.reader((root/"aa54-batches.csv").open()))
    metrics = []
    grouped = defaultdict(dict)
    hashes = defaultdict(set)
    routes = {}
    expected = [(b,*cell,p) for b,cell,order in schedule(d["settings"]["seed"]) for p in order]
    for expected_key,run in zip(expected,d["runs"]):
        with gzip.open(root/run["file"]) as f:
            p = json.load(f)
        block,pct,a,b,name = expected_key
        assert (p["block"],p["pct"],*p["delay"],p["policy"]) == expected_key
        rows = p["rows"]
        assert fingerprint(inputs(rows)) == p["workload_sha256"]
        hashes[block,pct].add(p["workload_sha256"])
        assert all(r["status"]=="ok" and r["worker_matched"] and
                   r["target"]==int(r["observed"])==d["targets"][r["lane"]] and
                   r["usage"]["completion_tokens"]==r["output"] and
                   r["endpoint_ms"]==[a,b] and r["scored"]==(15<=r["offset_s"]<45)
                   for r in rows)
        scored = [r for r in rows if r["scored"]]
        n = len(scored)
        assert n == run["n"] and 2*sum(r["output"]==16 for r in scored)==n
        def ms(key, rr=scored):
            return mean(r[key] for r in rr)*(1000 if key.endswith("_s") else 1)
        start,end = [p["start_ns"]+i*10**9 for i in (15,45)]
        steps = batches[bisect_left(batches,(start,)):bisect_left(batches,(end,))]
        samples = [float(g["gpu_pct"]) for g in gpu if start<=int(g["ns"])<end]
        assert steps and samples
        q = n//4
        result = dict(pct=pct, delay0=a, delay1=b, block=block, policy=name, n=n,
            offered=n/30, completed_rps=sum(15<=r["finish_s"]<45 for r in rows)/30,
            mean_ms=ms("jct_s"), p95_ms=1000*sorted(r["jct_s"] for r in scored)[math.ceil(.95*n)-1],
            admission_ms=ms("client_queue_s"), http_ms=ms("http_ms"), added_ms=ms("added_ms"),
            queue_growth_ms=ms("client_queue_s",scored[-q:])-ms("client_queue_s",scored[:q]),
            virtual_ms=mean(r["queue_est_ms"][r["lane"]] for r in scored),
            gpu_pct=mean(samples), batch=mean(x[1] for x in steps),
            lane0_pct=100*mean(r["lane"]==0 for r in scored),
            probes_failed=run["full_pass"]["metric_sample_failures"])
        assert abs(result["mean_ms"]-run["mean_ms"]) < 1e-5
        metrics.append(result)
        grouped[pct,a,b,block][name] = result
        routes[expected_key] = bytes(r["lane"] for r in scored)
    assert all(len(v)==1 for v in hashes.values())
    pairs,summary,means = [],[],[]
    for pct,a,b in CELLS:
        rows = []
        for block in range(6):
            group = grouped[pct,a,b,block]
            rr,c,e = [group[k] for k in POLICIES]
            x,y = [routes[block,pct,a,b,k] for k in ("compute","endpoint")]
            if a==b:
                assert x==y
            row = dict(pct=pct, delay0=a, delay1=b, block=block,
                gain=c["mean_ms"]-e["mean_ms"], vs_rr=rr["mean_ms"]-e["mean_ms"],
                changed_pct=100*mean(i!=j for i,j in zip(x,y)),
                **{key:c[key]-e[key] for key in ("admission_ms","http_ms","added_ms","p95_ms")})
            pairs.append(row)
            rows.append(row)
        for name in POLICIES:
            passes=[grouped[pct,a,b,k][name] for k in range(6)]
            means.append(dict(pct=pct,delay0=a,delay1=b,policy=name,
                **{k:mean(p[k] for p in passes) for k in list(passes[0])[5:]}))
        summary.append(dict(pct=pct,delay0=a,delay1=b,
            **{p["policy"]:p["mean_ms"] for p in means[-3:]},
            **effects([r["gain"] for r in rows]),
            **{key:mean(r[key] for r in rows) for key in list(rows[0])[5:]}))
    for key, data in (("passes",metrics),("pairs",pairs),("policies",means),("effects",summary)):
        write(root/(key+".csv"),data)
    print("Capacity",d["capacity"],"scored",sum(r["n"] for r in metrics))
    print((root/"effects.csv").read_text())


if __name__ == "__main__":
    analyze(Path(sys.argv[1]))
