"""CPU controls on the two mock workers. Never submits a cluster job."""
import gzip
import json
from pathlib import Path
from statistics import mean
import sys
import time

from examples._dynamo_aa import completion, fingerprint, percentile, run_pass
from examples._feedback import Router
from examples._transport import Pool
from examples.dynamo_policy_compare import inputs
from examples.dynamo_live54 import timed_send
from examples.phase3b import export


def design():
    for flip in (0,1,1,0):
        yield "fixed", flip, None
    for length in (16,64,64,16):
        yield "shape", length, None
    for alpha in (.1,0,.025,.3,.3,.025,0,.1):
        yield "feedback", 0, alpha


def trace(rows, targets, mode, value):
    selected = rows if mode=="fixed" else rows[:1824]
    stride = value//16 if mode=="equal" else 1
    selected = selected[::stride]
    result = []
    for i,r in enumerate(selected):
        lane = r["lane"] ^ value if mode=="fixed" else i%2
        result.append(dict(index=i, offset_s=r["offset_s"], prompt=r["prompt"],
                           output=value if mode in ("shape","equal") else r["output"],
                           scored=r["scored"] if mode=="fixed" else r["offset_s"]>=5,
                           lane=lane, target=targets[lane]))
    return result


def summarize(entry):
    rows = entry["rows"]
    if any(r["status"]!="ok" or not r["worker_matched"] for r in rows):
        raise ValueError("incomplete control")
    scored = [r for r in rows if r["scored"]]
    short = [r for r in scored if r["output"]==16]
    return dict(n=len(rows),scored=len(scored),
                jct_ms=1000*mean(r["jct_s"] for r in scored),
                p95_ms=1000*percentile([r["jct_s"] for r in scored]),
                queue_ms=1000*mean(r["client_queue_s"] for r in scored),
                http_ms=mean(r["http_ms"] for r in scored),
                worker0_pct=100*mean(r["lane"]==0 for r in scored),
                short0_pct=100*mean(r["lane"]==0 for r in short) if short else None,
                tokens0_pct=100*sum(r["output"] for r in scored if r["lane"]==0)/sum(r["output"] for r in scored),
                finish_s=entry["duration_s"])


def controls(source, out, targets, equal=False):
    out.mkdir()
    report = json.loads((source/"report.json").read_text())
    with gzip.open(source/"pass-001.json.gz") as f:
        original = json.load(f)
    rows = original["rows"]
    if (not report["simulated"] or len(set(targets)) != 2 or len(rows)!=4104 or
            fingerprint(inputs(rows)) != original["workload_sha256"] or original["delay"]):
        raise ValueError("expected successful local Phase 3C paired trace")
    cal = report["calibration"]
    if any(cal["endpoint_ms"]):
        raise ValueError("expected zero endpoint cost")
    url = "http://127.0.0.1:8081"
    pool = Pool(url,64,log=out/"connections.csv",max_idle=4)
    def send(row, timeout):
        return completion(url,"/model",row,timeout,pool)
    results = []
    try:
        cells = [("equal",n,None) for n in (64,16,16,64)] if equal else design()
        for i,(mode,value,alpha) in enumerate(cells,1):
            plan = trace(rows,targets,mode,value)
            router = Router(targets,cal,False,32,alpha) if alpha is not None else None
            time.sleep(6)
            entry = dict(number=i,mode=mode,value=value,alpha=alpha,simulated=True)
            run_pass(plan,lambda row,t: timed_send(send,row,t,0),inflight=32,request_timeout=15,
                     pass_timeout=65, sample=lambda: [], sample_interval=2,record=entry,router=router)
            with gzip.open(out/f"control-{i:02}.json.gz","wt") as f:
                json.dump(entry,f)
            if fingerprint(inputs(entry["rows"]))!=fingerprint(inputs(plan)) or any(entry.get("outstanding",[])):
                raise RuntimeError("invalid workload or incomplete drain")
            if router is None and any(r["lane"]!=p["lane"] for r,p in zip(entry["rows"],plan)):
                raise RuntimeError("assignment changed")
            stats = summarize(entry)
            results.append(dict(number=i,mode=mode,value=value,alpha=alpha,**stats))
            export(out/"controls.csv",results)
            print(i, mode, value, alpha, round(stats["jct_ms"],2), flush=True)
    finally:
        pool.close()


def audit(root, out):
    """Recompute aggregates independently of the live control summary."""
    aggregate = []
    for folder, cells in (("controls", list(design())),
                          ("equal", [("equal",n,None) for n in (64,16,16,64)])):
        for i,(mode,value,alpha) in enumerate(cells,1):
            with gzip.open(root/folder/f"control-{i:02}.json.gz") as f:
                entry = json.load(f)
            if (entry["mode"],entry["value"],entry["alpha"]) != (mode,value,alpha):
                raise ValueError("unexpected control order")
            rows = entry["rows"]
            if not aggregate:
                reference = rows
                targets = [next(r["target"] for r in rows if r["lane"]==lane) for lane in (0,1)]
            expected = trace(reference,targets,mode,value)
            if inputs(rows)!=inputs(expected) or any(
                row["scored"]!=planned["scored"] or row["target"]!=targets[row["lane"]]
                or (mode!="feedback" and row["lane"]!=planned["lane"])
                or (mode=="feedback" and not row["lane"]==row["compute_choice"]==row["endpoint_choice"])
                for row,planned in zip(rows,expected)
            ):
                raise ValueError("control mismatch")
            aggregate.append(dict(number=len(aggregate)+1,mode=mode,value=value,alpha=alpha,**summarize(entry)))
    out.mkdir(exist_ok=True,parents=True)
    export(out/"controls.csv",aggregate)


if __name__=="__main__":
    if sys.argv[1]=="--audit":
        audit(Path(sys.argv[2]),Path(sys.argv[3]))
        sys.exit(0)
    controls(Path(sys.argv[1]),Path(sys.argv[2]),list(map(int,sys.argv[3:5])), sys.argv[5:]==["--equal"])
