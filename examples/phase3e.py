"""Phase 3E paired CPU replay using a frozen alpha-zero diagnostic calibration."""
import gzip
import json
from pathlib import Path
from statistics import mean
import sys
import time
from types import SimpleNamespace

from examples._dynamo_aa import completion, fingerprint, run_pass
from examples._feedback import Router, zero_schedule
from examples._sustained_ab import workload
from examples._transport import Pool
from examples.dynamo_live54 import timed_send
from examples.dynamo_policy_compare import inputs
from examples.phase3b import export
from examples.phase3d import summarize

SEEDS = (154, 254, 354, 454)


def design():
    for i, seed in enumerate(SEEDS):
        for position, letter in enumerate("ABBA" if i%2==0 else "BAAB",1):
            yield seed, position, 0.0 if letter=="A" else .025


def frozen(source):
    report = json.loads((source/"report.json").read_text())
    if (not report["simulated"] or report["settings"]["feedback_alpha"] != 0
            or any(report["calibration"]["endpoint_ms"])):
        raise ValueError("expected simulated alpha-zero calibration")
    return report["calibration"], report["block_rates"][0]*95/100


def plan(seed, targets, rate):
    return workload(SimpleNamespace(seed=seed,outputs=[16,64]),targets,0,rate)


def validate(entry, expected):
    rows = entry["rows"]
    if (inputs(rows)!=inputs(expected) or any(entry["outstanding"]) or
            any(r["scored"]!=p["scored"] or r["lane"]!=r["compute_choice"] or
                r["lane"]!=r["endpoint_choice"] or any(r["endpoint_ms"]) or
                r["usage"]["completion_tokens"]!=r["output"] for r,p in zip(rows,expected))):
        raise ValueError("trace, output, drain or choice mismatch")
    stats = summarize(entry)
    scored = [r for r in rows if r["scored"]]
    by_length = []
    for n in (16,64):
        group = [r for r in scored if r["output"]==n]
        by_length.append(mean(r["lane"]==0 for r in group))
        stats[f"jct{n}_ms"] = mean(r["jct_s"]*1000 for r in group)
    # Request count and requested token shares can differ even on a balanced trace.
    def skew(group, lane):
        return 100*abs(sum(r["output"] for r in group if lane(r)==0) /
                       sum(r["output"] for r in group)-.5)
    bins = [[r for r in scored if left<=r["offset_s"]<left+5] for left in range(15,45,5)]
    stats.update(request_skew_pp=abs(stats["worker0_pct"]-50),
                 rr_skew_pp=skew(scored,lambda r:r["index"]%2),
                 window_skew_pp=mean(skew(g,lambda r:r["lane"]) for g in bins),
                 rr_window_skew_pp=mean(skew(g,lambda r:r["index"]%2) for g in bins),
                 token_skew_pp=abs(stats["tokens0_pct"]-50),
                 specialization_pp=100*abs(by_length[0]-by_length[1]),
                 digest=fingerprint(inputs(rows)))
    return stats


def run(source, out, targets):
    cal, rate = frozen(source)
    out.mkdir()
    origin = "http://127.0.0.1:8081"
    pool = Pool(origin,64,log=out/"connections.csv",max_idle=4)
    def send(row, timeout):
        return completion(origin,"/model",row,timeout,pool)
    try:
        for i,(seed,pos,alpha) in enumerate(design(),1):
            router = Router(targets,cal,False,32,alpha)
            base = plan(seed,targets,rate)
            entry = dict(seed=seed,position=pos,alpha=alpha,simulated=True)
            time.sleep(6)
            run_pass([r.copy() for r in base],lambda row,t: timed_send(send,row,t,0),
                     inflight=32,request_timeout=15,pass_timeout=65,sample=lambda:[],
                     sample_interval=2,record=entry,router=router)
            with gzip.open(out/f"pair-{i:02}.json.gz","wt") as f:
                json.dump(entry,f)
            stats = validate(entry,base)
            print(i,seed,alpha,round(stats["jct_ms"],3),round(stats["queue_ms"],3),flush=True)
    finally:
        pool.close()


def audit(root,out):
    _,rate = frozen(root/"primary")
    out.mkdir(exist_ok=True,parents=True)
    passes, pairs = [], []
    for i,(seed,pos,alpha) in enumerate(design(),1):
        with gzip.open(root/"paired"/f"pair-{i:02}.json.gz") as f:
            entry = json.load(f)
        if (entry["seed"],entry["position"],entry["alpha"])!=(seed,pos,alpha):
            raise ValueError("unexpected order")
        passes.append(dict(seed=seed,position=pos,alpha=alpha,
                           **validate(entry,plan(seed,[0,1],rate))))
    for seed in SEEDS:
        group = [p for p in passes if p["seed"]==seed]
        a,b = [[p for p in group if p["alpha"]==x] for x in (0,.025)]
        data = dict(seed=seed)
        for name, rows in (("zero",a),("smooth",b)):
            data[name+"_repeat_ms"] = abs(rows[0]["jct_ms"]-rows[1]["jct_ms"])
            for k in ("jct_ms","queue_ms","http_ms","token_skew_pp","specialization_pp"):
                data[name+"_"+k] = mean(r[k] for r in rows)
        data["smooth_minus_zero_ms"] = data["smooth_jct_ms"]-data["zero_jct_ms"]
        pairs.append(data)
    primary = []
    for i,policy in enumerate(next(zero_schedule())[2],1):
        with gzip.open(root/"primary"/f"pass-{i:03}.json.gz") as f:
            entry = json.load(f)
        if entry["policy"]!=policy:
            raise ValueError("primary order mismatch")
        primary.append(dict(number=i,policy=policy,**validate(entry,plan(54,[0,1],rate))))
    export(out/"primary.csv",primary)
    export(out/"paired.csv",passes)
    export(out/"seeds.csv",pairs)


if __name__=="__main__":
    if sys.argv[1]=="--audit":
        audit(Path(sys.argv[2]),Path(sys.argv[3]))
    else:
        run(Path(sys.argv[1]),Path(sys.argv[2]),list(map(int,sys.argv[3:5])))
