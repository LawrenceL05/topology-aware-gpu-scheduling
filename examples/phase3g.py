"""Phase 3G. Local Dynamo warm-up screening and separate confirmation."""
import gzip
import json
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

from examples._dynamo_aa import completion, run_pass
from examples._feedback import Router, replay_limit
from examples._sustained_ab import pilot
from examples._transport import Pool
from examples.dynamo_live54 import timed_send
from examples.phase3b import export
from examples.phase3e import frozen, plan
from examples.phase3f import URL, check, decision, design, start

ORDER = (15,30,60,60,30,15)
SEEDS = (1054,1154,1254,1354)


def compare(pair, seed, warm, pre, post):
    closed = 100*(post["closed"]/pre["closed"]-1)
    paced = 100*(post["paced"]/pre["paced"]-1)
    worst = max(abs(closed),abs(paced))
    peak = max(pre["p95"],post["p95"])
    return dict(pair=pair,seed=seed,warm=warm,closed_before=pre["closed"],closed_after=post["closed"],
                paced_before=pre["paced"],paced_after=post["paced"],closed_pct=closed,
                paced_pct=paced,worst_pct=worst,peak_ms=peak,
                capacity_ok=worst<=10+1e-10 and peak<=1200)


def select(screen):
    if tuple(r["warm"] for r in screen)!=ORDER:
        raise ValueError("incomplete or reordered screen")
    ranks = []
    for warm in (15,30,60):
        runs = [r for r in screen if r["warm"]==warm]
        ranks.append((not all(r["capacity_ok"] for r in runs),max(r["worst_pct"] for r in runs),warm))
    failed,_,winner = min(ranks)
    return winner,not failed


def probe(folder, seed, warm, targets, send, phase):
    args = SimpleNamespace(seed=seed,inflight=32,outputs=[16,64],request_timeout=15,
                           phase3c=True,pass_timeout=65,sample_interval=2,output=folder/"report.json",
                           capacity_warmup=warm,probe_log={})
    def idle():
        return [dict(num_requests_running=0,num_requests_waiting=0)]*2
    detail = args.probe_log
    try:
        closed = pilot(args,targets,send,[],repetitions=1)
    except RuntimeError as exc:
        if "p95 budget" not in str(exc) or not all(detail["closed_p95"]):
            raise
        closed = 2*min(detail["closed_rates"])
    report = {}
    try:
        replay_limit(args,targets,send,idle,closed,report,phase)
    except RuntimeError as exc:
        if "p95 budget" not in str(exc):
            raise
    sample = report["paced"][phase]
    detail.update(warm=warm,phase=phase,closed=closed, paced=min(closed,2*min(sample["rates"])),
                  paced_rates=sample["rates"],paced_p95=sample["p95_ms"],
                  p95=max(detail["closed_p95"]+sample["p95_ms"]))
    (folder/(phase+".json")).write_text(json.dumps(detail))
    return detail


def confirm(folder, pair, seed, targets, cal, rate, send):
    results = []
    for _,order,flip in design(pair,70):
        mapped = targets[::-1] if flip else targets
        for label in order:
            time.sleep(6)
            entry = dict(pair=pair,seed=seed,load=70,policy=label,flip=flip,simulated=True)
            router = Router(mapped,cal,label=="B",32,0)
            run_pass(plan(seed,mapped,rate),lambda r,t:timed_send(send,r,t,0),
                     inflight=32,request_timeout=15,pass_timeout=65,sample=lambda:[],
                     sample_interval=2,record=entry,router=router)
            with gzip.open(folder/f"pass-{len(results)+1}.json.gz","wt") as f:
                json.dump(entry,f)
            row = check(entry,seed,rate,mapped)
            results.append(row)
            print("Pass",pair,len(results),label,round(row["jct_ms"],3),flush=True)
    return decision(results)


def execute(root,source):
    cal, old = frozen(source)
    rate = old*70/95
    if abs(rate-65.1)>1e-8:
        raise ValueError("unexpected baseline")
    screen, confirmations, seen = [], [], set()
    for pair in range(8):
        if pair<6:
            warm,seed = ORDER[pair], SEEDS[pair//3]
        else:
            warm,eligible = select(screen)
            print("Selected",warm,eligible,flush=True)
            seed = SEEDS[pair-4]
        folder = root/str(pair)
        folder.mkdir()
        pool = Pool(URL,64,log=folder/"connections.csv",max_idle=4)
        procs = []
        def send(row,t):
            return completion(URL,"/model",row,t,pool)
        try:
            targets = start(folder,pair,procs)
            if seen.intersection(targets):
                raise ValueError("worker reused")
            seen.update(targets)
            (folder/"targets.json").write_text(json.dumps(targets))
            for i in range(8):
                if send(dict(target=targets[i%2],output=(16,64)[i//2%2],prompt=f"Ready {i}"),15)["status"]!="ok":
                    raise RuntimeError("warm-up failed")
            print("Probe",pair,seed,warm,flush=True)
            pre = probe(folder,seed,warm,targets,send,"pre")
            if pair>=6:
                stats = confirm(folder,pair,seed,targets,cal,rate,send)
            time.sleep(6)
            post = probe(folder,seed,warm,targets,send,"post")
            result = compare(pair,seed,warm,pre,post)
            if pair<6:
                screen.append(result)
                export(root/"screen.csv",screen)
            else:
                result.update(stats)
                confirmations.append(result)
                export(root/"confirmation.csv",confirmations)
            print("Result",pair,result,flush=True)
        finally:
            pool.close()
            for p in reversed(procs):
                p.terminate()
                try:
                    p.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()


if __name__=="__main__":
    execute(Path(sys.argv[1]),Path(sys.argv[2]))
