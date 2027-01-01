"""Local-only Phase 3F selection and out-of-sample repeatability check."""
import gzip
import json
import os
from pathlib import Path
import re
from statistics import mean
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.request import urlopen

from examples._dynamo_aa import completion, run_pass
from examples._feedback import Router, replay_limit
from examples._sustained_ab import pilot
from examples._transport import Pool
from examples.dynamo_live54 import timed_send
from examples.phase3b import export
from examples.phase3e import frozen, plan, validate

LOADS = (70,80,90,95)
SEEDS = (554,654,754,854)
URL = "http://127.0.0.1:8081"


def design(pair, selected=None):
    if pair < 2:
        for i, load in enumerate(LOADS[::1 if pair==0 else -1]):
            yield load, "ABBA" if (LOADS.index(load)+pair)%2==0 else "BAAB", (i%2)
    else:
        for i in range(2):
            flip = (i+pair)%2
            yield selected, "BAAB" if flip else "ABBA", flip


def decision(rows):
    if len(rows)!=8:
        raise ValueError("two four-pass blocks required")
    differences, repeats = [], []
    for block in (rows[:4],rows[4:]):
        order = "".join(r["policy"] for r in block)
        if order not in ("ABBA","BAAB") or len({r["digest"] for r in block})!=1:
            raise ValueError("invalid block")
        def avg(label):
            return mean(r["jct_ms"] for r in block if r["policy"]==label)
        differences.append(avg("B")-avg("A"))
        repeats.append(abs(block[1]["jct_ms"]-block[2]["jct_ms"]))
    if rows[0]["policy"]==rows[4]["policy"]:
        raise ValueError("unbalanced blocks")
    effect, repeat = mean(differences), mean(repeats)
    return dict(first_ms=differences[0],second_ms=differences[1],
                first_repeat_ms=repeats[0],second_repeat_ms=repeats[1],
                contrast_ms=effect,repeat_ms=repeat,
                passed=abs(effect)<=6 and repeat<=6 and max(r["queue_ms"] for r in rows)<=2000)


def select(rows):
    results = [dict(load=p,**decision([r for r in rows if r["load"]==p])) for p in LOADS]
    return max((r["load"] for r in results if r["passed"]),default=None),results


def start(folder, pair, procs):
    env = dict(os.environ,DYN_NAMESPACE=f"phase3f{pair}")
    common = "--discovery-backend file --request-plane tcp --event-plane zmq"
    for name, args in [
        ("mocker","--model-path /model --num-workers 2 --num-gpu-blocks-override 4096 --max-model-len 4096"),
        ("frontend","--http-port 8081 --router-mode kv")]:
        with (folder/(name+".log")).open("w") as log:
            procs.append(subprocess.Popen([sys.executable,"-m","dynamo."+name,*args.split(),
                                           *common.split()],stdout=log,stderr=subprocess.STDOUT,env=env))
    for _ in range(120):
        if any(p.poll() is not None for p in procs):
            raise RuntimeError("Dynamo startup failed")
        ids = sorted(set(map(int,re.findall(r"worker (\d+) dp_rank", (folder/"mocker.log").read_text()))))
        if len(ids)==2:
            try:
                with urlopen(URL+"/v1/models",timeout=2) as response:
                    if any(m["id"]=="/model" for m in json.load(response)["data"]):
                        return ids
            except OSError:
                pass
        time.sleep(.5)
    raise RuntimeError("model unavailable")


def check(record, seed, rate, targets):
    expected = plan(seed,targets,rate)
    if any(r["target"]!=targets[r["lane"]] for r in record["rows"]):
        raise ValueError("target changed")
    stats = validate(record,expected)
    return dict(pair=record["pair"],seed=seed,load=record["load"],policy=record["policy"],
                flip=record["flip"],**stats)


def execute(root, source):
    cal, old = frozen(source)
    reference = old*100/95
    if reference!=93:
        raise ValueError("expected Phase 3E reference")
    results, probes, used = [], [], set()
    chosen = None
    for pair,seed in enumerate(SEEDS):
        if pair==2:
            chosen,screen = select(results)
            export(root/"screen.csv",screen)
            print("Selection",chosen,flush=True)
        folder = root/str(pair)
        folder.mkdir()
        procs = []
        pool = Pool(URL,64,log=folder/"connections.csv",max_idle=4)
        def send(row,t):
            return completion(URL,"/model",row,t,pool)
        try:
            targets = start(folder,pair,procs)
            if used.intersection(targets):
                raise ValueError("worker instance reused")
            used.update(targets)
            (folder/"targets.json").write_text(json.dumps(targets))
            for i in range(8):
                if send(dict(target=targets[i%2],output=(16,64)[i//2%2],prompt=f"Ready {i}"),15)["status"]!="ok":
                    raise RuntimeError("warm-up failed")
            def measure(phase):
                args = SimpleNamespace(seed=seed,inflight=32,outputs=[16,64],request_timeout=15,
                                       phase3c=True,pass_timeout=65,sample_interval=2,output=folder/"report.json")
                report = {}
                def idle():
                    return [dict(num_requests_running=0,num_requests_waiting=0)]*2
                try:
                    closed = pilot(args,targets,send,[],repetitions=1)
                    rate = replay_limit(args,targets,send,idle,closed,report,phase)
                    return dict(pair=pair,phase=phase,closed=closed,rate=rate,
                                p95=max(report["paced"][phase]["p95_ms"]),passed=True)
                except RuntimeError as error:
                    if "p95 budget" not in str(error):
                        raise
                    print("Failed capacity guard",error,flush=True)
                    return dict(pair=pair,phase=phase,closed=None,rate=None,p95=None,passed=False)
            if pair>=2:
                probes.append(measure("pre"))
            for load,order,flip in design(pair,chosen or 70):
                mapped = targets[::-1] if flip else targets
                rate = reference*load/100
                for label in order:
                    time.sleep(6)
                    record = dict(pair=pair,seed=seed,load=load,policy=label,flip=flip,simulated=True)
                    router = Router(mapped,cal,label=="B",32,0)
                    run_pass(plan(seed,mapped,rate),lambda r,t:timed_send(send,r,t,0),
                             inflight=32,request_timeout=15,pass_timeout=65,sample=lambda:[],
                             sample_interval=2,record=record,router=router)
                    with gzip.open(folder/f"pass-{len(results)+1:02}.json.gz","wt") as f:
                        json.dump(record,f)
                    stats = check(record,seed,rate,mapped)
                    results.append(stats)
                    export(root/"passes.csv",results)
                    print(len(results),seed,load,label,flip,round(stats["jct_ms"],3),
                          round(stats["queue_ms"],3),flush=True)
            if pair>=2:
                probes.append(measure("post"))
                export(root/"capacity.csv",probes)
                print("Confirmation",pair,decision(results[-8:]),flush=True)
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
