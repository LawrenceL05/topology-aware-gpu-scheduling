"""Independently recompute Phase 3G decisions and latency statistics."""
import csv
import gzip
import json
from pathlib import Path
from statistics import mean
import sys

from examples._dynamo_aa import percentile
from examples.phase3b import export
from examples.phase3f import check, decision, design
from examples.phase3g import ORDER, SEEDS, compare, select


def probe(folder, phase, warm):
    data = json.loads((folder/(phase+".json")).read_text())
    if data["warm"]!=warm or data["phase"]!=phase:
        raise ValueError("wrong capacity window")
    with gzip.open(folder/f"paced-{phase}.json.gz") as f:
        rows = json.load(f)["rows"]
    if any(r["status"]!="ok" or not r["worker_matched"] for r in rows):
        raise ValueError("invalid paced completion")
    groups = [[r for r in rows if r["lane"]==i and 4<=r["finish_s"]<12] for i in (0,1)]
    p95 = [percentile([1000*(r["finish_s"]-r["dispatch_s"]) for r in g]) for g in groups]
    closed = 2*min(data["closed_rates"])
    paced = min(closed,min(map(len,groups))/4)
    if (p95!=data["paced_p95"] or closed!=data["closed"] or paced!=data["paced"] or
            max(p95+data["closed_p95"])!=data["p95"]):
        raise ValueError("capacity mismatch")
    return data


def audit(root,out):
    out.mkdir(exist_ok=True,parents=True)
    screen, held, passes, seen, probes = [], [], [], set(), []
    for pair in range(8):
        folder = root/str(pair)
        targets = json.loads((folder/"targets.json").read_text())
        if len(set(targets))!=2 or seen.intersection(targets):
            raise ValueError("worker overlap")
        seen.update(targets)
        with (folder/"connections.csv").open() as f:
            if any(r["event"]=="failure" for r in csv.DictReader(f)):
                raise ValueError("transport failure")
        if pair<6:
            warm,seed = ORDER[pair],SEEDS[pair//3]
        else:
            warm,qualified = select(screen)
            seed = SEEDS[pair-4]
        pre,post = [probe(folder,phase,warm) for phase in ("pre","post")]
        for p in (pre,post):
            probes.append(dict(pair=pair,phase=p["phase"],warm=warm,closed=p["closed"],
                               paced=p["paced"],closed_p95=max(p["closed_p95"]),
                               paced_p95=max(p["paced_p95"]),ratio=p["closed"]/p["paced"]))
        stats = compare(pair,seed,warm,pre,post)
        if pair<6:
            screen.append(stats)
            continue
        block = []
        for _,order,flip in design(pair,70):
            for label in order:
                with gzip.open(folder/f"pass-{len(block)+1}.json.gz") as f:
                    entry = json.load(f)
                if (entry["pair"],entry["seed"],entry["load"],entry["policy"],entry["flip"])!=(pair,seed,70,label,flip):
                    raise ValueError("wrong pass")
                block.append(check(entry,seed,93*70/100,targets[::-1] if flip else targets))
        if len({r["digest"] for r in block})!=1:
            raise ValueError("workload changed")
        passes.extend(block)
        stats.update(decision(block))
        stats.update({k:mean(r[k] for r in block) for k in
                      ("jct_ms","queue_ms","http_ms","p95_ms","token_skew_pp","jct16_ms","jct64_ms")})
        held.append(stats)
    export(out/"screen.csv",screen)
    export(out/"confirmation.csv",held)
    export(out/"probes.csv",probes)
    export(out/"passes.csv",passes)
    print(dict(warm=warm, qualified=qualified, requests=sum(r["n"] for r in passes),
               scored=sum(r["scored"] for r in passes),
               eligible=qualified and all(r["passed"] and r["capacity_ok"] for r in held)))


if __name__=="__main__":
    audit(Path(sys.argv[1]),Path(sys.argv[2]))
