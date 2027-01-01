"""Recompute Phase 3F eligibility and aggregate the 48 private traces."""
import csv
import gzip
import json
from pathlib import Path
from statistics import mean
import sys

from examples._dynamo_aa import percentile
from examples.phase3b import export
from examples.phase3f import check, decision, design, LOADS, SEEDS, select


def guard(before, after):
    if any(r["passed"]!="True" for r in (before,after)):
        return False
    return (all(0<float(r["p95"])<=1200 for r in (before,after)) and
            all(abs(float(after[k])/float(before[k])-1)<=.10 for k in ("closed","rate")))


def summary(group):
    return {k:mean(r[k] for r in group) for k in (
        "jct_ms","p95_ms","queue_ms","http_ms","jct16_ms","jct64_ms","token_skew_pp","specialization_pp")}


def audit(root, out):
    out.mkdir(parents=True,exist_ok=True)
    rows, confirm, seen = [], [], set()
    candidate = None
    with (root/"capacity.csv").open() as f:
        probes = list(csv.DictReader(f))
    if [(int(p["pair"]),p["phase"]) for p in probes]!=[(p,k) for p in (2,3) for k in ("pre","post")]:
        raise ValueError("invalid probes")
    for pair,seed in enumerate(SEEDS):
        if pair==2:
            candidate, screen = select(rows)
            for item in screen:
                item.update(summary([r for r in rows if r["load"]==item["load"]]))
        folder = root/str(pair)
        targets = json.loads((folder/"targets.json").read_text())
        if len(set(targets))!=2 or seen.intersection(targets):
            raise ValueError("worker ID reused")
        seen.update(targets)
        with (folder/"connections.csv").open() as f:
            if any(r["event"]=="failure" for r in csv.DictReader(f)):
                raise ValueError("transport failure")
        for load,order,flip in design(pair,candidate or 70):
            for policy in order:
                with gzip.open(folder/f"pass-{len(rows)+1:02}.json.gz") as f:
                    record = json.load(f)
                if (not record["simulated"] or
                        tuple(record[k] for k in ("pair","seed","load","policy","flip"))!=(pair,seed,load,policy,flip)):
                    raise ValueError("order mismatch")
                rows.append(check(record,seed,93*load/100,targets[::-1] if flip else targets))
        if pair>=2:
            subset = rows[-8:]
            if len(set(r["digest"] for r in subset))!=1:
                raise ValueError("confirmation trace changed")
            before,after = probes[(pair-2)*2:(pair-1)*2]
            for sample in (before,after):
                if sample["passed"]!="True":
                    continue
                with gzip.open(folder/f"paced-{sample['phase']}.json.gz") as f:
                    traffic = json.load(f)["rows"]
                lanes = [[r for r in traffic if r["lane"]==j and 4<=r["finish_s"]<12] for j in (0,1)]
                service = max(percentile([1000*(r["finish_s"]-r["dispatch_s"]) for r in lane])
                              for lane in lanes)
                paced = min(float(sample["closed"]),min(map(len,lanes))/4)
                if (any(r["status"]!="ok" for r in traffic) or
                        abs(service-float(sample["p95"]))>.00001 or abs(paced-float(sample["rate"]))>.00001):
                    raise ValueError("paced evidence mismatch")
            def drift(field):
                if before[field] and after[field]:
                    return 100*(float(after[field])/float(before[field])-1)
            confirm.append(dict(seed=seed,load=candidate or 70,**decision(subset),
                                closed_drift_pct=drift("closed"),paced_drift_pct=drift("rate"),
                                capacity_ok=guard(before,after),**summary(subset)))
    eligible = candidate is not None and all(r["passed"] and r["capacity_ok"] for r in confirm)
    export(out/"passes.csv",rows)
    export(out/"screen.csv",screen)
    export(out/"confirmation.csv",confirm)
    export(out/"capacity.csv",probes)
    print(dict(selected=candidate,eligible=eligible,requests=sum(r["n"] for r in rows),
               scored=sum(r["scored"] for r in rows)))


if __name__=="__main__":
    audit(Path(sys.argv[1]),Path(sys.argv[2]))
