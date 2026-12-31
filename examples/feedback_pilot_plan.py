"""Offline screening design. No cluster or inference calls. Times exclude startup."""
import csv
import sys

# One diagnostic factor per paired contrast. All keep the same model and requests.
BASE = dict(cpu=2, transport="fresh", metrics_s=0.2, backend="Dynamo")
ARMS = dict(baseline={}, sparse=dict(metrics_s=2), pooled=dict(transport="keepalive"),
            cpu4=dict(cpu=4), direct=dict(backend="direct_vllm"))


def plan(seed=54):
    variants=list(ARMS)[1:]
    for block in range(2):
        order=variants if block==0 else variants[::-1]
        for variant in order:
            arms=["baseline",variant]
            if (variants.index(variant)+block)%2:
                arms.reverse()
            for arm in arms:
                yield dict(block=block,contrast=variant,arm=arm,trace_seed=seed+block,
                           slots=32,warm_s=15,score_s=30,recovery_s=6,**(BASE|ARMS[arm]))


def screen(rows):
    """Reject unpaired, inefficient or incomplete candidates. Never submits a job."""
    rows=list(rows)
    if len(rows)!=4 or len({r['contrast'] for r in rows})!=1:
        return False
    for block in (0,1):
        pair=[r for r in rows if r['block']==block]
        if len(pair)!=2 or len({r['trace_sha256'] for r in pair})!=1:
            return False
        a,b=sorted(pair,key=lambda r:r['arm']!='baseline')
        if a['arm']!='baseline' or b['arm']!=a['contrast'] or b['arm']=='baseline':
            return False
        if any(r['errors'] or not r['drained'] or not r['telemetry_ok'] for r in pair):
            return False
        if not (b['gpu_pct']>=85 and b['gpu_pct']>=a['gpu_pct']+5
                and b['tokens_per_gpu_s']>=1.1*a['tokens_per_gpu_s']
                and b['p95_ms']<=1.1*a['p95_ms']):
            return False
    return True


if __name__=='__main__':
    rows=list(plan())
    w=csv.DictWriter(sys.stdout,fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
