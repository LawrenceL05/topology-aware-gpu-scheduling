"""Audit and aggregate a verified five-policy run. No request identifiers exported."""
from bisect import bisect_left
from collections import defaultdict
import csv
import gzip
import json
import math
from pathlib import Path
from statistics import mean
import sys

from examples._feedback import schedule, CELLS, POLICIES
from examples._dynamo_aa import fingerprint
from examples.dynamo_policy_compare import inputs
from examples.dynamo_ab_results import effects, write


def analyze(root):
    d = json.loads((root/'report.json').read_text())
    assert d['status']=='completed' and d['shutdown']['state']=='closed'
    assert (root/'exit-code').read_text().strip()=='0' and not d['gpu_errors']
    assert len(d['runs'])==216 and len(set(d['targets']))==2
    assert fingerprint(d['calibration'])==d['calibration_sha256']
    assert len(d['final_drain'])==2
    with (root/'gpu.csv').open() as f:
        gpu = sorted((int(g['ns']),int(g['index']),int(g['gpu_pct'])) for g in csv.DictReader(f))
    with (root/'aa54-batches.csv').open() as f:
        batch = sorted((int(x[0]),int(x[5])) for x in csv.reader(f))
    plan = [(b,p,a,k) for b,(p,a),order in schedule(d['settings']['seed']) for k in order]
    passes, pairs, summary = [],[],[]
    groups=defaultdict(dict)
    for i,run in enumerate(d['runs']):
        with gzip.open(root/run['file']) as f:
            e=json.load(f)
        b,p,a,k=plan[i]
        assert (e['block'],e['pct'],e['delay'],e['policy'])==plan[i]
        assert len(e['drain'])==2 and all(s['num_requests_running']==s['num_requests_waiting']==0
            for probe in e['drain'] for s in probe)
        rows=e['rows']
        assert not any(e.get('outstanding',[]))
        assert fingerprint(inputs(rows))==e['workload_sha256']
        assert all(r['worker_matched'] and r['status']=='ok' and r['endpoint_ms']==[a,0]
                   and int(r['observed'])==d['targets'][r['lane']]
                   and r['usage']['completion_tokens']==r['output']
                   and r['scored']==(15<=r['offset_s']<45) for r in rows)
        scored=[r for r in rows if r['scored']]
        n=len(scored)
        assert n==run['n'] and n==2*sum(r['output']==16 for r in scored)
        def ms(key,rr=scored):
            return mean(r[key] for r in rr)*(1000 if key.endswith('_s') else 1)
        def delta(metric):
            total=0
            for lane,(before,after) in enumerate(zip(e['drain'][-1],e['after'])):
                try:
                    count=after[metric+'_count']-before[metric+'_count']
                    if count!=sum(r['lane']==lane for r in rows):
                        return None
                    total+=after[metric+'_sum']-before[metric+'_sum']
                except TypeError:
                    return None
            return 1000*total/len(rows)
        def window(x):
            l,h=[bisect_left(x,(e['start_ns']+s*10**9,)) for s in (15,45)]
            return x[l:h]
        start,end=e['cpu_before'],e['cpu_after']
        def cores(key):
            if key in start and key in end:
                return (end[key]-start[key])/(end['wall_s']-start['wall_s'])/(1e6 if key=='usage_usec' else 1)
        data=dict(block=b,position=i%6+1,pct=p,delay=a,policy=k,n=n,offered=n/30,
            completed=sum(15<=r['finish_s']<45 for r in rows)/30,
            jct=ms('jct_s'),p95=sorted(r['jct_s'] for r in scored)[math.ceil(.95*n)-1]*1000,
            client=ms('client_queue_s'),http=ms('http_ms'),added=ms('added_ms'),
            growth=ms('client_queue_s',scored[-(n//4):])-ms('client_queue_s',scored[:n//4]),
            predicted=mean(r['queue_est_ms'][r['lane']] for r in scored),
            wait_mae=mean(abs(r['queue_est_ms'][r['lane']]-r['client_queue_s']*1000) for r in scored),
            service_mae=mean(abs(r['compute_ms'][r['lane']]-r['http_ms']) for r in scored),
            lane0=100*mean(r['lane']==0 for r in scored),gpu=mean(x[2] for x in window(gpu)),
            batch=mean(x[1] for x in window(batch)),cpu=cores('usage_usec'),frontend=cores('frontend_s'),
            ttft=delta('time_to_first_token_seconds'),engine=delta('request_queue_time_seconds'),
            probes_failed=run['full_pass']['metric_sample_failures'])
        assert abs(data['jct']-run['mean_ms'])<1e-5
        passes.append(data)
        groups[p,a,b][k]=(data,e['workload_sha256'],bytes(r['lane'] for r in rows))
    for p,a in CELLS:
        for b in range(6):
            g=groups[p,a,b]
            assert len({v[1] for v in g.values()})==1
            assert g['compute'][2]==g['compute_repeat'][2]
            if a==0:
                assert g['endpoint'][2]==g['compute'][2]
            for old,new in [('compute','compute_repeat'),('compute','endpoint'),
                            ('compute','feedback_compute'),('endpoint','feedback_endpoint'),
                            ('feedback_compute','feedback_endpoint'),('round_robin','feedback_compute'),
                            ('round_robin','feedback_endpoint')]:
                u,v=g[old],g[new]
                pairs.append(dict(pct=p,delay=a,block=b,baseline=old,challenger=new,
                    changed=100*mean(x!=y for x,y in zip(u[2],v[2])),
                    **{key:u[0][key]-v[0][key] for key in ('jct','client','http','added','p95')}))
        for k in POLICIES:
            data=[groups[p,a,b][k][0] for b in range(6)]
            agg=dict(pct=p,delay=a,policy=k)
            for key in list(data[0])[5:]:
                values=[r[key] for r in data]
                agg[key]=mean(values) if None not in values else None
            summary.append(agg)
    contrasts=[]
    for row in pairs:
        if row['block']!=0:
            continue
        keys={k:row[k] for k in ('pct','delay','baseline','challenger')}
        vals=[x['jct'] for x in pairs if all(x[k]==v for k,v in keys.items())]
        contrasts.append(dict(**keys,**effects(vals),mean_abs=mean(map(abs,vals))))
    for name,records in [('passes',passes),('policies',summary),('pairs',pairs),('contrasts',contrasts)]:
        write(root/(name+'.csv'),records)
    print(d['capacity'],sum(x['n'] for x in passes),sum(x['probes_failed'] for x in passes))


if __name__=='__main__':
    analyze(Path(sys.argv[1]))
