"""Offline CPU, dispatch and worker cadence audit. Run against one feedback directory."""
from collections import defaultdict
from pathlib import Path
from statistics import mean, median
from bisect import bisect_left
import csv
import gzip
import json
import sys


def audit(root):
    steps = defaultdict(list)
    with (root / 'aa54-batches.csv').open() as f:
        for start, end, pid, device, port, size, tokens in csv.reader(f):
            steps[device].append((int(start), int(end), int(size)))
    assert len(steps) == 2
    for seq in steps.values():
        seq.sort()
    results = []
    with (root / 'passes.csv').open() as f:
        for i, p in enumerate(csv.DictReader(f), 1):
            with gzip.open(root / f'pass-{i:03}.json.gz') as g:
                e = json.load(g)
            assert all(str(e[k]) == p[k] for k in ('block','policy','pct','delay'))
            lo, hi = [e['start_ns'] + t*10**9 for t in (15,45)]
            rows = [r for r in e['rows'] if r['scored']]
            assert len(rows) == int(p['n'])
            submit = mean(1000*(r['submit_s']-r['offset_s']) for r in rows)
            executor = mean(1000*(r['dispatch_s']-r['submit_s']) for r in rows)
            assert abs(executor+submit-float(p['client'])) < .001
            before, after = e['cpu_before'], e['cpu_after']
            delta = lambda k: after[k]-before[k]
            dt = delta('wall_s')
            cadence, call, gap = [], [], []
            for seq in steps.values():
                win = seq[bisect_left(seq,(lo,)):bisect_left(seq,(hi,))]
                for (t,u,n),(v,_,_) in zip(win,win[1:]):
                    if 16 <= n <= 32:
                        cadence.append((v-t)/1e6)
                        call.append((u-t)/1e6)
                        gap.append((v-u)/1e6)
            samples = [r for r in e['metrics'] if 15<=r['start_s']<45 and r['status']=='ok']
            rates = [sum(x['num_requests_waiting'] for x in r['replicas']) for r in samples]
            results.append(dict(pass_id=i, **p, submit_ms=submit, executor_ms=executor,
                system_cores=delta('system_usec')/1e6/dt, periods=delta('nr_periods'),
                throttled_s=delta('throttled_usec')/1e6,
                frontend_cpu_ms_per_request=delta('frontend_s')*1000/len(e['rows']),
                probe_ms=mean(1000*(r['finish_s']-r['start_s']) for r in samples),
                waiting=mean(rates), step_count=len(cadence),
                **{k:median(v) if v else None for k,v in
                   [('step_ms',cadence),('call_ms',call),('gap_ms',gap)]}))
    assert len(results)==216
    with (root / 'cpu-audit.csv').open('w', newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(results[0]))
        w.writeheader()
        w.writerows(results)


if __name__=='__main__':
    audit(Path(sys.argv[1]))
