"""Summarize mock frontend timing without publishing worker or request IDs."""
from datetime import datetime
from pathlib import Path
import re
from statistics import mean
import sys

from examples.phase3b import export

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def bursts(path):
    groups = []
    with path.open() as stream:
        for raw in stream:
            if "avg_itl_ms" not in raw or "request completed" not in raw:
                continue
            line = ANSI.sub("",raw)
            fields = dict(re.findall(r'(\w+)="?([\d.]+)',line))
            t = datetime.fromisoformat(line.split()[0].replace("Z","+00:00")).timestamp()
            if not groups or t-groups[-1][-1][0] > 3:
                groups.append([])
            groups[-1].append((t,int(fields["output_tokens"]),float(fields["ttft_ms"]),
                               float(fields["avg_itl_ms"]),int(fields["elapsed_ms"])))
    return groups


def timing(root, out):
    data = []
    for pair in range(8):
        folder = root/str(pair)
        groups = bursts(folder/"frontend.log")
        if len(groups)!=(4 if pair<6 else 12):
            raise ValueError((pair,[len(group) for group in groups]))
        for phase,raw in (("pre",groups[0][8:]),("post",groups[-2])):
            start = min(t-ms/1000 for t,_,_,_,ms in raw)
            for left in range(0,round(raw[-1][0]-start)-4,5):
                sample = [r for r in raw if left <= r[0]-start < left+5]
                data.append(dict(pair=pair,phase=phase,from_s=left,completed_rps=len(sample)/5,
                                 long_pct=100*mean(x[1]==64 for x in sample),
                                 ttft_ms=mean(x[2] for x in sample),
                                 itl_ms=mean(x[3] for x in sample),
                                 service_ms=mean(x[4] for x in sample)))
    export(out/"timing.csv",data)


if __name__=="__main__":
    timing(Path(sys.argv[1]),Path(sys.argv[2]))
