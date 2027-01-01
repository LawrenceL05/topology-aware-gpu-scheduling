"""Verify pilot artifacts and export aggregate data without host identifiers."""
import csv
import json
from pathlib import Path
from statistics import mean, median
import sys

from examples._dynamo_aa import percentile
from examples.phase2_single import qualifies
from examples._phase2c import confirm, sustained


def summarize(root):
    def read(name):
        return json.loads((root / name).read_text())

    report = read("report.json")
    if report["status"] != "completed" or (root / "exit-code").read_text().strip() != "0":
        raise ValueError("incomplete run")
    with (root / "gpu.csv").open() as f:
        gpu = [(int(x["ns"]), int(x["gpu"])) for x in csv.DictReader(f)]
    with (root / "aa54-batches.csv").open() as f:
        batches = [(int(x[0]), int(x[5])) for x in csv.reader(f)]
    with (root / "gpus.csv").open() as f:
        device, = list(csv.reader(f))[1:]
    results = []
    traces = {}
    for summary in report["runs"]:
        block, arm = summary["block"], summary["name"]
        data = read(f"{block}-{arm}.json")
        run = data["run"]
        start = data["start_ns"]
        rows = run["rows"]
        trace = [(x["index"], x["prompt"], x["offset_s"], x["output"], x["target"]) for x in rows]
        if (trace != traces.setdefault(block, trace) or len(rows) != 2*round(report["rate"]*22.5)
                or any(x["status"] != "ok" or not x["worker_matched"]
                       or x["usage"]["completion_tokens"] != x["output"] for x in rows)):
            raise ValueError("trace mismatch or failed requests")
        arrivals = [x for x in rows if 15 <= x["offset_s"] < 45]
        finished = [x for x in rows if 15 <= x["finish_s"] < 45]
        samples = [v for t, v in gpu if 15e9 <= t-start < 45e9]
        steps = [(t, size) for t, size in batches if 15e9 <= t-start < 45e9]
        probes = [x["replicas"][0] for x in run["metrics"] if 15 <= x["start_s"] < 45]
        if (len(samples) < 120 or not steps or not probes or
                any(x["status"] != "ok" for x in run["metrics"])):
            raise ValueError("incomplete telemetry")
        def ms(a, b):
            return 1000 * mean(x[a]-x[b] for x in arrivals)
        result = dict(model=report["serving_config"]["model"], device=device[1].strip(),
                      outputs="/".join(map(str, sorted(set(x["output"] for x in rows)))),
                      block=block, name=arm, trace=run["trace_sha256"], rate=report["rate"],
                      requests=len(rows), completed=len(finished), gpu=mean(samples),
                      tokens_s=sum(x["output"] for x in finished)/30,
                      p95_ms=1000*percentile([x["jct_s"] for x in finished]),
                      mean_ms=1000*mean(x["jct_s"] for x in finished),
                      full_tokens_s=sum(x["output"] for x in rows)/run["duration_s"],
                      arrival_ms=ms("finish_s", "offset_s"), executor_ms=ms("dispatch_s","submit_s"),
                      post_ms=ms("finish_s", "dispatch_s"), batch=mean(x[1] for x in steps),
                      step_ms=median((b[0]-a[0])/1e6 for a,b in zip(steps,steps[1:])),
                      waiting_peak=max(x["num_requests_waiting"] for x in probes),
                      driver_cores=summary["cores"].get("driver"), gpu_samples=len(samples))
        if any(abs(result[k]-summary[k]) > .0001 for k in ("gpu", "tokens_s", "mean_ms", "p95_ms")):
            raise ValueError("summary mismatch")
        results.append(result)
    rule = confirm if report.get("confirm") else qualifies
    passed = (len(results) == 4 and {r["block"] for r in results} == {0,1}
              and all(rule(results[i:i+2]) for i in (0,2)))
    if report.get("confirm"):
        passed &= all(sustained(report["capacity_probes"][k]) for k in ("baseline", "optimized"))
    if passed != report.get("qualified", False):
        raise ValueError("screen mismatch")
    return results


if __name__ == "__main__":
    writer = None
    for path in sys.argv[1:]:
        for row in summarize(Path(path)):
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            writer.writerow({k: round(v, 5) if isinstance(v, float) else v for k,v in row.items()})
