"""Summarize a bounded, paired Phase 3 run. One row per pass, no host IDs."""
import csv
import gzip
import json
from pathlib import Path
from statistics import mean
import sys

from examples._dynamo_aa import fingerprint, percentile
from examples._feedback import paired_schedule, gpu_window
from examples.dynamo_policy_compare import inputs


def summarize(root):
    report = json.loads((root / "report.json").read_text())
    if (report["status"] != "completed" or report["gpu_errors"]
            or (root / "exit-code").read_text().strip() != "0"):
        raise ValueError("invalid run")
    expected = [(b,d,p) for b,(_,d),policies in paired_schedule() for p in policies]
    if len(report["runs"]) != len(expected) and not report.get("stop_reason"):
        raise ValueError("unexpected truncation")
    traces = {}
    for meta, key in zip(report["runs"], expected, strict=False):
        with gzip.open(root / meta["file"], "rt") as f:
            entry = json.load(f)
        b, d, policy = key
        rows = entry["rows"]
        digest = fingerprint(inputs(rows))
        if (key != (entry["block"], entry["delay"], entry["policy"])
                or digest != entry["workload_sha256"] or digest != traces.setdefault(b, digest)
                or any(x["status"] != "ok" for x in rows + entry["metrics"])
                or any(not x["worker_matched"] for x in rows)):
            raise ValueError(f"invalid pass {key}")
        gpu = gpu_window(root / "gpu.csv", entry["start_ns"])
        scored = [x for x in rows if x["scored"]]
        completed = [x for x in rows if 15 <= x["finish_s"] < 45]
        metrics = [m for m in entry["metrics"] if 15 <= m["start_s"] < 45]
        if not completed or not metrics:
            raise ValueError("missing scored data")
        yield dict(block=b, delay_ms=d, policy=policy, trace=digest,
                   rate=report["block_rates"][b]*.95, requests=len(rows), scored=len(scored),
                   mean_ms=mean(x["jct_s"]*1000 for x in scored),
                   p95_ms=percentile([x["jct_s"]*1000 for x in scored]),
                   admission_ms=mean(x["client_queue_s"]*1000 for x in scored),
                   http_ms=mean(x["http_ms"] for x in scored),
                   penalty_ms=mean(x["added_ms"] for x in scored),
                   lane0_pct=100*mean(x["lane"] == 0 for x in scored),
                   flip_pct=100*mean(x["compute_choice"] != x["endpoint_choice"] for x in scored)
                   if policy.startswith("feedback") else None,
                   gpu0=gpu[0], gpu1=gpu[1],
                   tokens_per_gpu_s=sum(x["output"] for x in completed)/60,
                   waiting_peak=max(v["num_requests_waiting"] for m in metrics for v in m["replicas"]))


if __name__ == "__main__":
    data = list(summarize(Path(sys.argv[1])))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(data[0]), lineterminator="\n")
    writer.writeheader()
    for row in data:
        writer.writerow({k: round(v, 5) if isinstance(v, float) else v for k,v in row.items()})
