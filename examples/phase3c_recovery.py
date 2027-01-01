"""CPU-only rehearsal in a disposable Linux container with two Dynamo mockers."""
import csv
import gzip
import json
import sys
from collections import Counter
from pathlib import Path
from threading import Lock
from types import SimpleNamespace
from unittest.mock import patch

from examples import _feedback, dynamo_live54 as live
from examples._dynamo_aa import completion, fingerprint
from examples.dynamo_policy_compare import inputs
from examples._transport import Pool
from examples.phase3c_results import contrasts


def rehearse(root, targets, alpha=.1):
    root.mkdir()
    args = SimpleNamespace(output=root/"report.json", outputs=[16,64], request_timeout=15,
                           pass_timeout=65, delay_ms=0, slow_lane=0, concurrent_calibration=True,
                           feedback_alpha=alpha, phase3c=True, paced_check=True, phase3_screen=True, feedback_trial=True, inflight=32,
                           system_port_base=18301, sample_interval=2, seed=54)
    report = dict(simulated=True, runs=[], settings=dict(phase3c=True, paced_check=True, seed=args.seed, feedback_alpha=alpha))
    origin = "http://127.0.0.1:8081"
    pool = Pool(origin, 64, log=root/"connections.csv", max_idle=4)
    lock = Lock()
    active = [0,0]

    def send(row, timeout):
        with lock:
            active[row["lane"]] += 1
        try:
            return completion(origin, "/model", row, timeout, pool)
        finally:
            with lock:
                active[row["lane"]] -= 1

    def sample(*_):
        with lock:
            return [dict(num_requests_running=n, num_requests_waiting=0) for n in active]

    def checkpoint():
        args.output.write_text(json.dumps(report))

    def monitor(path, ready, stop, errors, interval):
        ready.set()
        stop.wait()

    # Scope all synthetic file checks to this fixture, never create live worker logs.
    def fixture(path):
        return root/"fixtures" if str(path)=="/tmp" else root/"fixtures"/Path(path).name

    (root/"fixtures").mkdir()
    for name in ("aa54-batches.csv","aa54-sched-18301-test.csv","aa54-sched-18302-test.csv"):
        (root/"fixtures"/name).write_text("fixture")
    try:
        with patch.object(live, "monitor", monitor), patch.object(live, "Path", fixture), \
                patch.object(_feedback, "Path", fixture), patch.object(_feedback, "snapshot", sample), \
                patch.object(_feedback, "gpu_window", return_value=[100,100]):
            live.collect(args, report, targets, send, sample, checkpoint)
    finally:
        pool.close()
        for run in report["runs"]:
            run.pop("busy", None)
        checkpoint()
    if report.get("stop_reason") or len(report["runs"]) != 8:
        raise RuntimeError("incomplete rehearsal")
    digest = None
    for meta, name in zip(report["runs"], next(_feedback.zero_schedule())[2]):
        with gzip.open(root/meta["file"]) as f:
            entry = json.load(f)
        rows = entry["rows"]
        digest = digest or fingerprint(inputs(rows))
        if (fingerprint(inputs(rows)) != digest or entry["policy"] != name or
                any(r["status"]!="ok" or r["lane"]!=r["compute_choice"] or
                    r["lane"]!=r["endpoint_choice"] for r in rows)):
            raise RuntimeError("invalid trace")
    with (root/"connections.csv").open() as f:
        events = Counter(r["event"] for r in csv.DictReader(f))
    print(events, contrasts([m["mean_ms"] for m in report["runs"]]))
    print("Rate drift %", 100*(report["post_capacity"]/report["block_rates"][0]-1))


if __name__ == "__main__":
    rehearse(Path(sys.argv[1]), list(map(int,sys.argv[2:4])), float(sys.argv[4]) if len(sys.argv)>4 else .1)
