"""Single-worker capacity screen. Requires an explicit live allocation."""
from concurrent.futures import ThreadPoolExecutor
import csv
import json
from pathlib import Path
from statistics import mean
import threading
import time

from examples import dynamo_aa_control as control
from examples._admission_sweep import snapshot
from examples._dynamo_aa import completion, make_trace, run_pass, percentile
from examples._feedback import cpu, process_cores


def qualifies(pair):
    if len(pair) != 2 or {r["name"] for r in pair} != {"optimized", "baseline"}:
        return False
    a, b = sorted(pair, key=lambda r: r["name"])
    return (a["block"] == b["block"] and a["trace"] == b["trace"]
            and b["gpu"] >= 85 and b["gpu"] >= a["gpu"] + 5
            and b["tokens_s"] >= 1.10 * a["tokens_s"]
            and b["p95_ms"] <= 1.10 * a["p95_ms"])


def collect(args, report, targets, pooled, sample, checkpoint):
    from examples._phase2c import capacity_probe, confirm, sustained
    import pynvml as nv
    nv.nvmlInit()
    if len(targets) != 1 or nv.nvmlDeviceGetCount() != 1:
        raise RuntimeError("requires one device and one worker")
    dev = nv.nvmlDeviceGetHandleByIndex(0)
    stop = threading.Event()
    observations = []

    def monitor():
        with (args.output.parent / "gpu.csv").open("x", buffering=1) as f:
            writer = csv.writer(f)
            writer.writerow(["ns", "gpu", "memory", "used_bytes", "clock_mhz"])
            while not stop.is_set():
                util = nv.nvmlDeviceGetUtilizationRates(dev)
                row = (time.time_ns(), util.gpu, util.memory,
                       nv.nvmlDeviceGetMemoryInfo(dev).used,
                       nv.nvmlDeviceGetClockInfo(dev, nv.NVML_CLOCK_SM))
                observations.append(row)
                writer.writerow(row)
                stop.wait(.2)

    def probe():
        return snapshot(args.system_port_base, targets)

    def check_idle():
        for _ in range(10):
            m = probe()[0]
            if m["num_requests_running"] == m["num_requests_waiting"] == 0:
                return
            time.sleep(.5)
        raise RuntimeError("worker did not drain")

    def fresh(row, timeout):
        return completion(args.frontend, report["serving_config"]["model"], row, timeout)

    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    try:
        start = time.monotonic()
        def stream(i):
            n = count = 0
            while time.monotonic()-start < 40:
                row = dict(output=args.outputs[(i+n)%2], target=targets[0],
                           prompt=f"List successive positive integers. Pilot {i}-{n}.")
                if pooled(row, 15)["status"] != "ok":
                    raise RuntimeError("pilot request failed")
                count += 10 <= time.monotonic()-start < 40
                n += 1
            return count

        if args.confirm:
            probes = report["capacity_probes"] = {}
            for name, sender in (("baseline", fresh), ("optimized", pooled)):
                check_idle()
                probes[name] = capacity_probe(sender, targets[0])
                print("PROBE", name, probes[name], flush=True)
                checkpoint()
                if not thread.is_alive() or len(observations) < 250:
                    raise RuntimeError("missing GPU telemetry")
                if mean(x[1] for x in observations[-250:]) < 50:
                    report["stop_reason"] = "low GPU activity under sustained demand"
                    return
            capacity = min(mean(x["rps"] for x in w) for w in probes.values())
        else:
            with ThreadPoolExecutor(32) as executor:
                capacity = sum(executor.map(stream, range(32)))/30
        if capacity < 1 or not thread.is_alive() or not Path("/tmp/aa54-batches.csv").is_file():
            raise RuntimeError("insufficient capacity or missing telemetry")
        rate = capacity * .95
        report.update(capacity=capacity, rate=rate, calibration_gpu=mean(r[1] for r in observations))
        print("CAPACITY", capacity, "GPU", report["calibration_gpu"], "RATE", rate, flush=True)
        checkpoint()
        for block, order in enumerate([("optimized", "baseline"), ("baseline", "optimized")]):
            trace = make_trace(rate, 2*round(rate*22.5), block, 54, targets, args.outputs, single_gpu=True)
            for name in order:
                check_idle()
                optimized = name == "optimized"
                before = cpu()
                t = time.time_ns()
                run = run_pass(trace, pooled if optimized else fresh, inflight=32,
                               request_timeout=15, pass_timeout=60, sample=probe,
                               sample_interval=2 if optimized else .2)
                after = cpu()
                check_idle()
                path = args.output.parent / f"{block}-{name}.json"
                path.write_text(json.dumps(dict(run=run, start_ns=t, before=before, after=after)))
                if any(r["status"] != "ok" for r in run["rows"]+run["metrics"]):
                    raise RuntimeError("request or probe failed")
                rows = [r for r in run["rows"] if 15 <= r["finish_s"] < 45]
                gpu = [r[1] for r in observations if 15 <= (r[0]-t)/1e9 < 45]
                if (len(gpu) < 120 or not rows or not thread.is_alive() or not run["metrics"]
                        or len(run["rows"]) != len(trace)):
                    raise RuntimeError("incomplete window")
                stats = dict(block=block, name=name, trace=run["trace_sha256"], n=len(rows), gpu=mean(gpu),
                             tokens_s=sum(r["usage"]["completion_tokens"] for r in rows)/30,
                             full_tokens_s=sum(r["output"] for r in run["rows"])/run["duration_s"],
                             mean_ms=1000*mean(r["jct_s"] for r in rows),
                             p95_ms=1000*percentile([r["jct_s"] for r in rows]),
                             queue_ms=1000*mean(r["client_queue_s"] for r in rows),
                             cores=process_cores(before, after), start_ns=t)
                report["runs"].append(stats)
                print("RESULT", json.dumps(stats), flush=True)
                checkpoint()
                if stats["queue_ms"] > 2000 or len(rows) < rate*15:
                    report["stop_reason"] = "backlog or low throughput"
                    return
                if not args.confirm and len(report["runs"]) % 2 == 0 and not qualifies(report["runs"][-2:]):
                    report["stop_reason"] = "matched pair failed efficiency screen"
                    return
                if len(report["runs"]) < 4:
                    time.sleep(6)
        if args.confirm:
            passed = all(sustained(w) for w in probes.values())
            passed &= all(confirm(report["runs"][i:i+2]) for i in (0, 2))
            report["qualified"] = passed
        else:
            report["qualified"] = True
    finally:
        stop.set()
        thread.join()
        nv.nvmlShutdown()


if __name__ == "__main__":
    p = control.parser()
    p.set_defaults(single_gpu=True, keepalive=True, inflight=32, rates=[8, 24])
    p.add_argument("--confirm", action="store_true")
    args = p.parse_args()
    if args.confirm and args.outputs != [16, 64]:
        p.error("confirmation requires 16/64 outputs")
    if not args.run or args.inflight != 32 or args.outputs not in ([16, 64], [64, 256]):
        p.error("requires --run and fixed 32 slots with 16/64 or 64/256 outputs")
    control.validate(args)
    report = dict(status="starting", qualified=False, confirm=args.confirm, outputs=args.outputs, runs=[], allocation_id=args.allocation_id)
    def save():
        control.save(args.output, report)
    try:
        control.live(args, report, save, collector=collect)
    except Exception as exc:
        report.update(status="failed", error=repr(exc))
        raise
    finally:
        save()
