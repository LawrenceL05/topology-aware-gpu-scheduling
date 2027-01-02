"""Single-host two-GPU #54 validation. All durations in the router are milliseconds."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import median
import threading
import time

from examples import dynamo_aa_control as control
from examples import dynamo_policy_compare as policy
from examples._concurrent_service import measure
from examples._admission import diagnose
from examples._admission_sweep import snapshot
from examples._dynamo_aa import make_trace, fingerprint, run_pass, pass_summary


def monitor(path, ready, stop, errors, interval=.2):
    try:
        import pynvml as nv
        nv.nvmlInit()
        devices = [nv.nvmlDeviceGetHandleByIndex(i) for i in range(2)]
        with path.open("x", buffering=1) as out:
            out.write("ns,index,uuid,gpu_pct,memory_pct,used_bytes\n")
            while not stop.is_set():
                for i, device in enumerate(devices):
                    uuid = nv.nvmlDeviceGetUUID(device)
                    if isinstance(uuid, bytes):
                        uuid = uuid.decode()
                    u = nv.nvmlDeviceGetUtilizationRates(device)
                    mem = nv.nvmlDeviceGetMemoryInfo(device)
                    out.write(f"{time.time_ns()},{i},{uuid},{u.gpu},{u.memory},{mem.used}\n")
                ready.set()
                stop.wait(interval)
        nv.nvmlShutdown()
    except Exception as exc:
        errors.append(repr(exc))
        ready.set()


def timed_send(send, row, timeout, cost):
    start = time.perf_counter()
    result = send(row, timeout)
    arrived = time.perf_counter()
    if cost:
        time.sleep(cost / 1000)
    return dict(result, http_ms=(arrived-start)*1000,
                added_ms=(time.perf_counter()-arrived)*1000)


def calibrate(args, targets, send, report):
    samples = report["calibration_rows"] = []
    for rep in range(14):
        for length in args.outputs:
            for lane in (rep % 2, 1 - rep % 2):
                row = dict(prompt=f"List successive positive integers. Calibration {rep}-{length}.",
                           lane=lane, output=length, target=targets[lane], repeat=rep)
                response = timed_send(send, row, args.request_timeout, 0)
                samples.append(dict(**row, **response))
                if response["status"] != "ok":
                    raise RuntimeError("invalid calibration completion")
    compute = {str(length): [median(r["http_ms"] for r in samples if r["repeat"] >= 2
                and r["output"] == length and r["lane"] == lane) for lane in range(2)]
               for length in args.outputs}
    cal = dict(compute_ms=compute, endpoint_ms=[args.delay_ms if i == args.slow_lane else 0
                                               for i in range(2)], near_ms=args.delay_ms)
    policy.validate_calibration(cal, args.outputs)
    return cal


def collect(args, report, targets, send, sample, checkpoint):
    cal = report["calibration"] = calibrate(args, targets, send, report)
    report["calibration_sha256"] = fingerprint(cal)
    checkpoint()
    print("Frozen calibration", cal, flush=True)
    if not Path("/tmp/aa54-batches.csv").exists():
        raise RuntimeError("worker batch recording inactive")
    ready, stop = threading.Event(), threading.Event()
    errors = report["gpu_errors"] = []
    thread = threading.Thread(target=monitor, args=(args.output.parent/"gpu.csv", ready, stop, errors, getattr(args, "gpu_interval", .2)))
    thread.start()
    try:
        if not ready.wait(15) or errors:
            raise RuntimeError(f"NVML unavailable: {errors}")
        if args.concurrent_calibration:
            report["isolated_calibration"] = cal
            cal = dict(cal, **measure(args, targets, send, report, checkpoint))
            report["calibration"] = cal
            report["calibration_sha256"] = fingerprint(cal)
            checkpoint()
            print("Frozen virtual widths", cal["service_slots"], flush=True)
        if getattr(args, "feedback_trial", False):
            from examples._feedback import experiment
            experiment(args, report, targets, send, checkpoint, cal, timed_send)
            return
        if getattr(args, "sustained_ab", False):
            from examples._sustained_ab import experiment
            experiment(args, report, targets, send, checkpoint, cal, timed_send)
            return
        replay(args, report, targets, send, checkpoint, cal)
        if args.sensitivity_if_unchanged and not any(x["actual_route_changes"] for x in report["comparisons"]):
            # A separate positive control, defined from calibration only.
            # This does not estimate a natural network cost or replace the 12 ms trial.
            c = cal["compute_ms"][str(min(args.outputs))]
            faster = 0 if c[0] <= c[1] else 1
            gap = abs(c[0] - c[1])
            penalty = gap + 12
            alt = dict(cal, endpoint_ms=[penalty if lane == faster else 0 for lane in (0, 1)])
            extra = report["sensitivity"] = dict(calibration=alt, calibration_sha256=fingerprint(alt),
                scope="Short-request calibration gap plus 12 ms on the faster short-request lane",
                comparisons=[], warmup=[], runs=[], gpu_errors=report["gpu_errors"])
            print("Sensitivity calibration", alt, flush=True)
            replay(args, extra, targets, send, checkpoint, alt)
    finally:
        stop.set()
        thread.join(10)


def replay(args, report, targets, send, checkpoint, cal):
    def probe():
        return snapshot(args.system_port_base, targets)

    def measured(row, timeout):
        return timed_send(send, row, timeout, cal["endpoint_ms"][row["lane"]])

    groups = {(rate, block): group for rate, block, group in policy.plans(args, targets, cal)}
    for block in range(args.blocks):
        # Prompts are identical across rates, prime each once per worker per block.
        base = make_trace(args.rates[0], args.requests, block, args.seed, targets, args.outputs)
        warm = dict(block=block, rows=[])
        report["warmup"].append(warm)
        with ThreadPoolExecutor(max_workers=2) as pool:
            for row in base:
                tasks = [(lane, pool.submit(send, dict(row, target=t, lane=lane), args.request_timeout))
                         for lane, t in enumerate(targets)]
                for lane, task in tasks:
                    response = task.result()
                    warm["rows"].append(dict(row, target=targets[lane], lane=lane, **response))
                    if response["status"] != "ok":
                        raise RuntimeError("warmup failure")
        shift = block % len(args.rates)
        for rate in args.rates[shift:] + args.rates[:shift]:
            group = groups[rate, block]
            rr = dict(group)["round_robin"]
            triplet = []
            for name, trace in group + [("rr_repeat", rr)]:
                time.sleep(1)
                before = probe()
                entry = dict(rate=rate, block=block, policy=name, before=before,
                             workload_sha256=fingerprint(policy.inputs(trace)),
                             wall_started_utc=datetime.now(timezone.utc).isoformat())
                report["runs"].append(entry)
                entry["start_ns"] = time.time_ns()
                run_pass(trace, measured, inflight=args.inflight, request_timeout=args.request_timeout,
                         pass_timeout=args.pass_timeout, sample=probe, sample_interval=args.sample_interval,
                         record=entry)
                entry["end_ns"] = entry["start_ns"] + round(entry["duration_s"] * 1e9)
                entry["after"] = probe()
                entry["stats"] = pass_summary(entry)
                if entry["stats"]["failures"] or report["gpu_errors"]:
                    raise RuntimeError("request or GPU telemetry failure")
                entry["admission"] = diagnose(entry, args.inflight)
                counts = [sum(r["lane"] == i for r in trace) for i in range(2)]
                entry["lane_counts"] = counts
                wait = []
                for i, count in enumerate(counts):
                    if not count:
                        continue
                    a, b = before[i], entry["after"][i]
                    try:
                        delta = b["request_queue_time_seconds_count"] - a["request_queue_time_seconds_count"]
                        seconds = b["request_queue_time_seconds_sum"] - a["request_queue_time_seconds_sum"]
                    except TypeError:
                        continue
                    if delta == count and seconds >= 0:
                        wait.extend([1000 * seconds / count] * count)
                entry["engine_ms"] = sum(wait)/len(trace) if len(wait)==len(trace) else None
                print("pass", len(report["runs"]), rate, block, name, counts, flush=True)
                if name != "rr_repeat":
                    triplet.append(entry)
            stats = policy.compare(triplet)
            if stats is None:
                raise RuntimeError("unmatched triplet")
            report["comparisons"].append(dict(rate=rate, block=block, **stats))
            checkpoint()


def main():
    p = control.parser()
    p.add_argument("--sustained-ab", action="store_true")
    p.add_argument("--feedback-alpha", type=float, default=.1)
    p.add_argument("--paced-check", action="store_true")
    p.add_argument("--capacity-warmup", type=int, choices=(15,30,60), default=15)
    p.add_argument("--diagnostic-load", type=int, choices=(70,80,90,95), default=95)
    p.add_argument("--phase3c", action="store_true")
    p.add_argument("--phase3-screen", action="store_true")
    p.add_argument("--feedback-trial", action="store_true")
    p.add_argument("--concurrent-calibration", action="store_true")
    p.add_argument("--service-slots", type=int, default=32, help="only for legacy isolated runs")
    p.add_argument("--slow-lane", required=True, type=int, choices=[0, 1])
    p.add_argument("--delay-ms", type=float, default=12)
    p.add_argument("--sensitivity-if-unchanged", action="store_true")
    p.add_argument("--gpu-interval", type=float, default=.2, help="seconds between NVML samples")
    args = p.parse_args()
    if not .1 <= args.gpu_interval <= 60:
        p.error("GPU interval must be in 0.1..60 seconds")
    control.validate(args)
    if not 0 <= args.feedback_alpha <= 1 or (args.feedback_alpha != .1 and not args.phase3c):
        p.error("custom feedback alpha requires phase3c and a value in [0,1]")
    if args.capacity_warmup != 15 and not (args.phase3c and args.paced_check):
        p.error("custom capacity warmup requires a paced diagnostic")
    if args.diagnostic_load != 95 and not (args.phase3c and args.paced_check):
        p.error("custom diagnostic load requires --phase3c and --paced-check")
    if args.paced_check and not args.phase3c:
        p.error("--paced-check requires --phase3c")
    if args.phase3c and not (args.phase3_screen and args.delay_ms == 0):
        p.error("phase3c requires --phase3-screen and --delay-ms 0")
    if args.phase3_screen and not (args.feedback_trial and args.keepalive and args.sample_interval == 2):
        p.error("phase 3 requires feedback trial, keepalive and two-second probes")
    if args.feedback_trial and (args.sustained_ab or not args.concurrent_calibration
                                or args.blocks != 6 or args.single_gpu or args.delay_ms != (0 if args.phase3c else 12)
                                or args.slow_lane or list(args.outputs) != [16, 64]):
        p.error("feedback trial requires calibrated 16/64 outputs, six blocks and 12 ms on lane 0")
    if args.sustained_ab and (not args.concurrent_calibration or args.blocks != 6
                              or args.slow_lane or args.delay_ms != 12 or args.single_gpu):
        p.error("A/B requires 6 blocks, concurrent calibration and 12 ms on lane 0")
    if args.concurrent_calibration and (args.inflight != 32 or args.sensitivity_if_unchanged):
        p.error("use 32 HTTP slots and no adaptive delay for the concurrent trial")
    if not args.run or args.blocks % 6 or args.delay_ms < 0:
        p.error("use --run with balanced blocks and a nonnegative endpoint penalty")
    d = dict(status="starting", settings=json.loads(json.dumps(vars(args), default=str)),
             allocation_id=args.allocation_id, runs=[], warmup=[], comparisons=[],
             scope="Single host. Controlled response delay. Compute proxy: isolated client HTTP latency.")
    if args.concurrent_calibration:
        d["scope"] = "Single host, controlled response delay, concurrency-conditioned HTTP service proxy"
        d["settings"]["service_slots"] = "fitted independently per replica"
    args.output.touch(exist_ok=False)

    def checkpoint():
        control.save(args.output, d)

    try:
        control.live(args, d, checkpoint, collector=collect, colocated=True)
    except BaseException as exc:
        d.update(status="failed", error=repr(exc))
        raise
    finally:
        checkpoint()


if __name__ == "__main__":
    main()
