"""Matched two-replica routing experiment for #54. Requires explicit calibration."""
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
from statistics import mean

from examples import dynamo_aa_control as control
from examples._concurrent_service import LEVELS, estimate
from examples._dynamo_aa import fingerprint, make_trace, pass_summary, percentile, run_pass

POLICIES = ("round_robin", "compute", "endpoint")


def validate_calibration(cal, outputs):
    required = {"compute_ms", "endpoint_ms", "near_ms"}
    if not isinstance(cal, dict) or set(cal) not in (required, required | {"service_slots", "curves"}):
        raise ValueError("expected isolated estimates or a complete concurrency profile")
    if "curves" in cal:
        curves, widths = cal["curves"], cal["service_slots"]
        if (not isinstance(curves, list) or len(curves) != 2 or not isinstance(widths, list)
                or len(widths) != 2 or any(type(w) is not int or w not in LEVELS for w in widths)):
            raise ValueError("invalid service profile dimensions")
        for curve in curves:
            if not isinstance(curve, list) or len(curve) != len(LEVELS):
                raise ValueError("missing calibration points")
            for point, level in zip(curve, LEVELS):
                if not isinstance(point, dict) or point.get("level") != level:
                    raise ValueError("incorrect calibration order")
                times = point.get("service_ms")
                if (not isinstance(times, dict) or set(times) != set(map(str, outputs))
                        or any(type(v) not in (int, float) or not math.isfinite(v)
                               or v <= 0 for v in times.values())):
                    raise ValueError("invalid service times")
    if not isinstance(cal["compute_ms"], dict) or set(cal["compute_ms"]) != set(map(str, outputs)):
        raise ValueError("provide compute_ms for each output length")
    for key, pair in [("endpoint", cal["endpoint_ms"]), *cal["compute_ms"].items()]:
        if not isinstance(pair, list) or len(pair) != 2 or any(
                type(v) not in (float, int) or not math.isfinite(v) or v < 0
                or (key != "endpoint" and v == 0) for v in pair):
            raise ValueError(f"invalid time pair for {key}")
    near = cal["near_ms"]
    if type(near) not in (float, int) or not math.isfinite(near) or near < 0:
        raise ValueError("near_ms must be finite and nonnegative")


def route(trace, policy, targets, cal, slots):
    """Replay a virtual queue per replica. Endpoint cost only affects ranking."""
    if policy not in POLICIES or slots < 1 or len(set(targets)) != 2:
        raise ValueError("invalid routing configuration")
    widths = cal.get("service_slots", [slots, slots])
    if len(widths) != 2 or any(type(w) is not int or w < 1 for w in widths):
        raise ValueError("invalid virtual service widths")
    free = [[0.0] * width for width in widths]
    routed = []
    for row in trace:
        at = row["offset_s"] * 1000
        wait = [max(0, min(times) - at) for times in free]
        # Include the newly arriving job. If all slots are busy, start at
        # the first release and count only jobs still active at that time.
        active = [1 + sum(t > max(at, min(times)) for t in times) for times in free]
        compute = ([estimate(curve, row["output"], n) for curve, n in zip(cal["curves"], active)]
                   if "curves" in cal else cal["compute_ms"][str(row["output"])])
        base = [q + c for q, c in zip(wait, compute)]
        total = [b + p for b, p in zip(base, cal["endpoint_ms"])]
        rr = row["index"] % 2
        def pick(scores):
            return rr if scores[0] == scores[1] else int(scores[1] < scores[0])
        basic, path = pick(base), pick(total)
        lane = dict(zip(POLICIES, (rr, basic, path)))[policy]
        times = free[lane]
        times[times.index(min(times))] = at + base[lane]
        routed.append(dict(row, lane=lane, target=targets[lane], queue_est_ms=wait, active_est=active,
                           compute_ms=compute, endpoint_ms=cal["endpoint_ms"],
                           compute_finish_ms=base, endpoint_finish_ms=total,
                           compute_choice=basic, endpoint_choice=path,
                           flipped=basic != path, near=abs(base[0]-base[1]) <= cal["near_ms"]))
    return routed


def plans(args, targets, cal):
    for rate in args.rates:
        for block in range(args.blocks):
            trace = make_trace(rate, args.requests, block, args.seed, targets, args.outputs)
            rotation = (block // 2) % 3
            order = POLICIES[rotation:] + POLICIES[:rotation]
            if block % 2:
                order = order[::-1]
            yield rate, block, [(p, route(trace, p, targets, cal, getattr(args, "service_slots", 1))) for p in order]


def inputs(rows):
    return [(r["index"], r["offset_s"], r["prompt"], r["output"]) for r in rows]


def compare(runs):
    by_policy = {run["policy"]: run["rows"] for run in runs}
    if len(runs) != 3 or set(by_policy) != set(POLICIES):
        return None
    rr, basic, path = (by_policy[p] for p in POLICIES)
    if not rr or not inputs(rr) == inputs(basic) == inputs(path):
        raise ValueError("unmatched workloads")
    for triple in zip(rr, basic, path):
        if any(r["status"] != "ok" or not r["worker_matched"] or
               int(r["observed"]) != r["target"] or r["usage"]["completion_tokens"] != r["output"]
               or not math.isfinite(r["jct_s"]) or r["jct_s"] <= 0 for r in triple):
            return None
        if len({r["usage"]["prompt_tokens"] for r in triple}) != 1:
            return None
    result = dict(actual_route_changes=sum(a["lane"] != b["lane"] for a, b in zip(basic, path)),
                  same_state_flips=sum(r["flipped"] for r in path),
                  near_decisions=sum(r["near"] for r in path),
                  near_flips=sum(r["flipped"] and r["near"] for r in path), shapes={})
    for shape in ["all", *sorted({r["output"] for r in rr})]:
        ids = [i for i, r in enumerate(rr) if shape == "all" or r["output"] == shape]
        stats = {}
        for p, rows in by_policy.items():
            times = [rows[i]["jct_s"] for i in ids]
            stats[p] = dict(n=len(ids), mean_s=mean(times), p95_s=percentile(times),
                            mean_normalized_jct=mean(rows[i]["jct_s"]/rr[i]["jct_s"] for i in ids))
        result["shapes"][str(shape)] = dict(
            policies=stats,
            endpoint_minus_rr_mean_s=stats["endpoint"]["mean_s"] - stats["round_robin"]["mean_s"],
            endpoint_minus_rr_p95_s=stats["endpoint"]["p95_s"] - stats["round_robin"]["p95_s"],
            endpoint_minus_compute_mean_s=stats["endpoint"]["mean_s"]-stats["compute"]["mean_s"],
            endpoint_minus_compute_p95_s=stats["endpoint"]["p95_s"]-stats["compute"]["p95_s"])
    return result


def collect(args, report, targets, send, sample, checkpoint):
    for rate, block, group in plans(args, targets, report["calibration"]):
        warm = dict(rate=rate, block=block, rows=[])
        report["warmup"].append(warm)
        # Any request can land on either replica. Prime both before timing.
        for row in group[0][1]:
            for lane, target in enumerate(targets):
                request = dict(index=row["index"], prompt=row["prompt"], output=row["output"],
                               target=target, lane=lane)
                try:
                    response = send(request, args.request_timeout)
                except Exception as exc:
                    response = dict(status="error", error=str(exc))
                warm["rows"].append(dict(request, **response))
                if response["status"] != "ok":
                    checkpoint()
                    raise RuntimeError("warmup failed")
        runs = []
        for policy, trace in group:
            run = dict(rate=rate, block=block, policy=policy, workload_sha256=fingerprint(inputs(trace)),
                       wall_started_utc=datetime.now(timezone.utc).isoformat())
            report["runs"].append(run)
            runs.append(run)
            run_pass(trace, send, inflight=args.inflight, request_timeout=args.request_timeout,
                     pass_timeout=args.pass_timeout, sample=sample, sample_interval=args.sample_interval,
                     record=run)
            run["wall_finished_utc"] = datetime.now(timezone.utc).isoformat()
            run["stats"] = pass_summary(run)
            checkpoint()
            if run["stats"]["failures"]:
                raise RuntimeError("request failure, halting replay")
        stats = compare(runs)
        if stats is None:
            raise RuntimeError("invalid matched block")
        report["comparisons"].append(dict(rate=rate, block=block, **stats))
        checkpoint()


def main(argv=None):
    parser = control.parser()
    parser.description = __doc__
    parser.add_argument("--service-slots", type=int, default=1, help="virtual width per GPU, independent of HTTP slots")
    parser.add_argument("--calibration", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        control.validate(args)
        if not 1 <= args.service_slots <= 64:
            raise ValueError("service slots must be in 1..64")
        cal = json.loads(args.calibration.read_text(encoding="utf-8"))
        validate_calibration(cal, args.outputs)
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
    report = dict(schema_version=1, allocation_id=args.allocation_id,
                  settings=json.loads(json.dumps(vars(args), default=str)),
                  calibration=cal, calibration_sha256=fingerprint(cal), runs=[], comparisons=[],
                  status="planned" if args.plan_only else "starting", warmup=[])
    root = Path(__file__).resolve().parents[1]
    report["source_sha256"] = {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                               for name in ("examples/dynamo_policy_compare.py", "examples/dynamo_aa_control.py",
                                            "examples/_dynamo_aa.py", "topology_scheduler/dynamo_backend.py",
                                            "deploy/dynamo-v1/contract.json")}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(report, file)

    def checkpoint():
        control.save(args.output, report)

    try:
        if args.plan_only:
            report["plans"] = [dict(rate=r, block=b, policies=dict(group))
                               for r, b, group in plans(args, [0, 1], cal)]
        else:
            control.live(args, report, checkpoint, collector=collect)
    except BaseException as exc:
        report.update(status="failed", error=str(exc))
        raise
    finally:
        checkpoint()


if __name__ == "__main__":
    main()
