"""Counterbalanced one-host admission sweep. All limits are per replica."""
from itertools import permutations
from time import sleep
from urllib.request import urlopen

from ._admission import diagnose
from ._dynamo_aa import make_trace, metric_values, percentile, run_pass

ORDERS = tuple(permutations((8, 16, 32)))


def schedule(args):
    for block, order in enumerate(ORDERS):
        for rate in args.rates[::1 if block % 2 == 0 else -1]:
            yield block, rate, order


def snapshot(base, targets):
    result = []
    for rank, target in enumerate(targets):
        with urlopen(f"http://127.0.0.1:{base + rank}/metrics", timeout=3) as response:
            text = response.read(4 * 1024 * 1024).decode()
        if f'worker_id="{target:x}"' not in text:
            raise ValueError("worker changed or unavailable")
        row = {}
        for name in ("num_requests_waiting", "num_requests_running",
                     "request_queue_time_seconds_sum", "request_queue_time_seconds_count",
                     "time_to_first_token_seconds_sum", "time_to_first_token_seconds_count"):
            values = metric_values(text, "vllm:" + name)
            row[name] = values[0] if len(values) == 1 else None
        result.append(row)
    return result


def queue_delta(before, after, expected):
    """Only attribute engine wait to this pass when each worker count agrees."""
    if len(before) != 2 or len(after) != 2:
        return None
    seconds = 0
    for a, b in zip(before, after):
        try:
            n = b["request_queue_time_seconds_count"] - a["request_queue_time_seconds_count"]
            t = b["request_queue_time_seconds_sum"] - a["request_queue_time_seconds_sum"]
        except (KeyError, TypeError):
            return None
        if n != expected / 2 or t < 0:
            return None
        seconds += t
    return 1000 * seconds / expected


def collect(args, report, targets, send, sample, checkpoint):
    def probe():
        return snapshot(args.system_port_base, targets)

    for block, rate, order in schedule(args):
        trace = make_trace(rate, args.requests, block, args.seed, targets, args.outputs)
        warm = dict(block=block, rate=rate, rows=[])
        report["warmup"].append(warm)
        for row in trace:
            outcome = send(row, args.request_timeout)
            warm["rows"].append(dict(**row, **outcome))
            if outcome["status"] != "ok":
                raise RuntimeError("failed warmup")
        for cap in order:
            sleep(1)
            entry = dict(rate=rate, block=block, cap=cap, before=probe())
            report["runs"].append(entry)
            run_pass(trace, send, inflight=cap, request_timeout=args.request_timeout,
                     pass_timeout=args.pass_timeout, sample=probe,
                     sample_interval=args.sample_interval, record=entry)
            entry["stats"] = diagnose(entry, cap)
            entry["stats"]["p95_ms"] = percentile([r["jct_s"] for r in entry["rows"]]) * 1000
            entry["after"] = probe()
            entry["stats"]["engine_wait_ms"] = queue_delta(entry["before"], entry["after"], len(trace))
            checkpoint()


def main(argv=None):
    from . import dynamo_aa_control as driver
    from ._dynamo_aa import fingerprint

    p = driver.parser()
    p.description = __doc__
    p.set_defaults(blocks=6, inflight=8)
    args = p.parse_args(argv)
    driver.validate(args)
    if args.blocks != 6 or args.nodes != ["a", "b"] or args.inflight != 8:
        p.error("sweep fixes six orders, head marker a and caps 8/16/32")
    settings = dict(vars(args), output=str(args.output), nodes=["a"], inflight=[8, 16, 32])
    d = dict(settings=settings, allocation_id=args.allocation_id, policy="fixed_round_robin",
             status="planned" if args.plan_only else "starting", warmup=[], runs=[],
             plan=[dict(rate=r, block=b, caps=c, trace=fingerprint(make_trace(
                 r, args.requests, b, args.seed, [0, 1], args.outputs))) for b, r, c in schedule(args)])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.touch(exist_ok=False)

    def checkpoint():
        driver.save(args.output, d)

    checkpoint()
    if args.run:
        try:
            driver.live(args, d, checkpoint, collector=collect, colocated=True)
        except Exception as exc:
            d.update(status="failed", error=str(exc))
            raise
        finally:
            checkpoint()


if __name__ == "__main__":
    main()
