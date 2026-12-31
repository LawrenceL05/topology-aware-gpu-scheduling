"""CPU-testable mechanics for the opt-in Dynamo A/A experiment (not a policy API)."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import math
import random
import re
from statistics import mean, median
import threading
import time
from urllib.request import Request, urlopen


def positive(value, name):
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def make_trace(rate, count, block, seed, targets, outputs, *, single_gpu=False):
    positive(rate, "rate")
    if single_gpu:
        if len(targets) != 1:
            raise ValueError("single-GPU calibration requires one worker")
    elif len(targets) != 2 or len(set(targets)) != 2:
        raise ValueError("two distinct worker IDs are required")
    lengths = [outputs[i % len(outputs)] for i in range(count)]
    random.Random(seed + block).shuffle(lengths)
    return [dict(index=i, offset_s=i / rate, output=length,
                 target=targets[i % len(targets)], lane=i % len(targets),
                 prompt=f"List successive positive integers. Trial {seed}-{block}-{i}.")
            for i, length in enumerate(lengths)]


def completion(frontend, model, row, timeout, pool=None):
    """Return identity/usage evidence even when the server substitutes a worker."""
    body = dict(model=model, messages=[dict(role="user", content=row["prompt"])],
                temperature=0, max_tokens=row["output"],
                nvext={"extra_fields": ["worker_id"]})
    req = Request(frontend.rstrip("/") + "/v1/chat/completions",
                  json.dumps(body).encode(), {
                      "Content-Type": "application/json", "x-dynamo-dp-rank": "0",
                      "x-dynamo-worker-instance-id": str(row["target"]),
                  })
    if pool is None:
        with urlopen(req, timeout=timeout) as response:
            reply = json.load(response)
    else:
        reply = pool.post(req, timeout)
    observed = reply.get("nvext", {}).get("worker_id", {}).get("decode_worker_id")
    usage = reply.get("usage", {})
    try:
        matched = (type(observed) is int or isinstance(observed, str)) and int(observed) == row["target"]
    except (TypeError, ValueError):
        matched = False
    valid_usage = all(type(usage.get(k)) is int and usage[k] > 0
                      for k in ("prompt_tokens", "completion_tokens"))
    valid_output = usage.get("completion_tokens") == row["output"]
    choices = reply.get("choices", [])
    content = choices[0].get("message", {}).get("content") if choices else None
    valid_text = isinstance(content, str) and bool(content.strip())
    ok = matched and valid_usage and valid_output and valid_text
    return dict(status="ok" if ok else "invalid_response", observed=observed,
                usage=usage, worker_matched=matched,
                error=None if ok else "worker, token count, or nonempty completion check failed")


def metric_values(text, name):
    """Keep individual series; never sum workers and call that a batch size."""
    if not name:
        return []
    pattern = re.compile(r"^" + re.escape(name) + r"(?:\{.*\})?\s+(\S+)(?:\s+\S+)?$")
    values = []
    for line in text.splitlines():
        match = pattern.fullmatch(line)
        if match:
            try:
                value = float(match[1])
                if math.isfinite(value):
                    values.append(value)
            except ValueError:
                pass
    return values


def run_pass(trace, send, *, inflight, request_timeout, pass_timeout,
             sample, sample_interval, record=None, router=None):
    """Offer arrivals on a fixed clock; only dispatch is admission-limited.

    send(row, timeout) and sample() are injected to allow CPU-only tests.
    sample must itself be bounded. Completed HTTP calls do not imply the server
    drained after a client timeout: the live driver stops the experiment then.
    """
    digest = fingerprint(trace)
    start = time.perf_counter()
    stop = threading.Event()
    aborted = threading.Event()
    samples = []
    record = {} if record is None else record
    lane_count = 2 if router is not None else 1 + max(row["lane"] for row in trace)
    record.update(trace_sha256=digest, rows=[], metrics=samples,
                  peak_client_inflight=[0] * lane_count, duration_s=0)
    completed = {}
    counters = [0] * lane_count
    peaks = [0] * lane_count
    lock = threading.Lock()

    def take_sample():
        began = time.perf_counter() - start
        try:
            result = dict(status="ok", replicas=sample())
        except Exception as exc:
            result = dict(status="error", error=f"{type(exc).__name__}: {exc}")
        samples.append(dict(start_s=began, finish_s=time.perf_counter() - start, **result))

    def monitor():
        while not stop.is_set():
            take_sample()
            stop.wait(sample_interval)

    def execute(row, submitted):
        dispatch = time.perf_counter() - start
        remaining = pass_timeout - dispatch
        if remaining <= 0 or aborted.is_set():
            result = dict(**row, submit_s=submitted, dispatch_s=None,
                        finish_s=dispatch, status="not_dispatched",
                        error="pass interrupted" if aborted.is_set() else "pass deadline",
                        client_queue_s=None, jct_s=None)
            with lock:
                completed[row["index"]] = result
            return result
        lane = row["lane"]
        with lock:
            counters[lane] += 1
            if router is not None:
                router.dispatch(row, dispatch)
            peaks[lane] = max(peaks[lane], counters[lane])
        try:
            response = send(row, min(request_timeout, remaining))
        except Exception as exc:
            response = dict(status="request_error", error=f"{type(exc).__name__}: {exc}")
        finish = time.perf_counter() - start
        with lock:
            counters[lane] -= 1
            if router is not None:
                router.complete(row, response)
        result = dict(**row, **response, submit_s=submitted, dispatch_s=dispatch,
                    finish_s=finish, client_queue_s=dispatch - row["offset_s"],
                    jct_s=finish - row["offset_s"])
        with lock:
            completed[row["index"]] = result
        return result

    sampler = threading.Thread(target=monitor, name="aa-metrics")
    sampler.start()
    try:
        with ExitStack() as stack:
            lanes = [stack.enter_context(ThreadPoolExecutor(max_workers=inflight)) for _ in range(lane_count)]
            futures = []
            try:
                for row in trace:
                    # sleep() can return early; never dispatch ahead of the frozen arrival.
                    while (remaining := row["offset_s"] - (time.perf_counter() - start)) > 0:
                        time.sleep(remaining)
                    if router is not None:
                        with lock:
                            router.assign(row, time.perf_counter() - start)
                    submitted = time.perf_counter() - start
                    futures.append(lanes[row["lane"]].submit(execute, row, submitted))
                for future in futures:
                    future.result()
            except BaseException:
                aborted.set()
                raise
    finally:
        stop.set()
        sampler.join()
        ended = time.perf_counter() - start
        if router is not None:
            record.update(trace_sha256=fingerprint(trace), outstanding=router.counts())
        record["rows"] = [completed.get(row["index"], dict(
            **row, submit_s=None, dispatch_s=None, finish_s=ended, status="not_offered",
            error="pass interrupted", client_queue_s=None, jct_s=None)) for row in trace]
        record.update(peak_client_inflight=peaks,
                      duration_s=max(row["finish_s"] for row in record["rows"]))
    return record


def percentile(values, fraction=0.95):
    """Nearest-rank quantile, defined for a singleton and never interpolated."""
    return sorted(values)[math.ceil(fraction * len(values)) - 1] if values else None


def pass_summary(run):
    rows = run["rows"]
    good = [r for r in rows if r["status"] == "ok"]
    queue = [r["client_queue_s"] for r in rows if r["client_queue_s"] is not None]
    # Arrival-order quarters show trends without claiming a fitted queue model.
    width = max(1, len(rows) // 4)
    quarters = [[r["client_queue_s"] for r in rows[i * width:(i + 1) * width if i < 3 else None]
                 if r["client_queue_s"] is not None] for i in range(4)]
    return dict(requests=len(rows), successes=len(good), failures=len(rows) - len(good),
                successful_mean_jct_s=mean(r["jct_s"] for r in good) if good else None,
                successful_p95_jct_s=percentile([r["jct_s"] for r in good]),
                mean_client_queue_s=mean(queue) if queue else None,
                p95_client_queue_s=percentile(queue),
                arrival_quarter_mean_client_queue_s=[mean(q) if q else None for q in quarters],
                max_submit_lag_s=max((r["submit_s"] - r["offset_s"] for r in rows
                                     if r["submit_s"] is not None), default=None),
                achieved_success_rps=len(good) / run["duration_s"] if run["duration_s"] > 0 else None,
                peak_client_inflight=run["peak_client_inflight"],
                metric_sample_failures=sum(s["status"] != "ok" for s in run["metrics"]))


def paired_summary(first, second):
    """Refuse mismatched traces and suppress timing comparisons on failed pairs."""
    if first["trace_sha256"] != second["trace_sha256"]:
        raise ValueError("trace fingerprints differ")
    a, b = first["rows"], second["rows"]
    keys = ("index", "offset_s", "output", "target", "lane", "prompt")
    if len(a) != len(b) or not a or any(any(x[k] != y[k] for k in keys) for x, y in zip(a, b)):
        raise ValueError("request pairing differs")
    complete = all(x["status"] == y["status"] == "ok"
                   and all(x["usage"][k] == y["usage"][k] for k in ("prompt_tokens", "completion_tokens"))
                   and int(x["observed"]) == int(y["observed"]) == x["target"]
                   for x, y in zip(a, b))
    result = dict(comparable=complete, first=pass_summary(first), second=pass_summary(second),
                  deltas=None)
    if complete:
        result["deltas"] = {}
        for shape in ["all", *sorted({r["output"] for r in a})]:
            xs = [r["jct_s"] for r in a if shape == "all" or r["output"] == shape]
            ys = [r["jct_s"] for r in b if shape == "all" or r["output"] == shape]
            result["deltas"][str(shape)] = dict(n=len(xs), mean_jct_s=mean(ys) - mean(xs),
                                               p95_jct_s=percentile(ys) - percentile(xs))
    return result


def summarize(report):
    pairs = []
    grouped = {}
    for run in report["runs"]:
        key = (run["rate"], run["block"])
        passes = grouped.setdefault(key, {})
        if run["repeat"] in passes or run["repeat"] not in (0, 1):
            raise ValueError("duplicate or invalid repeat")
        passes[run["repeat"]] = run
    for (rate, block), passes in sorted(grouped.items()):
        pair = paired_summary(passes[0], passes[1]) if len(passes) == 2 else dict(
            comparable=False, reason="incomplete pair", deltas=None,
            available_passes={str(repeat): pass_summary(run) for repeat, run in passes.items()})
        pairs.append(dict(rate=rate, block=block, **pair))
    variation = []
    for rate in sorted({p["rate"] for p in pairs}):
        deltas = [p["deltas"]["all"] for p in pairs if p["rate"] == rate and p["comparable"]]
        variation.append(dict(rate=rate, comparable_blocks=len(deltas), **{
            key: dict(mean_signed_s=mean(d[key] for d in deltas),
                      median_absolute_s=median(abs(d[key]) for d in deltas),
                      p95_absolute_s=percentile([abs(d[key]) for d in deltas])) if deltas else None
            for key in ("mean_jct_s", "p95_jct_s")}))
    return dict(pairs=pairs, within_allocation_variation=variation,
                limitation="Trace blocks on one allocation are not independent hardware allocations. "
                           "Load points, sustained server queue growth, batching and the #54 repetition "
                           "budget require review of raw server evidence; no automatic recommendation.")
