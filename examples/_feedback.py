"""Completion-driven routing and balanced five-policy live trial for RQ1."""
from collections import defaultdict
import gzip
import json
import os
from pathlib import Path
import random
from statistics import mean
import time

from examples import dynamo_policy_compare as policy
from examples._admission_sweep import snapshot
from examples._concurrent_service import estimate
from examples._dynamo_aa import fingerprint, make_trace, pass_summary, percentile, run_pass
from examples._sustained_ab import pilot, workload

POLICIES = (*policy.POLICIES, "feedback_compute", "feedback_endpoint", "compute_repeat")
CELLS = [(25, 12), (50, 12), (75, 12), (90, 12), (105, 12), (75, 0)]


class Router:
    """Methods called under the pass lock. No future trace or realized token counts."""
    def __init__(self, targets, cal, endpoint, cap=32, alpha=.1):
        if not 0 <= alpha <= 1:
            raise ValueError("invalid smoothing weight")
        self.alpha = alpha
        self.targets = targets
        self.cal = cal
        self.endpoint = endpoint
        self.cap = cap
        self.active = [{}, {}]
        self.pending = [{}, {}]
        self.ratio = [defaultdict(lambda: 1.), defaultdict(lambda: 1.)]

    def counts(self):
        return [len(a)+len(p) for a,p in zip(self.active,self.pending)]

    def service(self, lane, length, occupancy):
        return estimate(self.cal["curves"][lane], length, min(self.cap, occupancy))

    def assign(self, row, now):
        counts = self.counts()
        costs, waits, tokens = [], [], []
        length = row["output"]
        for i, n in enumerate(counts):
            costs.append(self.service(i,length,n+1)*self.ratio[i][length])
            tokens.append(sum(self.pending[i].values())+sum(v[0] for v in self.active[i].values()))
            # Fluid backlog in slot-ms including a first-release estimate when full.
            wait = 0.
            if n >= self.cap:
                active = self.active[i]
                full = {k:self.service(i,k,self.cap)*self.ratio[i][k] for k in (16,64)}
                residual = [max(0., full[k]-1000*(now-t)) for k,t in active.values()]
                queued = list(self.pending[i].values())
                filling = self.cap-len(active)
                residual.extend(full[k] for k in queued[:filling])
                wait = min(residual) + sum(full[k] for k in queued[filling:])/self.cap
            waits.append(wait)
        base = [x+y for x,y in zip(costs,waits)]
        total = [x+y for x,y in zip(base,self.cal["endpoint_ms"])]
        def pick(scores):
            return row["index"]%2 if scores[0]==scores[1] else int(scores[1]<scores[0])
        lane = pick(total if self.endpoint else base)
        row.update(lane=lane,target=self.targets[lane],outstanding=counts,token_work=tokens,
                   queue_est_ms=waits,compute_ms=costs,endpoint_ms=self.cal["endpoint_ms"],
                   compute_choice=pick(base),endpoint_choice=pick(total),decision_s=now)
        self.pending[lane][row["index"]] = length

    def dispatch(self, row, now):
        i, key = row["lane"], row["index"]
        self.active[i][key] = (self.pending[i].pop(key), now)
        row["dispatch_occupancy"] = len(self.active[i])

    def complete(self, row, result):
        lane = row["lane"]
        length,_ = self.active[lane].pop(row["index"])
        if result["status"] == "ok":
            expected = self.service(lane,length,row["dispatch_occupancy"])
            ratio = min(2.,max(.5,result["http_ms"]/expected))
            self.ratio[lane][length] = (1-self.alpha)*self.ratio[lane][length]+self.alpha*ratio


def schedule(seed):
    # Even Williams design balances position and every ordered predecessor pair.
    rng = random.Random(seed)
    orders = {}
    for cell in CELLS:
        names = rng.sample(POLICIES,6)
        orders[cell] = [[names[(i+j)%6] for j in (0,1,5,2,4,3)] for i in range(6)]
        rng.shuffle(orders[cell])
    for block in range(6):
        for cell in rng.sample(CELLS,len(CELLS)):
            yield block, cell, orders[cell][block]


def drain(probe):
    time.sleep(5)
    prev = None
    for _ in range(45):
        sample = probe()
        if len(sample)==2 and all(x[k]==0 for x in sample
                                  for k in ("num_requests_running","num_requests_waiting")):
            if prev is not None:
                return [prev,sample]
            prev = sample
        else:
            prev = None
        time.sleep(1)
    raise RuntimeError("replicas did not drain")


def cpu(proc=Path("/proc"), group=Path("/sys/fs/cgroup"), ticks=None):
    """Snapshot cumulative CPU time. Match PID and start ticks across snapshots."""
    data = {"processes": {}}
    try:
        lines = (group / "cpu.stat").read_text().splitlines()
        data.update({k: int(v) for k, v in map(str.split, lines)})
    except (OSError, ValueError):
        pass
    for name in ("cpu.max", "cpu.pressure"):
        try:
            data[name] = (group / name).read_text().strip()
        except OSError:
            pass
    for path in proc.glob("[0-9]*/cmdline"):
        try:
            pid = int(path.parent.name)
            argv = path.read_bytes().lower().split(b"\0")
            stat = path.with_name("stat").read_bytes()
            comm, raw = stat.rsplit(b")", 1)
            fields = raw.split()
            # Avoid mistaking a server URL or an option for the process itself.
            names = [comm.partition(b"(")[2].lower(), argv[0].rsplit(b"/", 1)[-1]]
            if b"-m" in argv:
                names.extend(argv[argv.index(b"-m")+1:argv.index(b"-m")+2])
            role = "driver" if pid == os.getpid() else "other"
            for marker, label in ((b"dynamo.frontend", "frontend"), (b"enginecore", "engine"),
                                  (b"vllm", "vllm"), (b"nats-server", "nats"),
                                  (b"etcd", "etcd"), (b"dynamo", "dynamo"), (b"ray", "ray")):
                if role != "driver" and any(marker in name for name in names):
                    role = label
                    break
            hz = ticks or os.sysconf("SC_CLK_TCK")
            user, system = int(fields[11])/hz, int(fields[12])/hz
            data["processes"][f"{pid}:{int(fields[19])}"] = dict(
                role=role, user_s=user, system_s=system)
            if role == "frontend":
                data["frontend_s"] = data.get("frontend_s", 0) + user + system
        except (OSError, ValueError, IndexError):
            continue
    data["wall_s"] = time.monotonic()
    return data


def process_cores(before, after):
    """Average logical cores for processes visible at both boundaries."""
    elapsed = after["wall_s"] - before["wall_s"]
    result = defaultdict(float)
    for key, end in after["processes"].items():
        start = before["processes"].get(key)
        if start and start["role"] == end["role"] and elapsed > 0:
            result[end["role"]] += sum(end[k]-start[k] for k in ("user_s", "system_s")) / elapsed
    return dict(result)


def zero_schedule(load=95):
    if load not in (70,80,90,95):
        raise ValueError('unsupported diagnostic load')
    names = {"A": "feedback_compute", "B": "feedback_endpoint"}
    yield 0, (load, 0), [names[k] for k in "ABBABAAB"]


def paired_schedule():
    # Signed delay denotes the slow lane. Alternate policy and condition order.
    for block in range(2):
        for index, delay in enumerate(([12, 0, -12] if not block else [-12, 0, 12])):
            order = ["feedback_compute", "feedback_endpoint"]
            if (index + block) % 2:
                order.reverse()
            if block == 0 and delay == 0:
                order = ["compute", *order, "compute_repeat"]
            yield block, (95, delay), order


def gpu_window(path, start):
    import csv
    samples = [[], []]
    with path.open() as f:
        for row in csv.DictReader(f):
            if 15 <= (int(row["ns"])-start)/1e9 < 45:
                samples[int(row["index"])].append(int(row["gpu_pct"]))
    if min(map(len, samples)) < 120:
        raise RuntimeError("incomplete GPU samples")
    return [mean(values) for values in samples]


def replay_limit(args, targets, send, probe, closed_rate, report, phase):
    """Independent paced RR check. Keep both original and capped rates."""
    count = 4 * round(12*closed_rate/4)
    if not 2 <= count <= 10000:
        raise ValueError("unsupported check rate")
    trace = make_trace(count/12, count, 19, args.seed, targets, args.outputs)
    # Match the token mix exactly within each lane.
    for lane in (0, 1):
        lengths = [args.outputs[i%2] for i in range(count//2)]
        random.Random(args.seed+lane+19).shuffle(lengths)
        for r, length in zip(trace[lane::2], lengths):
            r["output"] = length
    record = {"drain": drain(probe)}
    run_pass(trace, send, inflight=args.inflight, request_timeout=args.request_timeout,
             pass_timeout=args.pass_timeout, sample=probe, sample_interval=args.sample_interval,
             record=record)
    with gzip.open(args.output.parent/f"paced-{phase}.json.gz","wt") as f:
        json.dump(record, f, allow_nan=False)
    rows = record["rows"]
    if not record["metrics"] or any(r["status"] != "ok" for r in rows+record["metrics"]):
        raise RuntimeError("invalid paced probe")
    rates = [sum(r["lane"]==lane and 4 <= r["finish_s"] < 12 for r in rows)/8
             for lane in (0,1)]
    latency = [percentile([1000*(r["finish_s"]-r["dispatch_s"]) for r in rows
                           if r["lane"]==lane and 4 <= r["finish_s"] < 12]) for lane in (0,1)]
    report.setdefault("paced", {})[phase] = dict(closed=closed_rate, rates=rates, p95_ms=latency)
    print("Paced probe", phase, closed_rate, rates, latency, flush=True)
    if any(v is None or v > 1200 for v in latency):
        raise RuntimeError("paced service exceeds 1.2s p95 budget")
    return min(closed_rate, 2*min(rates))


def experiment(args, report, targets, send, checkpoint, cal, timed_send):
    screen = getattr(args, "phase3_screen", False)
    diagnostic = getattr(args, "phase3c", False)
    if screen:
        report.update(scope="Two-worker matched feedback pilot with signed synthetic delays",
                      schedule=list(zero_schedule(getattr(args, 'diagnostic_load', 95)) if diagnostic else paired_schedule()), block_rates=[], warm_seconds=15, window_seconds=30)
    else:
        report["scope"] = "Five policies, static compute repeat, client-side delay and live feedback"
        capacity = pilot(args, targets, send, report.setdefault("pilot_rps", []))
        report.update(capacity=capacity, warm_seconds=15, window_seconds=30,
                      schedule=list(schedule(args.seed)))
        print("Frozen capacity", capacity, flush=True)
    checkpoint()

    def probe():
        return snapshot(args.system_port_base,targets)

    for block,(pct,delay),order in report["schedule"]:
        if screen and block == len(report["block_rates"]):
            capacity = pilot(args, targets, send, report.setdefault("pilot_rps", []), repetitions=1)
            if getattr(args, "paced_check", False):
                capacity = replay_limit(args, targets, send, probe, capacity, report, "pre")
            report["block_rates"].append(capacity)
            checkpoint()
        if diagnostic:
            report["scope"] = "Zero-delay feedback repeatability ABBA BAAB"
            for port in (args.system_port_base, args.system_port_base+1):
                if not any(p.stat().st_size for p in Path("/tmp").glob(f"aa54-sched-{port}-*.csv")):
                    raise RuntimeError(f"missing scheduler instrumentation on {port}")
        profile = dict(cal,endpoint_ms=[max(delay,0),max(-delay,0)],near_ms=abs(delay))
        base = workload(args,targets,block,capacity*pct/100)
        digest = fingerprint(policy.inputs(base))
        plans = {k:policy.route(base,k,targets,profile,args.inflight) for k in policy.POLICIES}
        if delay==0 and plans["compute"]!=plans["endpoint"]:
            raise RuntimeError("static zero control mismatch")
        plans["compute_repeat"] = plans["compute"]
        for name in order:
            router = None
            if name.startswith("feedback"):
                router = Router(targets,profile,name=="feedback_endpoint",args.inflight,
                                getattr(args,"feedback_alpha",.1))
                trace = [r.copy() for r in base]
            else:
                trace = plans[name]
            entry = dict(block=block,pct=pct,delay=delay,policy=name,workload_sha256=digest,
                         drain=drain(probe),cpu_before=cpu(),start_ns=time.time_ns())

            def measured(row, timeout):
                if diagnostic:
                    start = time.time_ns()
                    result = timed_send(send,row,timeout,0)
                    return dict(result, http_start_ns=start, http_return_ns=time.time_ns())
                return timed_send(send,row,timeout,profile["endpoint_ms"][row["lane"]])

            run_pass(trace, measured, inflight=args.inflight,request_timeout=args.request_timeout,
                     pass_timeout=args.pass_timeout,sample=probe,sample_interval=args.sample_interval,
                     record=entry,router=router)
            entry.update(cpu_after=cpu(),after=probe())
            entry["process_cores"] = process_cores(entry["cpu_before"], entry["cpu_after"])
            number = len(report["runs"])+1
            path = args.output.parent/f"pass-{number:03}.json.gz"
            with gzip.open(path,"wt",compresslevel=2) as f:
                json.dump(entry,f,allow_nan=False)
            stats = pass_summary(entry)
            if (stats["failures"] or report["gpu_errors"] or any(entry.get("outstanding",[]))
                    or fingerprint(policy.inputs(entry["rows"]))!=digest):
                raise RuntimeError(f"invalid pass {number}: {stats}")
            scored = [r for r in entry["rows"] if r["scored"]]
            ms = 1000*mean(r["jct_s"] for r in scored)
            report["runs"].append(dict(file=path.name,block=block,pct=pct,delay=delay,
                policy=name,n=len(scored),mean_ms=ms,full_pass=stats))
            if screen:
                busy = gpu_window(args.output.parent/"gpu.csv", entry["start_ns"])
                report["runs"][-1].update(busy=busy)
                print("GPU", busy, flush=True)
                if (min(busy) < 60 or mean(r["client_queue_s"] for r in scored) > 2
                        or any(m["status"] != "ok" for m in entry["metrics"])):
                    report["stop_reason"] = "low activity, high backlog or invalid probe"
                    checkpoint()
                    return
            print("FB",number,block,pct,delay,name,len(scored),round(ms,2),flush=True)
            checkpoint()
    report["final_drain"] = drain(probe)
    if diagnostic:
        report["post_capacity"] = pilot(args, targets, send, report.setdefault("post_rates", []), repetitions=1)
        if getattr(args, "paced_check", False):
            report["post_capacity"] = replay_limit(args, targets, send, probe, report["post_capacity"], report, "post")
        report["post_drain"] = drain(probe)
        checkpoint()
