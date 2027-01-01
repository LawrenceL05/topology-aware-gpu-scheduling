"""Concurrent A/A control with optional single-GPU calibration. --plan-only never imports Ray."""

import argparse
from dataclasses import asdict
from datetime import datetime, timezone
from importlib.metadata import version
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
from urllib.request import urlopen

from examples._dynamo_aa import (
    completion, fingerprint, make_trace, metric_values, positive, run_pass, summarize,
)


def probe_node(port, inventory=False):
    """Executed on the reserved node, never on the driver's localhost by accident."""
    with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as response:
        raw = response.read(4 * 1024 * 1024 + 1)
    if len(raw) > 4 * 1024 * 1024:
        raise ValueError("metrics response exceeds 4 MiB")
    text = raw.decode()
    result = dict(host=socket.gethostname(), metrics=text,
                  worker_ids_hex=sorted(set(re.findall(
                      r'^dynamo_component_uptime_seconds\{[^}]*\bworker_id="([^"]+)"',
                      text, re.MULTILINE))))
    fields = "uuid,name,driver_version" if inventory else "uuid,utilization.gpu,memory.used"
    try:
        result["nvidia_smi"] = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=" + fields, "--format=csv,noheader,nounits"],
            text=True, timeout=3).strip()
        result["nvidia_smi_fields"] = fields
    except (OSError, subprocess.SubprocessError) as exc:
        result["gpu_sample_error"] = str(exc)
    if inventory:
        result["versions"] = {k: version(k) for k in ("ray", "ai-dynamo", "vllm")}
        result["python"] = platform.python_version()
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan-only", action="store_true", help="write an unexecuted request manifest")
    mode.add_argument("--run", action="store_true", help="explicitly reserve GPUs and generate inference load")
    p.add_argument("--output", type=Path, required=True, help="new output file; existing files are refused")
    p.add_argument("--allocation-id", required=True, help="operator label for this physical allocation")
    p.add_argument("--rates", type=float, nargs="+", required=True, help="offered requests/s, at least two distinct rates")
    p.add_argument("--requests", type=int, default=48, help="requests per pass; even number")
    p.add_argument("--blocks", type=int, default=4)
    p.add_argument("--inflight", type=int, default=4, help="client admission slots per replica")
    p.add_argument("--outputs", type=int, nargs=2, default=[16, 64])
    p.add_argument("--seed", type=int, default=58000)
    p.add_argument("--request-timeout", type=float, default=120)
    p.add_argument("--pass-timeout", type=float, default=300, help="stop dispatching after this many seconds")
    p.add_argument("--sample-interval", type=float, default=1)
    p.add_argument("--keepalive", action="store_true", help="reuse direct frontend HTTP sockets")
    p.add_argument("--running-metric", help="exact per-worker running-request gauge name, if exported")
    p.add_argument("--waiting-metric", help="exact per-worker waiting-request gauge name, if exported")
    p.add_argument("--batch-size-metric", help="optional actual per-iteration batch-size gauge; not a running-request gauge")
    p.add_argument("--batch-metric-evidence", help="source/version reference defining the batch metric semantics")
    p.add_argument("--nodes", nargs=2, default=["a", "b"], help="two topology_node marker names")
    p.add_argument("--namespace", default="dyn-aa")
    p.add_argument("--frontend", default="http://127.0.0.1:8001")
    p.add_argument("--system-port-base", type=int, default=18301)
    p.set_defaults(single_gpu=False)
    return p


def validate(args):
    for name in ("request_timeout", "pass_timeout", "sample_interval"):
        positive(getattr(args, name), name)
    if not 0.1 <= args.sample_interval <= 60:
        raise ValueError("sample interval must be in 0.1..60 seconds")
    for rate in args.rates:
        positive(rate, "rate")
    if not 2 <= len(set(args.rates)) == len(args.rates) <= 20:
        raise ValueError("supply 2..20 distinct rates")
    if not 4 <= args.requests <= 10000 or args.requests % 2:
        raise ValueError("requests must be even and in 4..10000")
    if not 2 <= args.blocks <= 100 or not 2 <= args.inflight <= 64:
        raise ValueError("blocks must be in 2..100; inflight in 2..64")
    if len(set(args.outputs)) != 2 or any(not 1 <= n <= 1024 for n in args.outputs):
        raise ValueError("two distinct output lengths in 1..1024 are required")
    if max((args.requests - 1) / r for r in args.rates) >= args.pass_timeout:
        raise ValueError("pass timeout must extend beyond the last scheduled arrival")
    if args.single_gpu and args.nodes != ["a", "b"]:
        raise ValueError("single-GPU calibration uses the default head marker a")
    if len(set(args.nodes)) != 2 or not all(args.nodes) or not args.allocation_id.strip():
        raise ValueError("distinct node markers and a nonempty allocation ID are required")
    if bool(args.batch_size_metric) != bool(args.batch_metric_evidence):
        raise ValueError("batch metric and its semantic evidence reference must be supplied together")
    if args.batch_size_metric and args.batch_size_metric in (args.running_metric, args.waiting_metric):
        raise ValueError("running/waiting gauges cannot serve as batch-size evidence")


def save(path, data):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def collect_pairs(args, report, targets, send, sample, checkpoint):
    """Shared orchestration, including warmup failures and incomplete-pair checkpoints."""
    for rate in args.rates:
        for block in range(args.blocks):
            trace = make_trace(rate, args.requests, block, args.seed, targets, args.outputs,
                               single_gpu=args.single_gpu)
            # Prime each exact prompt and output on its fixed target before both passes.
            # This is a warm-prefix experiment, not independent cold-cache observations.
            warm = dict(rate=rate, block=block, rows=[])
            report["warmup"].append(warm)
            for row in trace:
                try:
                    outcome = send(row, args.request_timeout)
                except Exception as exc:
                    outcome = dict(status="request_error", error=f"{type(exc).__name__}: {exc}")
                warm["rows"].append(dict(**row, **outcome))
                if outcome["status"] != "ok":
                    checkpoint()
                    raise RuntimeError("warmup failed; see raw report")
            checkpoint()
            for repeat in range(2):
                run = dict(rate=rate, block=block, repeat=repeat,
                           wall_started_utc=datetime.now(timezone.utc).isoformat())
                report["runs"].append(run)
                run_pass(trace, send, inflight=args.inflight,
                               request_timeout=args.request_timeout, pass_timeout=args.pass_timeout,
                               sample=sample, sample_interval=args.sample_interval, record=run)
                run["wall_finished_utc"] = datetime.now(timezone.utc).isoformat()
                report["summary"] = summarize(report)
                checkpoint()
                if any(row["status"] != "ok" for row in run["rows"]):
                    raise RuntimeError("request failure; stop rather than contaminate the next pass with undrained work")


def live(args, report, checkpoint, *, collector=None, colocated=False):
    # Optional dependencies are deliberately absent from plan-only and summary modes.
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from topology_scheduler import DynamoConfig, DynamoService, Node, Workload, choose_placement

    if sys.platform != "linux":
        raise RuntimeError("live mode requires Linux GPU nodes; no simulated fallback")
    config = DynamoConfig.from_contract(
        namespace=args.namespace, frontend_url=args.frontend, system_port_base=args.system_port_base,
        etcd_endpoints=os.environ["ETCD_ENDPOINTS"], nats_server=os.environ["NATS_SERVER"],
        rpc_timeout=15, lease_timeout=90)
    report["serving_config"] = asdict(config)
    report["driver_versions"] = dict(ray=ray.__version__, python=platform.python_version())
    report["worker_command"] = config.worker_command()
    report["serving_config_sha256"] = fingerprint(report["serving_config"])
    ray.init(address="auto", namespace="topology-scheduler-dynamo")
    service = None
    try:
        markers = args.nodes[:1] if args.single_gpu else args.nodes
        nodes = [Node(n, "allocated", 1, 20) for n in markers]
        links = {} if args.single_gpu else {tuple(markers): 1}
        plan = choose_placement(nodes, Workload(len(nodes), 2, {"allocated": 1}), links)
        if colocated:
            plan = choose_placement([Node("a", "allocated", 2, 20)], Workload(2, 2, {"allocated": 1}), {})
        service = DynamoService(plan, config)
        service.start()
        report["reservation"] = service.status()
        node_ids = [r["node_id"] for r in service.records]
        if args.single_gpu:
            if len(node_ids) != 1 or len(service.records[0]["gpu_ids"]) != 1:
                raise ValueError("expected one GPU on one Ray worker")
        elif colocated:
            gpu_ids = [r["gpu_ids"] for r in service.records]
            if (len(node_ids) != 2 or len(set(node_ids)) != 1 or
                    any(len(g) != 1 for g in gpu_ids) or gpu_ids[0] == gpu_ids[1]):
                raise ValueError("expected distinct GPUs on a single Ray node")
        elif len(set(node_ids)) != 2:
            raise ValueError("two distinct Ray nodes required; physical host separation must also be recorded by the operator")
        probe = ray.remote(num_cpus=0, max_retries=0)(probe_node)

        def sample(inventory=False):
            refs = []
            try:
                for rank, node_id in enumerate(node_ids):
                    refs.append(probe.options(scheduling_strategy=NodeAffinitySchedulingStrategy(
                        node_id, soft=False)).remote(config.system_port_base + rank, inventory))
                rows = ray.get(refs, timeout=10)
                for rank, row in enumerate(rows):
                    row.update(rank=rank, node_id=node_ids[rank])
                    row["selected_metrics"] = {key: metric_values(row["metrics"], name) for key, name in (
                        ("running_requests", args.running_metric), ("waiting_requests", args.waiting_metric),
                        ("batch_size", args.batch_size_metric))}
                return rows
            except BaseException:
                for ref in refs:
                    try:
                        ray.cancel(ref, force=True)
                    except Exception as exc:
                        report.setdefault("probe_cancel_errors", []).append(str(exc))
                raise

        report["replicas"] = sample(True)
        targets = []
        for row in report["replicas"]:
            if len(row["worker_ids_hex"]) != 1:
                raise ValueError("expected exactly one worker ID in each node's metrics")
            targets.append(int(row["worker_ids_hex"][0], 16))
        if len(set(targets)) != len(nodes):
            raise ValueError("replica worker IDs must differ")
        report["targets"] = targets
        checkpoint()
        from examples._transport import Pool
        options = (dict(log=args.output.parent/"connections.csv", max_idle=4)
                   if getattr(args, "phase3c", False) else {})
        pool = Pool(config.frontend_url, args.inflight * len(targets), **options) if getattr(args, "keepalive", False) else None
        try:
            def send(row, timeout):
                return completion(config.frontend_url, config.model, row, timeout, pool)
            (collector or collect_pairs)(args, report, targets, send, sample, checkpoint)
        finally:
            if pool:
                pool.close()
        report["status"] = "completed"
    finally:
        # Keep the primary experiment error if cleanup fails as well.
        primary_error = sys.exc_info()[0] is not None
        try:
            if service is not None:
                try:
                    service.close()
                except Exception as exc:
                    report["cleanup_error"] = f"{type(exc).__name__}: {exc}"
                    if not primary_error:
                        raise
                finally:
                    report["shutdown"] = service.status()
        finally:
            try:
                checkpoint()
            finally:
                ray.shutdown()


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "summarize":
        p = argparse.ArgumentParser(description="Recompute within-allocation A/A statistics")
        p.add_argument("report", type=Path)
        args = p.parse_args(argv[1:])
        print(json.dumps(summarize(json.loads(args.report.read_text(encoding="utf-8"))), indent=2))
        return 0
    p = parser()
    p.add_argument("--single-gpu", action="store_true",
                   help="one-worker A/A calibration only; rates are per worker")
    args = p.parse_args(argv)
    try:
        validate(args)
    except ValueError as exc:
        p.error(str(exc))
    settings = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}
    report = dict(schema_version=1, status="planned" if args.plan_only else "starting",
                  hardware_validated=False, allocation_id=args.allocation_id,
                  started_utc=datetime.now(timezone.utc).isoformat(), settings=settings,
                  policy="fixed_round_robin", calibration="none; no timing-based adaptation",
                  request_template=dict(temperature=0, dp_rank=0, output_lengths=args.outputs),
                  warmup=[], runs=[])
    if args.single_gpu:
        settings["nodes"] = ["a"]
        report.update(policy="single_worker", calibration="single_gpu_aa",
                      scope="Per-worker repeatability only. No routing or topology comparison.")
    root = Path(__file__).resolve().parents[1]
    report["source_sha256"] = {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                               for name in ("examples/dynamo_aa_control.py", "examples/_dynamo_aa.py",
                                            "topology_scheduler/dynamo_backend.py", "deploy/dynamo-v1/contract.json")}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        with args.output.open("x", encoding="utf-8") as file:
            json.dump(report, file, indent=2)
    except FileExistsError:
        p.error("output already exists; choose a new artifact path")
    checkpoint = lambda: save(args.output, report)
    if args.plan_only:
        report["planned_traces"] = [dict(rate=rate, block=block, rows=make_trace(
            rate, args.requests, block, args.seed, [0] if args.single_gpu else [0, 1], args.outputs,
            single_gpu=args.single_gpu))
            for rate in args.rates for block in range(args.blocks)]
        report["note"] = "Targets are symbolic replica slots, not discovered worker IDs. No requests executed."
        checkpoint()
        return 0
    try:
        live(args, report, checkpoint)
    except (Exception, KeyboardInterrupt) as exc:
        report.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        return 1
    finally:
        report["summary"] = summarize(report)
        if args.single_gpu:
            report["evidence_review"] = "Check server metrics separately. Cannot validate two-replica routing."
        else:
            report["evidence_review"] = "pending: verify batching, sustained queue growth and matched serving configuration before #54"
        checkpoint()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
