"""Opt-in vLLM 0.26 TP=1 worker instrumentation. Only loaded in the #54 pod."""
import functools
import importlib.machinery
import os
import sys
import time
import threading

_batch = threading.local()


def append_batch(line, path="/tmp/aa54-batches.csv"):
    # One append descriptor per worker thread. Unbuffered writes keep rows
    # immediately visible even if the worker is stopped without Python cleanup.
    key = (os.getpid(), path)
    if getattr(_batch, "key", None) != key:
        if hasattr(_batch, "file"):
            _batch.file.close()
        _batch.file = open(path, "ab", buffering=0)
        _batch.key = key
    data = line.encode("ascii")
    if _batch.file.write(data) != len(data):
        raise OSError("incomplete batch record")


def instrument_scheduler(module):
    """Emit scheduler queue entry, iteration and per-request scheduled work.

    Process-local sequence numbers keep request text/identifiers out of the log.
    One append per iteration. No CUDA calls or forced synchronization.
    """
    cls = module.Scheduler
    add, schedule = cls.add_request, cls.schedule
    port = os.environ.get("DYN_SYSTEM_PORT", "?")
    pid = os.getpid()
    path = f"/tmp/aa54-sched-{port}-{pid}.csv"
    ids = {}
    sequence = 0

    def number(key):
        nonlocal sequence
        if key not in ids:
            sequence += 1
            ids[key] = sequence
        return ids[key]

    @functools.wraps(add)
    def receive(self, request, *args, **kwargs):
        stamp = time.time_ns()
        index = number(request.request_id)
        result = add(self, request, *args, **kwargs)
        append_batch(f"A,{stamp},{time.time_ns()},{index}\n", path)
        return result

    @functools.wraps(schedule)
    def step(self, *args, **kwargs):
        start = time.time_ns()
        result = schedule(self, *args, **kwargs)
        end = time.time_ns()
        work = " ".join(f"{number(k)}:{n}" for k,n in result.num_scheduled_tokens.items())
        finished = " ".join(str(ids.pop(k,0)) for k in getattr(result, "finished_req_ids", ()))
        append_batch(f"S,{start},{end},{len(self.running)},{len(self.waiting)},{work},{finished}\n", path)
        return result

    cls.add_request = receive
    cls.schedule = step


def instrument(module):
    original = module.Worker.execute_model

    @functools.wraps(original)
    def measured(self, scheduler_output, *args, **kwargs):
        tokens = scheduler_output.num_scheduled_tokens
        size = len(tokens)
        total = scheduler_output.total_num_scheduled_tokens
        start = time.time_ns()
        result = original(self, scheduler_output, *args, **kwargs)
        end = time.time_ns()
        if total > 0 or os.environ.get("AA54_DIAGNOSTIC") == "1":
            device = os.environ.get("CUDA_VISIBLE_DEVICES", "?")
            port = os.environ.get("DYN_SYSTEM_PORT", "?")
            append_batch(f"{start},{end},{os.getpid()},{device},{port},{size},{total}\n")
        return result

    module.Worker.execute_model = measured


class Probe:
    @staticmethod
    def find_spec(fullname, path, target=None):
        scheduler = fullname == "vllm.v1.core.sched.scheduler" and os.environ.get("AA54_DIAGNOSTIC") == "1"
        if not scheduler and fullname != "vllm.v1.worker.gpu_worker":
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        if spec is None:
            return None
        load = spec.loader.exec_module

        def attach(module):
            load(module)
            (instrument_scheduler if scheduler else instrument)(module)

        spec.loader.exec_module = attach
        return spec


if os.environ.get("AA54_MEASURE") == "1":
    sys.meta_path.insert(0, Probe)
