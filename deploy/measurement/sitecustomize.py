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
        if total > 0:
            device = os.environ.get("CUDA_VISIBLE_DEVICES", "?")
            port = os.environ.get("DYN_SYSTEM_PORT", "?")
            append_batch(f"{start},{end},{os.getpid()},{device},{port},{size},{total}\n")
        return result

    module.Worker.execute_model = measured


class Probe:
    @staticmethod
    def find_spec(fullname, path, target=None):
        if fullname != "vllm.v1.worker.gpu_worker":
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        if spec is None:
            return None
        load = spec.loader.exec_module

        def attach(module):
            load(module)
            instrument(module)

        spec.loader.exec_module = attach
        return spec


if os.environ.get("AA54_MEASURE") == "1":
    sys.meta_path.insert(0, Probe)
