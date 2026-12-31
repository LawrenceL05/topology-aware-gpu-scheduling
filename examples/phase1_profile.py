"""Supplementary local diagnostics. Run separately from the paced benchmark."""
import cProfile
import multiprocessing as mp
from pathlib import Path
from statistics import median
import tempfile
import time

from deploy.measurement import sitecustomize as batches
from examples.local_phase1 import Pool, completion, make_trace, serve


def transport():
    """Profile elapsed call time in the client, including socket waits."""
    a, b = mp.Pipe()
    server = mp.Process(target=serve, args=(b,), daemon=True)
    server.start()
    url = f"http://127.0.0.1:{a.recv()}"
    trace = make_trace(80, 100, 0, 54, [1, 2], [16, 64])
    try:
        for label, pool in (("fresh", None), ("pooled", Pool(url, 1))):
            try:
                profile = cProfile.Profile()
                start = time.process_time()
                with profile:
                    for row in trace:
                        if completion(url, "mock", row, 5, pool)["status"] != "ok":
                            raise RuntimeError("invalid completion")
                print(label, "client CPU s", time.process_time()-start)
                import pstats
                pstats.Stats(profile).strip_dirs().sort_stats("tottime").print_stats(12)
            finally:
                if pool:
                    pool.close()
    finally:
        a.send(False)
        server.join(5)


def logging_cost():
    """Compare the old per-step open with the worker append path."""
    row = "1700000000000000000,1700000000001234567,1234,0,18301,32,64\n"
    n = 2000
    costs = {False: [], True: []}
    with tempfile.TemporaryDirectory() as tmp:
        for block in range(6):
            for reuse in (bool(block % 2), not block % 2):
                path = Path(tmp) / f"{block}-{reuse}.csv"
                start = time.perf_counter()
                for _ in range(n):
                    if reuse:
                        batches.append_batch(row, path)
                    else:
                        with path.open("a") as f:
                            f.write(row)
                costs[reuse].append(1e6*(time.perf_counter()-start)/n)
                if reuse:
                    batches._batch.file.close()
                    del batches._batch.key
                if path.read_text() != row*n:
                    raise RuntimeError("incomplete batch log")
    for reuse, samples in costs.items():
        print("reuse", reuse, "median us/row", median(samples), "samples", samples)


if __name__ == "__main__":
    transport()
    logging_cost()
