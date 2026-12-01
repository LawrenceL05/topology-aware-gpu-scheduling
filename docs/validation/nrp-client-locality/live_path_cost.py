"""Run inside either replica pod. See the live #58 protocol in README.md."""

import argparse
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from urllib.request import Request, urlopen

NODES = ("a10", "peer")
SHAPES = (
    (32, 16),
    (128, 16),
    (512, 16),
    (2048, 16),
    (32, 128),
    (128, 128),
    (512, 128),
    (2048, 128),
)


def timed(url, shape=None):
    body = (
        None
        if shape is None
        else json.dumps(
            {
                "model": "Qwen/Qwen3-0.6B",
                "prompt": [100] * shape[0],
                "temperature": 0,
                "min_tokens": shape[1],
                "max_tokens": shape[1],
                "ignore_eos": True,
            }
        ).encode()
    )
    route = "/v1/models" if shape is None else "/v1/completions"
    start = time.monotonic()
    with urlopen(
        Request(url + route, data=body, headers={"Content-Type": "application/json"}),
        timeout=90,
    ) as handle:
        reply = json.load(handle)
    elapsed = time.monotonic() - start
    if (
        shape
        and (reply["usage"]["prompt_tokens"], reply["usage"]["completion_tokens"])
        != shape
    ):
        raise ValueError("Unexpected token counts")
    return elapsed


def execute(url, shape, arrival):
    start = time.monotonic()
    error = None
    try:
        timed(url, shape)
    except Exception as exc:  # noqa: BLE001 - retain every failed request in the paired trace.
        error = str(exc)
    return {
        "queue_s": start - arrival,
        "jct_s": time.monotonic() - arrival,
        "error": error,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("calibrate", "replay"))
    parser.add_argument("client", choices=NODES)
    parser.add_argument("peer")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    urls = {
        args.client: "http://127.0.0.1:8000",
        next(n for n in NODES if n != args.client): args.peer,
    }
    if args.phase == "calibrate":
        probes = {n: [] for n in NODES}
        for i in range(12):
            for n in NODES[:: 1 if i % 2 == 0 else -1]:
                probes[n].append(timed(urls[n]))
        samples = [
            [timed(urls[args.client], shape) for _ in range(4)] for shape in SHAPES
        ]
        result = {
            "client": args.client,
            "shapes": SHAPES,
            "probe_s": probes,
            "local_service_s": samples,
        }
    else:
        calibration = {
            n: json.loads(Path(f"/tmp/path58-{n}.json").read_text()) for n in NODES
        }
        probes = calibration[args.client]["probe_s"]
        # Subtract the destination's own local HTTP cost already present in service.
        path = {
            n: max(0, median(probes[n][1:]) - median(calibration[n]["probe_s"][n][1:]))
            for n in NODES
        }
        result = {"client": args.client, "path_s": path, "runs": []}
        for block in range(4):
            jobs = list(range(len(SHAPES))) * 2
            random.Random(5800 + block).shuffle(jobs)
            for enabled in (False, True) if block % 2 == 0 else (True, False):
                rows = []
                free = dict.fromkeys(NODES, 0.0)
                with ThreadPoolExecutor(1) as a, ThreadPoolExecutor(1) as b:
                    lanes = dict(zip(NODES, (a, b)))
                    start = time.monotonic()
                    for i, j in enumerate(jobs):
                        offset = 0.45 * i
                        arrival = start + offset
                        time.sleep(max(0, arrival - time.monotonic()))
                        finish = {
                            n: max(offset, free[n])
                            + median(calibration[n]["local_service_s"][j][1:])
                            + enabled * path[n]
                            for n in NODES
                        }
                        node = min(NODES, key=finish.get)
                        free[node] = finish[node]
                        future = lanes[node].submit(
                            execute, urls[node], SHAPES[j], arrival
                        )
                        rows.append(
                            (
                                {
                                    "index": i,
                                    "offset_s": offset,
                                    "shape": SHAPES[j],
                                    "node": node,
                                },
                                future,
                            )
                        )
                result["runs"].append(
                    {
                        "block": block,
                        "enabled": enabled,
                        "rows": [dict(**r, **f.result()) for r, f in rows],
                    }
                )
                args.output.write_text(json.dumps(result, indent=2))
    args.output.write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
