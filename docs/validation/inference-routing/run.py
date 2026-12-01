"""Calibrate workload and endpoint costs, freeze routes, and test held-out batches."""

import argparse
import json
from pathlib import Path
import random
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nrp-warm-curves"))
from run import MODEL, request


sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from topology_scheduler.inference import select_endpoint


def fit_profiles(rows, cells, urls):
    overhead, rates = {}, {}
    for n, b in cells:
        overhead[n, b], rates[n, b] = {}, {}
        for node in urls:
            low, high = (
                median(
                    r["times"][node]
                    for r in rows
                    if (r["phase"], r["input"], r["batch"], r["output"])
                    == ("fit", n, b, out)
                )
                for out in (8, 64)
            )
            rates[n, b][node] = max(0, (high - low) / 56)
            overhead[n, b][node] = max(0, low - 8 * rates[n, b][node])
    return overhead, rates


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("endpoint_a")
    parser.add_argument("endpoint_b")
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--policy", choices=("gpu_count", "compute", "adjusted"), default="adjusted"
    )
    parser.add_argument(
        "--dispatch-from", type=Path, help="Frozen benchmark observations"
    )
    parser.add_argument(
        "--request",
        type=Path,
        help="JSON completions request with a batch of token ID lists",
    )
    args = parser.parse_args()
    if bool(args.dispatch_from) != bool(args.request):
        parser.error("--dispatch-from and --request must be supplied together")
    urls = dict(a=args.endpoint_a, b=args.endpoint_b)
    cells = [(n, b) for n in (32, 512) for b in (1, 4)]
    if args.dispatch_from:
        if args.output.resolve() in (
            args.dispatch_from.resolve(),
            args.request.resolve(),
        ):
            parser.error("Use a separate output path for the response")
        body = json.loads(args.request.read_text())
        prompts = body["prompt"]
        if (
            not isinstance(prompts, list)
            or not prompts
            or any(
                not isinstance(row, list)
                or not row
                or any(type(token) is not int for token in row)
                for row in prompts
            )
        ):
            parser.error("Provide nonempty lists of token IDs")
        shape = (len(prompts[0]), len(prompts))
        if shape not in cells or any(len(row) != shape[0] for row in prompts):
            parser.error("No calibrated profile for this batch shape")
        if body.get("model") != MODEL:
            parser.error("Model differs from the calibration")
        overhead, rates = fit_profiles(
            json.loads(args.dispatch_from.read_text()), [shape], urls
        )
        node = select_endpoint(
            args.policy, rates[shape], overhead[shape], body["max_tokens"]
        )
        reply, elapsed = request(urls[node], "/v1/completions", body)
        args.output.write_text(
            json.dumps(dict(endpoint=node, seconds=elapsed, reply=reply), indent=2)
        )
        return
    rng = random.Random(43)
    overhead, rates, rows = {}, {}, []
    for phase, blocks in (("warmup", 1), ("fit", 4), ("holdout", 6)):
        for block in range(blocks):
            rng.shuffle(cells)
            for n, b in cells:
                for out in (8, 64):
                    scores = rates.get((n, b), {})
                    choices = (
                        {
                            p: select_endpoint(p, scores, overhead[(n, b)], out)
                            for p in ("gpu_count", "compute", "adjusted")
                        }
                        if phase == "holdout"
                        else {}
                    )
                    order = sorted(urls)
                    if (block + n + b + out) % 2:
                        order.reverse()
                    body = dict(
                        model=MODEL,
                        prompt=[
                            [100 + (block + j) % 200 for j in range(n)]
                            for _ in range(b)
                        ],
                        max_tokens=out,
                        min_tokens=out,
                        ignore_eos=True,
                        temperature=0,
                    )
                    times = {}
                    errors = {}
                    for node in order:
                        try:
                            reply, latency = request(
                                urls[node], "/v1/completions", body
                            )
                        except OSError as exc:
                            if phase != "holdout":
                                raise
                            errors[node] = str(exc)
                            continue
                        if (
                            reply["usage"]["completion_tokens"] != b * out
                            or reply["usage"]["prompt_tokens"] != b * n
                        ):
                            raise RuntimeError("Unexpected token counts")
                        times[node] = latency
                    rows.append(
                        dict(
                            phase=phase,
                            block=block,
                            input=n,
                            batch=b,
                            output=out,
                            routes=choices,
                            times=times,
                            errors=errors,
                            selected=choices.get(args.policy),
                        )
                    )
            args.output.write_text(json.dumps(rows, indent=2))
            print(phase, block, flush=True)
        if phase == "fit":
            overhead, rates = fit_profiles(rows, cells, urls)


if __name__ == "__main__":
    main()
