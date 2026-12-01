"""Paired concurrent requests. Run once per client location for each block."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from itertools import product
import json
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "nrp-warm-curves"))
from run import INPUTS, OUTPUTS, MODEL, request


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("client", choices=("a10", "a40"))
    parser.add_argument("remote")
    parser.add_argument("block", type=int)
    args = parser.parse_args()
    urls = {args.client: "http://127.0.0.1:8000",
            ("a40" if args.client == "a10" else "a10"): args.remote}
    source = ("The researchers measured the temperature at noon and repeated the observation "
              "after sunset. The report compares the observations from both sites. ") * 140
    tokens = request(urls[args.client], "/tokenize", {"model": MODEL, "prompt": source})[0]["tokens"]
    cells = list(product(INPUTS, OUTPUTS))
    random.Random(1130 + args.block).shuffle(cells)
    with ThreadPoolExecutor(2) as pool:
        for n, m in cells:
            prompt = tokens[args.block + 1:args.block + 1 + n]
            body = dict(model=MODEL, prompt=prompt, temperature=0, max_tokens=m, min_tokens=m,
                        ignore_eos=True, stream=False)
            start = time.time()
            jobs = {node: pool.submit(request, url, "/v1/completions", body) for node, url in urls.items()}
            observations = {}
            for node, job in jobs.items():
                reply, elapsed = job.result()
                usage = reply["usage"]
                if (usage["prompt_tokens"], usage["completion_tokens"]) != (n, m):
                    raise RuntimeError(f"Unexpected token counts: {usage}")
                observations[node] = elapsed
            print(json.dumps(dict(client=args.client, block=args.block, input=n, output=m,
                                  start=start, end=time.time(), latency=observations)), flush=True)


if __name__ == "__main__":
    main()
