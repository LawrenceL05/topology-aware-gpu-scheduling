"""Measure paired nonstreaming completion latency from a single client."""
import argparse
import hashlib
import json
import random
import time
from itertools import product
from pathlib import Path
from urllib.request import Request, urlopen

MODEL = "Qwen/Qwen3-0.6B"
REVISION = "c1899de289a04d12100db370d81485cdf75e47ca"
INPUTS = (32, 128, 512, 2048)
OUTPUTS = (16, 128)
BLOCKS = 10


def request(base, path, body=None):
    payload = None if body is None else json.dumps(body).encode()
    req = Request(base + path, data=payload, headers={"Content-Type": "application/json"})
    start = time.perf_counter()
    with urlopen(req, timeout=120) as response:
        raw = response.read()
    return json.loads(raw), time.perf_counter() - start


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("local_url")
    parser.add_argument("remote_url")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    urls = {"local": args.local_url, "remote": args.remote_url}
    for url in urls.values():
        available, _ = request(url, "/v1/models")
        if MODEL not in {x["id"] for x in available["data"]}:
            raise ValueError("Expected model is missing")
    source = ("The researchers measured the temperature at noon and repeated the observation "
              "after sunset. The report compares the observations from both sites. ") * 140
    tokens = request(args.local_url, "/tokenize", {"model": MODEL, "prompt": source})[0]["tokens"]
    if len(tokens) < max(INPUTS) + BLOCKS:
        raise ValueError("Insufficient input tokens")
    rng = random.Random(1130)
    records = []
    for block in range(-1, BLOCKS):
        cells = list(product(INPUTS, OUTPUTS))
        rng.shuffle(cells)
        for n, m in cells:
            offset = block + 1
            prompt = tokens[offset:offset + n]
            body = dict(model=MODEL, prompt=prompt, temperature=0, max_tokens=m,
                        min_tokens=m, ignore_eos=True, stream=False)
            order = list(urls)
            if (block + INPUTS.index(n) + OUTPUTS.index(m)) % 2:
                order.reverse()
            for position, node in enumerate(order):
                reply, elapsed = request(urls[node], "/v1/completions", body)
                usage = reply["usage"]
                if usage["prompt_tokens"] != n or usage["completion_tokens"] != m:
                    raise ValueError(f"Unexpected token counts: {usage}")
                records.append(dict(block=block, position=position, node=node, input=n,
                                    output=m, seconds=elapsed, usage=usage,
                                    text_sha256=hashlib.sha256(reply["choices"][0]["text"].encode()).hexdigest()))
        args.output.write_text(json.dumps(dict(model=MODEL, revision=REVISION, records=records), indent=2))
        print("Completed block", block, flush=True)


if __name__ == "__main__":
    main()
