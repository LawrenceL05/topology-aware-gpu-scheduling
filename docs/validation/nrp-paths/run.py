"""Split Qwen prefill between its transformer and output projection over TCP."""

import argparse
import json
import os
import random
import socket
import struct
import subprocess
import time
from contextlib import closing
from pathlib import Path

import torch
from huggingface_hub import hf_hub_download
from safetensors import safe_open

MODEL = "Qwen/Qwen3-0.6B"
REV = "c1899de289a04d12100db370d81485cdf75e47ca"


def exact(sock, n):
    data = bytearray()
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise EOFError("Connection closed during frame")
        data.extend(chunk)
    return data


def identity():
    return dict(
        pod=socket.gethostname(),
        host=os.environ["PHYSICAL_HOST"],
        gpu=subprocess.check_output(
            ["nvidia-smi", "--query-gpu=name,uuid", "--format=csv,noheader"], text=True
        ).strip(),
    )


def serve():
    weights = hf_hub_download(MODEL, "model.safetensors", revision=REV)
    with safe_open(weights, framework="pt") as f:
        key = (
            "lm_head.weight"
            if "lm_head.weight" in f.keys()
            else "model.embed_tokens.weight"
        )
        weight = f.get_tensor(key).to("cuda", torch.float16)
    with socket.create_server(("", 19444)) as server:
        print("READY", flush=True)
        while True:
            conn, _ = server.accept()
            with conn:
                conn.settimeout(120)
                n, width = struct.unpack("!II", exact(conn, 8))
                if width != weight.shape[1] or not 1 <= n <= 512:
                    raise ValueError("Invalid activation shape")
                x = (
                    torch.frombuffer(exact(conn, 2 * n * width), dtype=torch.float16)
                    .reshape(n, width)
                    .cuda()
                )
                ids = (x @ weight.T).argmax(-1).tolist()
                reply = json.dumps(dict(identity=identity_cache, ids=ids)).encode()
                conn.sendall(struct.pack("!I", len(reply)) + reply)


def bench(near, far, output):
    from transformers import AutoModel

    model = (
        AutoModel.from_pretrained(
            MODEL, revision=REV, torch_dtype=torch.float16, attn_implementation="eager"
        )
        .eval()
        .cuda()
    )
    rows = []
    receiver = None
    rng = random.Random(44)
    for block in range(-1, 8):
        for n in (32, 256, 512):
            tokens = torch.tensor(
                [[1 + (j + block + 2) % 1000 for j in range(n)]], device="cuda"
            )
            paths = [("near", near), ("far", far)]
            rng.shuffle(paths)
            expected = None
            for label, host in paths:
                start = time.perf_counter()
                with torch.inference_mode():
                    h = model(tokens, use_cache=False).last_hidden_state[0].cpu()
                payload = h.numpy().tobytes()
                wire = time.perf_counter()
                with closing(socket.create_connection((host, 19445), timeout=120)) as s:
                    s.sendall(struct.pack("!II", *h.shape) + payload)
                    reply = json.loads(exact(s, struct.unpack("!I", exact(s, 4))[0]))
                end = time.perf_counter()
                target = reply["identity"]
                if receiver is None:
                    receiver = target
                if target != receiver or target["host"] == identity_cache["host"]:
                    raise ValueError(
                        "Expected the same remote physical GPU on both routes"
                    )
                if expected is not None and reply["ids"] != expected:
                    raise ValueError("Output mismatch")
                expected = reply["ids"]
                rows.append(
                    dict(
                        block=block,
                        tokens=n,
                        path=label,
                        target=target,
                        activation_bytes=len(payload),
                        jct_s=end - start,
                        remote_phase_s=end - wire,
                    )
                )
        output.write_text(
            json.dumps(
                dict(model=MODEL, revision=REV, source=identity_cache, rows=rows),
                indent=2,
            )
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--serve", action="store_true")
    p.add_argument("--near")
    p.add_argument("--far")
    p.add_argument("--output", type=Path, default=Path("/tmp/paths.json"))
    args = p.parse_args()
    identity_cache = identity()
    if args.serve:
        serve()
    else:
        bench(args.near, args.far, args.output)
