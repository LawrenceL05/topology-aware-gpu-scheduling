"""Replay two routing policies using held-out, paired endpoint observations."""
import argparse
import csv
import json
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parent
NODES = ("a10", "a40")


def load(client):
    rows = [json.loads(line) for line in (ROOT / f"{client}.jsonl").read_text().splitlines()]
    expected = {(block, n, m) for block in range(10) for n in (32, 128, 512, 2048) for m in (16, 128)}
    rows = [row for row in rows if row["block"] >= 0]
    keys = {(r["block"], r["input"], r["output"]) for r in rows}
    if keys != expected or len(rows) != len(keys):
        raise ValueError(f"Incomplete or duplicate pairs for {client}")
    for row in rows:
        if row["client"] != client or any(not row["latency"][n] > 0 for n in NODES):
            raise ValueError(f"Invalid observation for {client}")
    return rows


def calibrate(rows):
    service = {}
    penalty = {}
    for node in NODES:
        for row in rows[node]:
            if row["block"] < 5:
                shape = row["input"], row["output"]
                service.setdefault((node, shape), []).append(row["latency"][node])
    service = {key: median(times) for key, times in service.items()}
    for client in NODES:
        for node in NODES:
            residuals = [
                r["latency"][node] - service[node, (r["input"], r["output"])]
                for r in rows[client] if r["block"] < 5
            ]
            penalty[client, node] = 0 if client == node else max(0, median(residuals))
    return service, penalty


def replay(trace, service, penalty, enabled):
    predicted = dict.fromkeys(NODES, 0.)
    actual = dict.fromkeys(NODES, 0.)
    first = trace[0]["start"]
    for r in trace:
        shape = r["input"], r["output"]
        arrival = r["start"] - first
        finish = {
            n: max(arrival, predicted[n]) + service[n, shape] + enabled * penalty[r["client"], n]
            for n in NODES
        }
        node = min(NODES, key=finish.get)
        predicted[node] = finish[node]
        wait = max(0., actual[node] - arrival)
        jct = wait + r["latency"][node]
        actual[node] = arrival + jct
        yield node, wait, jct


def main(output):
    rows = {client: load(client) for client in NODES}
    service, penalty = calibrate(rows)
    print("Incremental path estimates (seconds)", penalty)
    pairs = []
    for client in NODES:
        for block in range(5, 10):
            trace = sorted((r for r in rows[client] if r["block"] == block), key=lambda r: r["start"])
            off = replay(trace, service, penalty, False)
            on = replay(trace, service, penalty, True)
            for r, a, b in zip(trace, off, on, strict=True):
                pairs.append(dict(client=client, block=block, input=r["input"], output=r["output"],
                                  offset_s=r["start"]-trace[0]["start"], off_node=a[0], on_node=b[0],
                                  off_wait_s=a[1], on_wait_s=b[1], off_jct_s=a[2], on_jct_s=b[2]))
    if output:
        with output.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=pairs[0])
            writer.writeheader()
            writer.writerows(pairs)
    for client in NODES:
        group = [r for r in pairs if r["client"] == client]
        changes = sum(r["off_node"] != r["on_node"] for r in group)
        def delta(r):
            return 1000 * (r["on_jct_s"] - r["off_jct_s"])
        blocks = [mean(delta(r) for r in group if r["block"] == i) for i in range(5, 10)]
        print(client, "changed", changes, "of", len(group), "mean delta ms", mean(blocks),
              "block range", min(blocks), max(blocks), "max wait s",
              max(max(r["off_wait_s"], r["on_wait_s"]) for r in group))
        for shape in sorted({(r["input"],r["output"]) for r in group}):
            subset = [r for r in group if (r["input"],r["output"]) == shape]
            print(shape, "mean JCT delta ms", round(mean(map(delta, subset)), 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    main(parser.parse_args().output)
