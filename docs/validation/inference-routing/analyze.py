"""Summarize held-out paired batch completion times against GPU-count placement."""

import argparse
import json
from pathlib import Path
import random
from statistics import mean

parser = argparse.ArgumentParser()
parser.add_argument(
    "results", nargs="?", type=Path, default=Path(__file__).with_name("results.json")
)
rows = json.loads(parser.parse_args().results.read_text())
hold = [r for r in rows if r["phase"] == "holdout"]
if len(hold) != 48:
    raise ValueError("Expected six complete held-out blocks")
print("Endpoint failures", sum(len(r["errors"]) for r in hold))
comparisons = [
    ("gpu_count", "gpu_count"),
    ("compute", "gpu_count"),
    ("adjusted", "gpu_count"),
    ("adjusted", "compute"),
]
for policy, baseline in comparisons:
    by_block = []
    wins = 0
    for block in range(6):
        ratios = []
        for row in hold:
            if row["block"] != block or row["errors"]:
                continue
            chosen = row["times"][row["routes"][policy]]
            ratios.append(chosen / row["times"][row["routes"][baseline]])
            wins += chosen == min(row["times"].values())
        by_block.append(mean(ratios))
    rng = random.Random(43)
    boot = sorted(mean(rng.choices(by_block, k=6)) for _ in range(10000))
    print(
        policy,
        "vs",
        baseline,
        "mean normalized JCT",
        round(mean(by_block), 4),
        "block bootstrap 95% interval",
        round(boot[249], 4),
        round(boot[9749], 4),
        "wins",
        wins,
    )
