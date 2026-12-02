"""Check request pairing and report the signed and absolute block differences."""

import json
import sys
from pathlib import Path
from statistics import mean, median

data = json.loads(Path(sys.argv[1]).read_text())
assert data["shutdown"] == "closed" and len(data["runs"]) == 8
ids = {row["target"] for row in data["warmup"]}
assert len(ids) == 2
deltas = []
for block in range(4):
    a, b = data["runs"][2 * block : 2 * block + 2]
    assert (a["block"], b["block"], a["repeat"], b["repeat"]) == (block, block, 0, 1)
    assert len(a["rows"]) == len(b["rows"]) == 12
    for x, y in zip(a["rows"], b["rows"]):
        for key in ("index", "offset_s", "output", "target", "observed"):
            assert x[key] == y[key], (block, key)
        assert all(
            x["usage"][key] == y["usage"][key]
            for key in ("prompt_tokens", "completion_tokens")
        )
        assert x["target"] == x["observed"] and x["target"] in ids
    first, second = [mean(row["jct_s"] for row in run["rows"]) for run in (a, b)]
    deltas.append(second - first)
    print(block, round(first, 4), round(second, 4), round((second - first) * 1000, 1))
print("Mean signed difference (ms)", 1000 * mean(deltas))
print("Median absolute block difference (ms)", 1000 * median(map(abs, deltas)))
