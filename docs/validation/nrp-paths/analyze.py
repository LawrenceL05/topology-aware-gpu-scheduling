import json
from pathlib import Path
from statistics import median

data = json.loads(Path(__file__).with_name("results.json").read_text())
rows = [r for r in data["rows"] if r["block"] >= 0]
assert (
    len(rows) == 48 and len({(r["block"], r["path"], r["tokens"]) for r in rows}) == 48
)
print(
    "tokens, activation bytes, source-relay median JCT ms, alternate-relay median JCT ms, paired delta ms"
)
for n in (32, 256, 512):
    by_path = {
        p: {
            r["block"]: 1000 * r["jct_s"]
            for r in rows
            if r["tokens"] == n and r["path"] == p
        }
        for p in ("near", "far")
    }
    assert by_path["near"].keys() == by_path["far"].keys()
    print(
        n,
        next(r["activation_bytes"] for r in rows if r["tokens"] == n),
        round(median(by_path["near"].values()), 2),
        round(median(by_path["far"].values()), 2),
        round(median(by_path["far"][b] - v for b, v in by_path["near"].items()), 2),
    )
