"""Summarize the live, paired path-cost comparison. Times in seconds."""

import json
import sys
from pathlib import Path
from statistics import mean

for file in sys.argv[1:]:
    data = json.loads(Path(file).read_text())
    pairs = []
    print(data["client"], "path increments (s)", data["path_s"])
    for block in range(4):
        runs = [r for r in data["runs"] if r["block"] == block]
        assert [r["enabled"] for r in runs] == (
            [False, True] if block % 2 == 0 else [True, False]
        )
        off, on = sorted(runs, key=lambda r: r["enabled"])
        assert len(off["rows"]) == len(on["rows"]) == 16
        matched = list(zip(off["rows"], on["rows"], strict=True))
        for a, b in matched:
            assert all(a[k] == b[k] for k in ("index", "shape", "offset_s"))
        pairs.extend(matched)
        success = [(a, b) for a, b in matched if not (a["error"] or b["error"])]
        print(
            "block",
            block,
            "successful pairs",
            len(success),
            "mean JCT delta ms",
            mean((b["jct_s"] - a["jct_s"]) * 1000 for a, b in success)
            if success
            else None,
        )
    for shape in [None] + sorted({tuple(a["shape"]) for a, b in pairs}):
        group = [
            (a, b) for a, b in pairs if shape is None or tuple(a["shape"]) == shape
        ]
        success = [(a, b) for a, b in group if not (a["error"] or b["error"])]
        print(
            shape or "all",
            "changed",
            sum(a["node"] != b["node"] for a, b in group),
            "failures off/on",
            sum(bool(a["error"]) for a, b in group),
            sum(bool(b["error"]) for a, b in group),
        )
        if success:
            for metric in ("queue_s", "jct_s"):
                print(
                    metric,
                    "off/on",
                    *(round(mean(p[i][metric] for p in success), 5) for i in (0, 1)),
                )
