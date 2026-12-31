"""Measure wait overlapping a full per-worker HTTP executor from saved pass timestamps."""
from collections import defaultdict
from statistics import mean


def diagnose(run, cap):
    rows = run["rows"]
    if not rows or cap < 1 or any(r["status"] != "ok" for r in rows):
        raise ValueError("complete successful pass and positive cap required")
    events = defaultdict(list)
    for r in rows:
        if not r["offset_s"] <= r["submit_s"] <= r["dispatch_s"] <= r["finish_s"]:
            raise ValueError("inconsistent timestamps")
        events[r["lane"]].extend([(r["dispatch_s"], 1), (r["finish_s"], -1)])
    full = defaultdict(list)
    for lane, changes in events.items():
        active = 0
        for t, change in sorted(changes):
            if active >= cap:
                full[lane].append((previous, t))
            active += change
            previous = t

    def overlap(r):
        return sum(max(0, min(b, r["dispatch_s"]) - max(a, r["submit_s"]))
                   for a, b in full[r["lane"]])

    def ms(end, start):
        return 1000 * mean(r[end] - r[start] for r in rows)

    wait = ms("dispatch_s", "submit_s")
    blocked = 1000 * mean(map(overlap, rows))
    return dict(submit_lag_ms=ms("submit_s", "offset_s"), executor_ms=wait,
                full_overlap_ms=blocked, other_executor_ms=wait - blocked,
                after_dispatch_ms=ms("finish_s", "dispatch_s"),
                mean_ms=ms("finish_s", "offset_s"), rps=len(rows) / run["duration_s"])
