import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, mock

from examples import _sustained_ab as ab


class Sustained(TestCase):
    def test_design(self):
        plan = list(ab.schedule(112))
        self.assertEqual(plan, list(ab.schedule(112)))
        self.assertEqual(len(plan), 54)
        self.assertEqual(len(set(ab.CELLS)), 9)
        for cell in ab.CELLS:
            self.assertEqual(len({order for _, c, order in plan if c == cell}), 6)

    def test_trace(self):
        args = SimpleNamespace(seed=42, outputs=[16, 64])
        trace = ab.workload(args, [10, 11], 0, 40)
        self.assertEqual(len(trace), 1800)
        self.assertEqual([r["index"] for r in trace], list(range(1800)))
        self.assertEqual(sum(r["scored"] for r in trace), 1200)
        self.assertTrue(all(r["scored"] == (r["offset_s"] >= 15) for r in trace))

    def test_pipeline(self):
        def run(trace, send, record, **kwargs):
            for row in trace:
                t = row["offset_s"]
                row.update(submit_s=t, dispatch_s=t, finish_s=t+.01, jct_s=.01,
                           client_queue_s=0, status="ok", added_ms=send(row, 1))
            record.update(rows=trace, metrics=[], duration_s=45, peak_client_inflight=[1, 1])
        with TemporaryDirectory() as tmp, mock.patch.object(ab, "pilot", return_value=8), \
                mock.patch.object(ab, "snapshot", return_value=[]), mock.patch.object(ab, "run_pass", run), \
                mock.patch.object(ab.time, "sleep"):
            args = SimpleNamespace(output=Path(tmp)/"report.json", system_port_base=1,
                                   inflight=32, request_timeout=1, pass_timeout=60,
                                   sample_interval=.2, seed=5, outputs=[16,64])
            d = dict(runs=[], gpu_errors=[])
            ab.experiment(args,d,[1,2],None,lambda: None,dict(compute_ms={"16":[10,12],"64":[40,47]}),
                          lambda fn,r,t,c:c)
            self.assertEqual(len(d["runs"]),162)
            for p in d["runs"]:
                with gzip.open(Path(tmp)/p["file"]) as f:
                    rows = json.load(f)["rows"]
                self.assertTrue(all(r["added_ms"]==p["delay"][r["lane"]] for r in rows))
                self.assertEqual(p["n"],sum(r["scored"] for r in rows))
