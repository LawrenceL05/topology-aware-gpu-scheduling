import unittest
from types import SimpleNamespace
from unittest.mock import patch
from examples import _admission_sweep as sweep
from examples._admission import diagnose


class AdmissionTests(unittest.TestCase):
    def test_overlap_uses_same_lane_and_partial_intervals(self):
        def row(lane, start, end):
            return dict(lane=lane, status="ok", offset_s=0, submit_s=0,
                        dispatch_s=start, finish_s=end)
        r = dict(rows=[row(0, 0, 2), row(1, 1, 5), row(0, 3, 4)], duration_s=5)
        self.assertAlmostEqual(diagnose(r, 1)["full_overlap_ms"], 2000 / 3)
        self.assertEqual(diagnose(r, 2)["full_overlap_ms"], 0)

    def test_counters(self):
        def counter(n):
            return dict(request_queue_time_seconds_sum=n / 100,
                        request_queue_time_seconds_count=n)
        a, b = [counter(10)] * 2, [counter(12)] * 2
        self.assertAlmostEqual(sweep.queue_delta(a, b, 4), 10)
        self.assertIsNone(sweep.queue_delta(a, b, 6))
        self.assertIsNone(sweep.queue_delta(b, a, 4))

    def test_reuse_and_balance(self):
        args = SimpleNamespace(rates=[1000, 2000], requests=4, seed=7, outputs=[16, 64],
                               request_timeout=2, pass_timeout=5, sample_interval=.1, system_port_base=1)
        d = dict(warmup=[], runs=[])
        with patch.object(sweep, "sleep"), patch.object(sweep, "snapshot", return_value=[]):
            sweep.collect(args, d, [11, 12], lambda *_: dict(status="ok"), None, lambda: None)
        self.assertEqual(len(d["runs"]), 36)
        for i in range(0, 36, 3):
            group = d["runs"][i:i+3]
            self.assertEqual(len({p["trace_sha256"] for p in group}), 1)
            self.assertEqual([p["cap"] for p in group], list(sweep.ORDERS[i // 6]))
