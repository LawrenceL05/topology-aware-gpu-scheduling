import unittest
from types import SimpleNamespace

from examples import dynamo_policy_compare as exp


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.cal = dict(compute_ms={"16": [10, 12], "64": [40, 48]},
                        endpoint_ms=[5, 1], near_ms=2)
        self.args = SimpleNamespace(requests=4, rates=[1000], blocks=2, seed=42,
                                    outputs=[16, 64], inflight=2, request_timeout=1,
                                    pass_timeout=5, sample_interval=0.1)
        self.report = dict(warmup=[], runs=[], comparisons=[], calibration=self.cal)

    def test_ranking_and_queue(self):
        rows = [dict(index=i, output=16, offset_s=i/1000) for i in range(4)]
        def lanes(p):
            return exp.route(rows, p, [10, 20], self.cal, 2)
        self.assertEqual([r["target"] for r in lanes("round_robin")], [10, 20, 10, 20])
        basic = lanes("compute")
        self.assertEqual([r["lane"] for r in basic[:3]], [0, 0, 1])
        self.assertEqual(basic[2]["queue_est_ms"], [8, 0])
        first = lanes("endpoint")[0]
        self.assertEqual(first["target"], 20)
        self.assertTrue(first["near"] and first["flipped"])

    def test_orders_and_replay(self):
        self.args.blocks = 6
        orders = set()
        for _, _, group in exp.plans(self.args, [10, 20], self.cal):
            order = tuple(p for p, _ in group)
            if len(orders) % 2:
                self.assertEqual(order, previous[::-1])
            previous = order
            orders.add(order)
            self.assertEqual(len({exp.fingerprint(exp.inputs(rows)) for _, rows in group}), 1)
        self.assertEqual(len(orders), 6)

    def test_invalid_calibration(self):
        for change in [dict(near_ms=-1), dict(compute_ms={}), dict(endpoint_ms=[1, float("nan")])]:
            with self.assertRaises(ValueError):
                exp.validate_calibration(dict(self.cal, **change), self.args.outputs)

    @staticmethod
    def reply(row, timeout):
        return dict(status="ok", worker_matched=True, observed=row["target"],
                    usage=dict(prompt_tokens=7, completion_tokens=row["output"]))

    def test_cpu_replay_and_summary(self):
        exp.collect(self.args, self.report, [10, 20], self.reply, lambda: [], lambda: None)
        self.assertEqual(len(self.report["comparisons"]), 2)
        self.assertEqual(len(self.report["warmup"][0]["rows"]), 8)
        runs = self.report["runs"][:3]
        for run in runs:
            for row in run["rows"]:
                row["jct_s"] = dict(round_robin=4, compute=3, endpoint=2)[run["policy"]]
        stats = exp.compare(runs)["shapes"]["all"]
        self.assertEqual(stats["policies"]["endpoint"]["mean_normalized_jct"], 0.5)
        self.assertEqual(stats["endpoint_minus_compute_p95_s"], -1)
        self.assertEqual(stats["endpoint_minus_rr_mean_s"], -2)
        self.assertEqual(stats["endpoint_minus_rr_p95_s"], -2)
        self.assertIsNone(exp.compare(runs[:2]))
        row = runs[0]["rows"][0]
        row["observed"] = -1
        self.assertIsNone(exp.compare(runs))
        row["prompt"] = "mismatch"
        with self.assertRaises(ValueError):
            exp.compare(runs)

    def test_failure_stops_next_pass(self):
        def send(row, timeout):
            if "offset_s" in row:
                raise TimeoutError()
            return self.reply(row, timeout)
        with self.assertRaises(RuntimeError):
            exp.collect(self.args, self.report, [10, 20], send, lambda: [], lambda: None)
        self.assertEqual(len(self.report["runs"]), 1)
        self.assertEqual(self.report["runs"][0]["stats"]["failures"], 4)
        self.assertFalse(self.report["comparisons"])
