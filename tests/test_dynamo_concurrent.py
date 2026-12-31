import unittest
from types import SimpleNamespace
from examples import _concurrent_service as service
from examples import dynamo_policy_compare as exp


class TestConcurrent(unittest.TestCase):
    def setUp(self):
        samples = []
        for level in service.LEVELS:
            for i in range(3):
                rows = []
                for lane in range(2):
                    rps = min(level, (4, 8)[lane])
                    for length in (16, 64):
                        rows.append(dict(status="ok", output=length, lane=lane, dispatch_s=0,
                                         finish_s=2/rps, http_ms=level*10+length))
                samples.append(dict(rows=rows, level=level))
        self.cal = dict(service.profile(samples, [16, 64]), endpoint_ms=[12, 0], near_ms=12)

    def test_shape_and_throughput_knee(self):
        self.assertEqual(self.cal["service_slots"], [4, 8])
        self.assertAlmostEqual(service.estimate(self.cal["curves"][0], 16, 2), 36)
        self.assertEqual(service.estimate(self.cal["curves"][1], 64, 32), 384)
        with self.assertRaises(ValueError):
            service.estimate(self.cal["curves"][1], 16, 33)

    def test_client_cap_independence_and_idle_recovery(self):
        args = SimpleNamespace(requests=32, outputs=[16, 64], rates=[1000], blocks=1,
                               seed=1, inflight=32)
        plans = lambda: list(exp.plans(args, [11, 12], self.cal))
        high = plans()
        args.inflight = 4
        self.assertEqual(plans(), high)
        rr = dict(high[0][2])["round_robin"]
        self.assertEqual(rr[0]["queue_est_ms"], [0, 0])
        self.assertEqual(rr[8]["queue_est_ms"][1], 0)
        self.assertGreater(rr[8]["queue_est_ms"][0], 0)
        args.rates = [1]
        for _, rows in plans()[0][2]:
            self.assertTrue(all(r["queue_est_ms"] == [0, 0] for r in rows))

    def test_no_fake_backlog_on_simultaneous_departures(self):
        for curve in self.cal["curves"]:
            for point in curve:
                point["service_ms"] = {"16": 50}
        trace = [dict(index=i, offset_s=0, output=16) for i in range(10)]
        r = exp.route(trace, "round_robin", [11, 12], self.cal, 32)
        self.assertEqual(r[8]["queue_est_ms"], [50, 0])
        self.assertEqual(r[8]["active_est"], [1, 5])


    def test_json_profile_validation(self):
        self.cal["compute_ms"] = {"16": [1, 1], "64": [2, 2]}
        exp.validate_calibration(self.cal, [16, 64])
        self.cal["curves"][1][0]["service_ms"]["16"] = float("nan")
        with self.assertRaises(ValueError):
            exp.validate_calibration(self.cal, [16, 64])
