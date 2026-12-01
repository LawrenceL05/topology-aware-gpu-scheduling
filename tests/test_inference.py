import unittest

from topology_scheduler.inference import select_endpoint


class WarmRouteTests(unittest.TestCase):
    def test_short_and_long_fixed_length_jobs(self):
        rates = {"local": 0.02, "remote": 0.01}
        overhead = {"local": 0, "remote": 0.2}
        self.assertEqual(select_endpoint("adjusted", rates, overhead, 5), "local")
        self.assertEqual(select_endpoint("adjusted", rates, overhead, 128), "remote")
        self.assertEqual(select_endpoint("compute", rates, {}, 5), "remote")
        self.assertEqual(select_endpoint("gpu_count", rates, {}, 5), "local")
        with self.assertRaises(ValueError):
            select_endpoint("adjusted", rates, {}, 5)
