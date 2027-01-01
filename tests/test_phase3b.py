from collections import Counter
import unittest

from examples.phase3b import errors, plan, replay


class OfflineScreen(unittest.TestCase):
    def test_orders(self):
        design = list(plan())
        self.assertEqual(len(design), 144)
        positions = Counter((r["delay_ms"],r["condition"]) for r in design)
        self.assertEqual(set(positions.values()), {16})
        for i in range(0,len(design),8):
            cell = design[i:i+8]
            self.assertEqual(len({(r["allocation"],r["trace_seed"],r["delay_ms"]) for r in cell}),1)
            self.assertIn("".join(r["policy"] for r in cell), ("ABBABAAB","BAABABBA"))

    def test_queue_prediction_uses_decision_clock(self):
        r = dict(decision_s=.5, dispatch_s=.625, lane=1, queue_est_ms=[12,0],
                 compute_ms=[3,5],http_ms=7)
        v = errors([r])
        self.assertEqual(v["wait_mae_ms"],125)
        self.assertEqual(v["http_mae_ms"],2)
        self.assertEqual(v["missed_10ms"],1)

    def test_simulated_backlog_and_zero_control(self):
        curve = [dict(level=k,service_ms={"16":100, "64":100}) for k in (1,32)]
        cal = dict(curves=[curve,curve])
        rows = [dict(index=i,offset_s=0,output=16,http_ms=100,scored=True,status="ok")
                for i in range(128)]
        a = replay(rows,cal,0,False)
        self.assertEqual(a,replay(rows,cal,0,True))
        self.assertEqual(a["wait_ms"],50)
        self.assertEqual(a["mean_ms"],150)
        self.assertGreater(replay(rows,cal,12,False)["penalty_ms"],0)
        self.assertNotIn("lane",rows[0])
