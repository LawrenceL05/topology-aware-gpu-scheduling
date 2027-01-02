import unittest
from types import SimpleNamespace
from unittest.mock import patch

from examples import _sustained_ab as ab
from examples.phase3g import ORDER, select, compare


class Warmup(unittest.TestCase):
    def test_fixed_score_window(self):
        for warm in (15,30,60):
            args = SimpleNamespace(capacity_warmup=warm,inflight=1,outputs=[16,64],
                                   request_timeout=15,phase3c=True,probe_log={})
            times = [0]+[1,1,1.5, warm,warm,warm+.2, warm+29,warm+29,warm+30,warm+31]*2
            with patch.object(ab, "ThreadPoolExecutor") as pool, patch.object(ab, "time") as clock:
                pool.return_value.__enter__.return_value.map.side_effect = map
                clock.perf_counter.side_effect = times
                capacity = ab.pilot(args,[1,2],lambda *_:dict(status="ok"),[],repetitions=1)
            self.assertAlmostEqual(capacity,2/30)
            self.assertAlmostEqual(args.probe_log["closed_p95"][0],200)

    def test_worst_drift_and_latency(self):
        base = dict(closed=100,paced=90,p95=1200)
        for changes in (dict(closed=111),dict(paced=80),dict(p95=1201)):
            self.assertFalse(compare(0,1,15,base,dict(base,**changes))["capacity_ok"])
        self.assertTrue(compare(0,1,15,base,dict(base,closed=110,paced=81))["capacity_ok"])

    def test_screen_and_fallback(self):
        rows = [dict(warm=w,worst_pct=d,capacity_ok=True)
                for w,d in zip(ORDER,[9,4,5,3,5,1])]
        self.assertEqual(select(rows),(30,True))
        rows[1]["capacity_ok"]=False
        self.assertEqual(select(rows),(60,True))
        for r in rows:
            r["capacity_ok"]=False
        self.assertEqual(select(rows),(30,False))
        with self.assertRaises(ValueError):
            select(rows[:-1])
