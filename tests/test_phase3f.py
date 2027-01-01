import unittest
from examples.phase3f import decision, design, select, LOADS


class Phase3F(unittest.TestCase):
    def test_order_and_workers(self):
        first = list(design(0))
        second = list(design(1))[::-1]
        for (p,a,x),(q,b,y) in zip(first,second):
            self.assertEqual(p,q)
            self.assertNotEqual(a,b)
            self.assertNotEqual(x,y)
        self.assertEqual(list(design(2,90)),list(design(3,90))[::-1])

    def test_live_load_and_capacity(self):
        from examples._feedback import zero_schedule
        from examples.phase3f_results import guard
        for load in LOADS:
            self.assertEqual(next(zero_schedule(load))[1],(load,0))
        self.assertEqual(next(zero_schedule())[1],(95,0))
        with self.assertRaises(ValueError):
            next(zero_schedule(55))
        before = dict(passed="True",closed="100",rate="90",p95="1100")
        self.assertTrue(guard(before,before))
        self.assertFalse(guard(before,dict(before,rate="101")))
        self.assertFalse(guard(before,dict(before,p95="1201")))

    def rows(self, gap):
        return [dict(policy=k,digest="same",jct_ms=100+(gap if k=="B" else 0),queue_ms=1)
                for k in "ABBABAAB"]

    def test_both_gates(self):
        self.assertTrue(decision(self.rows(6))["passed"])
        self.assertFalse(decision(self.rows(-6.001))["passed"])
        r = self.rows(0)
        r[1]["jct_ms"] += 7
        r[2]["jct_ms"] -= 7
        self.assertFalse(decision(r)["passed"])
        r[2]["digest"] = "other"
        with self.assertRaises(ValueError):
            decision(r)

    def test_highest_and_no_candidate(self):
        rows = [dict(r,load=p) for p in LOADS for r in self.rows(7 if p==95 else 1)]
        self.assertEqual(select(rows)[0],90)
        for r in rows:
            r["queue_ms"]=2001
        self.assertIsNone(select(rows)[0])
        with self.assertRaises(ValueError):
            select(rows[:-1])
