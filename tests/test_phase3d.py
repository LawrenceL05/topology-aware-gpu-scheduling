import unittest

from examples._feedback import Router
from examples.phase3d import design, trace


class Controls(unittest.TestCase):
    def test_balanced_order(self):
        cells = list(design())
        self.assertEqual(len(cells), 16)
        for part in (cells[:4], cells[4:8], cells[8:]):
            self.assertEqual(part, part[::-1])
            self.assertTrue(all(part.count(x)==2 for x in part))

    def test_swap_preserves_shape_and_arrival(self):
        rows = [dict(lane=i%2, index=i, offset_s=i, prompt="x", output=16, scored=False)
                for i in range(6)]
        normal = trace(rows,[10,11],"fixed",0)
        swap = trace(rows,[10,11],"fixed",1)
        for a,b in zip(normal,swap):
            self.assertEqual(a, dict(b,lane=1-b["lane"],target=21-b["target"]))
        long = trace(rows,[10,11],"shape",64)
        self.assertEqual([x["output"] for x in long], [64]*6)
        self.assertEqual(sum(x["scored"] for x in long),1)
        self.assertEqual(rows[0]["output"],16)

    def test_equal_token_load(self):
        rows = [dict(index=i, prompt=str(i), offset_s=i/91.2) for i in range(1824)]
        for n in (16,64):
            plan = trace(rows,[10,11],"equal",n)
            self.assertEqual(sum(r["output"] for r in plan),29184)
            self.assertEqual(sum(r["output"] for r in plan if r["scored"]),21888)
            self.assertEqual(sum(r["lane"] for r in plan),len(plan)//2)

    def test_alpha_bounds_and_exact_update(self):
        curve = [dict(level=n,service_ms={"16":100,"64":400}) for n in (1,32)]
        cal = dict(curves=[curve,curve],endpoint_ms=[0,0])
        for a in (-1,1.01,float("nan")):
            with self.assertRaises(ValueError):
                Router([10,11],cal,False,alpha=a)
        for a in (0,.025,.1,.3,1):
            router = Router([10,11],cal,True,alpha=a)
            row = dict(index=0,output=16)
            router.assign(row,0)
            router.dispatch(row,0)
            router.complete(row,dict(status="ok",http_ms=500))
            self.assertAlmostEqual(router.ratio[0][16],1+a)
            self.assertEqual(router.counts(),[0,0])
