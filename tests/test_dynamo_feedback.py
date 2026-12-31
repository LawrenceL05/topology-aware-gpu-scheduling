from collections import Counter
from itertools import permutations
from types import SimpleNamespace
from unittest import TestCase, mock
from examples import _feedback as fb


def profile():
    curve = [dict(level=k,service_ms={"16":10., "64":40.}) for k in (1,4,8,16,32)]
    return dict(curves=[curve,curve],endpoint_ms=[12,0])


class Feedback(TestCase):
    def test_balance(self):
        for cell in fb.CELLS:
            orders = [order for _,c,order in fb.schedule(9) if c==cell]
            self.assertEqual(len(orders),6)
            for column in zip(*orders):
                self.assertEqual(set(column),set(fb.POLICIES))
            self.assertEqual(Counter(pair for o in orders for pair in zip(o,o[1:])),
                             Counter(permutations(fb.POLICIES,2)))

    def test_live(self):
        router = fb.Router([100,101],profile(),False,1)
        a,b,c,d = [dict(index=i,output=16) for i in range(4)]
        router.assign(a,0)
        router.dispatch(a,0)
        router.assign(b,.001)
        router.assign(c,.002)
        self.assertEqual(c["queue_est_ms"],[8,10])
        self.assertEqual(c["token_work"],[16,16])
        self.assertEqual(router.counts(),[2,1])
        router.complete(a,dict(status="ok",http_ms=20,added_ms=12))
        router.assign(d,.003)
        self.assertEqual(d["compute_ms"],[11,10])
        self.assertEqual(d["lane"],1)

    def test_endpoint(self):
        row=dict(index=0,output=16)
        fb.Router([100,101],profile(),True).assign(row,0)
        self.assertEqual(row["lane"],1)
        self.assertEqual(row["compute_choice"],0)

    def test_drain(self):
        idle=[dict(num_requests_running=0,num_requests_waiting=0)]*2
        busy=[dict(num_requests_running=1,num_requests_waiting=0)]*2
        with mock.patch.object(fb.time,"sleep"):
            probe=mock.Mock(side_effect=[idle,busy,idle,idle])
            self.assertEqual(fb.drain(probe),[idle,idle])
            self.assertEqual(probe.call_count,4)
            with self.assertRaises(RuntimeError):
                fb.drain(lambda:busy)

    def test_runner(self):
        router=fb.Router([100,101],profile(),True)
        trace=fb.policy.make_trace(100,12,0,1,[100,101],[16,64])
        original=fb.fingerprint(fb.policy.inputs(trace))
        out=fb.run_pass(trace,lambda r,t:dict(status="ok",http_ms=10),inflight=32,
                        request_timeout=2,pass_timeout=3,sample=lambda:[],sample_interval=.1,
                        router=router)
        self.assertEqual(original,fb.fingerprint(fb.policy.inputs(out["rows"])))
        self.assertEqual(out["outstanding"],[0,0])
        self.assertEqual(len(out["rows"]),12)
