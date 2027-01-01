import unittest
from examples.phase3e import SEEDS, design, plan, validate
from examples._dynamo_aa import fingerprint
from examples.dynamo_policy_compare import inputs


class Phase3E(unittest.TestCase):
    def test_paired_design(self):
        cells = list(design())
        self.assertEqual(len(cells),16)
        for seed in SEEDS:
            sequence = [alpha for s,p,alpha in cells if s==seed]
            self.assertEqual(sequence,sequence[::-1])
            self.assertEqual(sequence.count(0),2)
        for p in range(1,5):
            self.assertEqual(sum(a==0 for _,pos,a in cells if pos==p),2)

    def test_seeds_and_balance(self):
        traces = [plan(seed,[1,2],90) for seed in SEEDS]
        self.assertEqual(len({fingerprint(inputs(t)) for t in traces}),4)
        for t in traces:
            self.assertEqual(sum(r["output"]==16 and r["scored"] for r in t),1350)
            self.assertEqual([r["offset_s"] for r in t],[r["offset_s"] for r in traces[0]])

    def test_metrics_and_rejection(self):
        base = plan(154,[1,2],4)
        rows = [dict(r,lane=int(r["output"]==64),status="ok",worker_matched=True,
                     endpoint_ms=[0,0],usage=dict(completion_tokens=r["output"]),
                     compute_choice=int(r["output"]==64), endpoint_choice=int(r["output"]==64),
                     jct_s=.1,client_queue_s=0,http_ms=100) for r in base]
        entry = dict(rows=rows,outstanding=[0,0],duration_s=45)
        stats = validate(entry,base)
        self.assertEqual(stats["specialization_pp"],100)
        self.assertEqual(stats["token_skew_pp"],30)
        rows[0]["endpoint_choice"] ^= 1
        with self.assertRaises(ValueError):
            validate(entry,base)
