from types import SimpleNamespace
from unittest import TestCase, mock
from examples import dynamo_live54 as live


class Live54(TestCase):
    def test_controlled_cost_all_policies(self):
        args = SimpleNamespace(blocks=6, rates=[1000, 2000], requests=4, seed=8,
                               outputs=[16, 64], inflight=32, request_timeout=5,
                               pass_timeout=10, sample_interval=.2, system_port_base=1)
        d = dict(runs=[], comparisons=[], warmup=[], gpu_errors=[])
        cal = dict(compute_ms={"16": [10, 12], "64": [40, 47]},
                   endpoint_ms=[12, 0], near_ms=12)

        def send(row, timeout):
            return dict(status="ok", observed=row["target"], worker_matched=True,
                        usage=dict(prompt_tokens=4, completion_tokens=row["output"]))

        with mock.patch.object(live, "snapshot", return_value=[
                dict(request_queue_time_seconds_sum=0, request_queue_time_seconds_count=0)]*2), \
                mock.patch.object(live, "time", wraps=live.time) as clock:
            clock.sleep.return_value = None
            live.replay(args, d, [100, 101], send, lambda: None, cal)
            self.assertEqual(sum(c.args[0] == .012 for c in clock.sleep.call_args_list),
                             sum(r["lane"] == 0 for p in d["runs"] for r in p["rows"]))
        self.assertEqual(len(d["comparisons"]), 12)
        for i in range(0, 48, 4):
            group = d["runs"][i:i+4]
            self.assertEqual(len({p["workload_sha256"] for p in group}), 1)
            self.assertEqual(group[-1]["trace_sha256"], next(
                p["trace_sha256"] for p in group if p["policy"] == "round_robin"))
