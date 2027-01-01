import os
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from deploy.measurement import sitecustomize as hooks
from examples._feedback import zero_schedule, Router


class DiagnosticTests(unittest.TestCase):
    def test_scheduling_progress_and_empty_steps(self):
        class Scheduler:
            running = []
            waiting = []
            def add_request(self, request):
                self.waiting.append(request)
                return 4
            def schedule(self):
                return output

        output = NS(num_scheduled_tokens={}, finished_req_ids=set())
        with patch.object(hooks, "append_batch") as write:
            hooks.instrument_scheduler(NS(Scheduler=Scheduler))
            s = Scheduler()
            self.assertEqual(s.add_request(NS(request_id="private")), 4)
            self.assertIs(s.schedule(), output)
            output.num_scheduled_tokens = {"private": 16}
            self.assertIs(s.schedule(), output)
            output.num_scheduled_tokens = {}
            output.finished_req_ids.add("private")
            s.schedule()
            lines = [c.args[0] for c in write.call_args_list]
            self.assertNotIn("private", "".join(lines))
            self.assertTrue(lines[1].endswith(",0,1,,\n"))
            self.assertTrue(lines[2].endswith(",1:16,\n"))
            self.assertTrue(lines[3].endswith(",,1\n"))

    def test_worker_preserves_return_and_zero_calls(self):
        class Worker:
            def execute_model(self, scheduler_output, flag):
                return flag

        hooks.instrument(NS(Worker=Worker))
        with patch.dict(os.environ, AA54_DIAGNOSTIC="1"), patch.object(hooks, "append_batch") as write:
            for n in (0, 4):
                out = NS(num_scheduled_tokens={"a":n} if n else {}, total_num_scheduled_tokens=n)
                self.assertEqual(Worker().execute_model(out, flag=7), 7)
                self.assertTrue(write.call_args.args[0].endswith(f",{int(n>0)},{n}\n"))

    def test_balanced_contrasts(self):
        from examples.phase3c_results import contrasts
        # Both halves cancel linear drift, even when the endpoint effect is nonzero.
        result = contrasts([0, 6, 7, 3, 9, 5, 6, 12])
        self.assertEqual(result["endpoint_minus_compute_ms"], 5)
        self.assertEqual(result["mean_repeat_ms"], 1)
        with self.assertRaises(ValueError):
            contrasts([0]*7)

    def test_live_pilot_latency_gate(self):
        from examples import _sustained_ab as ab
        args = NS(inflight=1, phase3c=True, outputs=(16,64), request_timeout=15)
        def measure(delay):
            ticks = [0] + [16,16,16+delay,46]*2
            with patch.object(ab, "ThreadPoolExecutor") as pool, patch.object(ab, "time") as clock:
                pool.return_value.__enter__.return_value.map.side_effect = map
                clock.perf_counter.side_effect = ticks
                return ab.pilot(args, ["x","y"], lambda *_: {"status":"ok"}, [], repetitions=1)
        self.assertAlmostEqual(measure(.1), 2/30)
        with self.assertRaisesRegex(RuntimeError, "p95"):
            measure(1.3)

    def test_schedule_join(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from examples.phase3c_results import scheduler
        with TemporaryDirectory() as root:
            path = Path(root)/"events.csv"
            path.write_text("A,1,2,1\nS,3,4,0,1,,\nS,5,1000001,1,0,1:16,\n"
                            "S,1000002,1000003,1,0,1:1,\n")
            adds, steps, first = scheduler(path)
            self.assertEqual(adds, [1])
            self.assertEqual(len(steps), 3)
            self.assertEqual(first, [(1, 1.0)])

    def test_eight_pass_audit(self):
        import gzip
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from examples.phase3c_results import audit, fingerprint, inputs

        drained = [[dict(num_requests_running=0, num_requests_waiting=0)]*2]*2
        with TemporaryDirectory() as d:
            root = Path(d)
            runs = []
            for i, policy in enumerate(next(zero_schedule())[2]):
                rows = [dict(index=j, offset_s=16+j, prompt="test", output=16, status="ok",
                             worker_matched=True, usage=dict(completion_tokens=16),
                             lane=j, compute_choice=j, endpoint_choice=j, endpoint_ms=[0,0],
                             http_start_ns=1, http_return_ns=2, scored=True, finish_s=17+j,
                             jct_s=.1, client_queue_s=0, http_ms=100) for j in (0,1)]
                entry = dict(policy=policy, rows=rows, metrics=[dict(status="ok")], delay=0,
                             pct=95, block=0, drain=drained, outstanding=[0,0], start_ns=0,
                             cpu_before={}, cpu_after={}, workload_sha256=fingerprint(inputs(rows)))
                name = f"{i}.gz"
                with gzip.open(root/name, "wt") as f:
                    json.dump(entry, f)
                runs.append(dict(policy=policy,file=name))
            replicas = [dict(rank=j, gpu_ids=[j]) for j in (0,1)]
            report = dict(runs=runs, block_rates=[100], post_capacity=100, status="completed",
                          gpu_errors=[], settings=dict(phase3c=True), final_drain=drained,
                          post_drain=drained, reservation=dict(replicas=replicas))
            (root/"report.json").write_text(json.dumps(report))
            (root/"exit-code").write_text("0")
            (root/"run.log").write_text("Capacity p95 ms [120,125]\n"*2)
            (root/"gpu.csv").write_text("ns,index,gpu_pct\n"+"".join(
                f"{k*200000000},{j},85\n" for k in range(75,225) for j in (0,1)))
            (root/"whole.csv").write_text("".join(
                f"1970/01/01 00:00:{k}.000,85,100,{j},1000,900\n"
                for k in range(15,45) for j in (0,1)))
            (root/"aa54-batches.csv").write_text("".join(
                f"{t},{t+1000},1,{j},{18301+j},1,16\n"
                for t in (16000000000,16003000000) for j in (0,1)))
            for j in (0,1):
                (root/f"aa54-sched-{18301+j}-1.csv").write_text(
                    "A,15999000000,15999000001,1\nS,15999000002,15999000003,1,0,1:16,\n")
            with patch("builtins.print"):
                audit(root, root)
            self.assertIn("True", (root/"decision.csv").read_text())
            runs.reverse()
            (root/"report.json").write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "order"):
                audit(root, root)

    def test_priming_covers_both_targets_and_preserves_trace(self):
        from examples._concurrent_service import measure
        args = NS(phase3c=True, outputs=[16,64], seed=54, request_timeout=15)
        report = {}
        measure(args, [41,42], lambda *_: dict(status="ok"), report, lambda: None)
        primed = report["calibration_priming"]
        self.assertEqual(len(primed), 576)
        self.assertEqual(len(report["prime_seconds"]), 3)
        self.assertEqual(len(report["concurrent_calibration"]), 15)
        for group in report["concurrent_calibration"]:
            first = 192 * group["repeat"]
            keys = ("index","target","prompt","output")
            def trace(rows):
                return sorted(tuple(r[k] for k in keys) for r in rows)
            self.assertEqual(trace(group["rows"]), trace(primed[first:first+192]))

    def test_connection_lifecycle(self):
        import csv
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from urllib.request import Request
        from examples._transport import Pool
        with TemporaryDirectory() as tmp, patch("examples._transport.HTTPConnection") as factory:
            path = Path(tmp)/"connections.csv"
            pool = Pool("http://localhost", 1, log=path, max_idle=4)
            conn = factory.return_value
            response = conn.getresponse.return_value.__enter__.return_value
            response.status = 200
            response.read.return_value = b"{}"
            req = Request("http://localhost/", b"do not record")
            with patch("examples._transport.select.select", return_value=([],[],[])):
                pool.post(req, 1)
                pool.post(req, 1)
                conn.returned -= 5
                pool.post(req, 1)
                conn.request.side_effect = BrokenPipeError()
                with self.assertRaises(BrokenPipeError):
                    pool.post(req, 1)
            pool.close()
            with path.open() as f:
                rows = list(csv.DictReader(f))
            self.assertEqual([r["event"] for r in rows],
                             ["new","reuse","expired","new","reuse","failure"])
            self.assertGreaterEqual(float(rows[2]["idle_ms"]), 5000)
            self.assertEqual(rows[-1]["error"], "BrokenPipeError")
            self.assertNotIn("do not record", path.read_text())

    def test_replay_limit(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from examples import _feedback as fb
        with TemporaryDirectory() as root:
            args = NS(seed=54, outputs=[16,64], output=Path(root)/"report.json",
                      inflight=32, sample_interval=2, request_timeout=15, pass_timeout=65)
            def fake(trace, send, **kw):
                for lane in (0,1):
                    self.assertEqual(sum(r["output"]==64 for r in trace[lane::2]),30)
                rows = [dict(r, status="ok", dispatch_s=r["offset_s"]*2,
                             finish_s=r["offset_s"]*2+send) for r in trace]
                kw["record"].update(metrics=[dict(status="ok")], rows=rows)
            with patch.object(fb, "run_pass", fake), patch.object(fb, "drain", return_value=[]):
                report = {}
                self.assertEqual(fb.replay_limit(args,[2,3],.1,None,10,report,"pre"), 5)
                self.assertEqual(report["paced"]["pre"]["closed"], 10)
                with self.assertRaisesRegex(RuntimeError,"1.2s"):
                    fb.replay_limit(args,[2,3],2,None,10,report,"post")

    def test_fixed_controls(self):
        (block, cell, policies), = zero_schedule()
        self.assertEqual((block,cell), (0,(95,0)))
        self.assertEqual([x=="feedback_endpoint" for x in policies],
                         [False,True,True,False,True,False,False,True])
        curve = [dict(level=n,service_ms={"16":100,"64":400}) for n in (1,32)]
        choices = []
        for name in policies:
            router = Router([1,2], dict(curves=[curve,curve],endpoint_ms=[0,0]),
                            name=="feedback_endpoint")
            trace = [dict(index=i,output=16) for i in range(90)]
            for row in trace:
                router.assign(row,0)
                self.assertEqual(row["compute_choice"], row["endpoint_choice"])
            choices.append([r["lane"] for r in trace])
        self.assertTrue(all(x==choices[0] for x in choices))
