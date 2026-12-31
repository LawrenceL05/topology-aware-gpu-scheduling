"""Synthetic timing/HTTP fixtures only: no Dynamo, CUDA, or performance evidence."""

from copy import deepcopy
from io import BytesIO
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from examples import _dynamo_aa as aa
from examples import dynamo_aa_control as driver


def reply(row, timeout=1):
    return dict(status="ok", observed=row["target"],
                usage=dict(prompt_tokens=12, completion_tokens=row["output"]))


def fixture_run(delta=0):
    trace = aa.make_trace(4, 4, 0, 7, [10, 20], [16, 64])
    rows = [dict(**row, **reply(row), submit_s=row["offset_s"], dispatch_s=row["offset_s"],
                 finish_s=row["offset_s"] + 1 + i + delta, client_queue_s=0,
                 jct_s=1 + i + delta) for i, row in enumerate(trace)]
    return dict(trace_sha256=aa.fingerprint(trace), rows=rows, metrics=[],
                peak_client_inflight=[2, 2], duration_s=rows[-1]["finish_s"])


class TraceTests(unittest.TestCase):
    def test_trace_is_fixed_across_repeats_and_rates(self):
        a = aa.make_trace(4, 12, 1, 7, [10, 20], [16, 64])
        self.assertEqual(a, aa.make_trace(4, 12, 1, 7, [10, 20], [16, 64]))
        b = aa.make_trace(8, 12, 1, 7, [10, 20], [16, 64])
        for x, y in zip(a, b):
            self.assertEqual(x["offset_s"], 2 * y["offset_s"])
            for key in ("prompt", "output", "target"):
                self.assertEqual(x[key], y[key])
        self.assertEqual([r["target"] for r in a], [10, 20] * 6)

    def test_concurrent_dispatch_preserves_open_loop_arrivals(self):
        # Four calls must coexist before any is allowed to complete.
        barrier = threading.Barrier(4, timeout=3)
        def send(row, timeout):
            barrier.wait()
            return reply(row)
        trace = aa.make_trace(1000, 4, 0, 7, [10, 20], [16, 64])
        run = aa.run_pass(trace, send, inflight=2, request_timeout=4,
                          pass_timeout=5, sample=lambda: [], sample_interval=0.1)
        self.assertEqual([r["status"] for r in run["rows"]], ["ok"] * 4)
        self.assertEqual(run["peak_client_inflight"], [2, 2])
        self.assertEqual([r["offset_s"] for r in run["rows"]], [0, .001, .002, .003])
        self.assertTrue(all(r["finish_s"] >= r["dispatch_s"] >= r["offset_s"] for r in run["rows"]))

    def test_failures_and_metric_errors_are_retained(self):
        def send(row, timeout):
            if row["index"] == 1:
                raise TimeoutError("fake timeout")
            return reply(row)
        run = aa.run_pass(aa.make_trace(1000, 4, 0, 7, [10, 20], [16, 64]), send,
                          inflight=2, request_timeout=1, pass_timeout=2,
                          sample=Mock(side_effect=ValueError("missing metrics")), sample_interval=.1)
        self.assertEqual(run["rows"][1]["status"], "request_error")
        self.assertIn("fake timeout", run["rows"][1]["error"])
        self.assertEqual(aa.pass_summary(run)["failures"], 1)
        self.assertEqual(run["metrics"][0]["status"], "error")

    def test_deadline_does_not_dispatch_queued_requests(self):
        trace = aa.make_trace(1000, 6, 0, 7, [10, 20], [16, 64])
        def send(row, timeout):
            time.sleep(.04)
            return reply(row)
        run = aa.run_pass(trace, send, inflight=1, request_timeout=1, pass_timeout=.02,
                          sample=lambda: [], sample_interval=.1)
        self.assertTrue(any(r["status"] == "not_dispatched" for r in run["rows"]))
        self.assertTrue(all(r["dispatch_s"] is None for r in run["rows"] if r["status"] == "not_dispatched"))

    def test_interruption_retains_terminal_and_unoffered_rows(self):
        record = {}
        with patch.object(aa.time, "sleep", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                aa.run_pass(aa.make_trace(1, 4, 0, 7, [10, 20], [16, 64]), reply,
                            inflight=2, request_timeout=1, pass_timeout=5,
                            sample=lambda: [], sample_interval=.1, record=record)
        self.assertEqual(len(record["rows"]), 4)
        self.assertEqual(record["rows"][-1]["status"], "not_offered")
        self.assertEqual(aa.pass_summary(record)["requests"], 4)

    def test_summary_uses_nearest_rank_and_suppresses_failed_pairs(self):
        a, b = fixture_run(), fixture_run(.5)
        summary = aa.paired_summary(a, b)
        self.assertEqual(summary["deltas"]["all"], dict(n=4, mean_jct_s=.5, p95_jct_s=.5))
        self.assertEqual(aa.percentile([1, 2, 3, 4]), 4)
        b["rows"][0]["status"] = "invalid_response"
        summary = aa.paired_summary(a, b)
        self.assertFalse(summary["comparable"])
        self.assertIsNone(summary["deltas"])
        self.assertEqual(summary["second"]["failures"], 1)

    def test_pairing_checks_identity_tokens_and_request_shape(self):
        a, b = fixture_run(), fixture_run()
        b["rows"][0]["target"] = 30
        with self.assertRaisesRegex(ValueError, "pairing"):
            aa.paired_summary(a, b)
        b = fixture_run()
        b["rows"][0]["usage"]["prompt_tokens"] += 1
        self.assertFalse(aa.paired_summary(a, b)["comparable"])
        b = fixture_run()
        b["rows"][0]["observed"] = 99
        self.assertFalse(aa.paired_summary(a, b)["comparable"])

    def test_incomplete_and_duplicate_pairs(self):
        run = dict(rate=4, block=0, repeat=0, **fixture_run())
        result = aa.summarize(dict(runs=[run]))
        self.assertFalse(result["pairs"][0]["comparable"])
        self.assertEqual(result["within_allocation_variation"][0]["comparable_blocks"], 0)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            aa.summarize(dict(runs=[run, run]))

    def test_metrics_preserve_series_without_inventing_batching(self):
        text = '# TYPE running gauge\nrunning{worker="a"} 1\nrunning{worker="b"} 1\nrunning_total 100\nbatch 3\nbatch NaN\n'
        self.assertEqual(aa.metric_values(text, "running"), [1, 1])
        self.assertEqual(aa.metric_values(text, "batch"), [3])
        self.assertEqual(aa.metric_values(text, "absent"), [])
        self.assertEqual(aa.metric_values(text, None), [])


class HTTPTests(unittest.TestCase):
    def test_completion_requires_exact_identity_and_valid_text(self):
        row = aa.make_trace(4, 4, 0, 7, [10, 20], [16, 64])[0]
        for observed, content, expected in [(10, "reply", "ok"), ("10", "reply", "ok"),
                                             (10.5, "reply", "invalid_response"),
                                             (10, "  ", "invalid_response")]:
            data = dict(choices=[dict(message=dict(content=content))],
                        nvext=dict(worker_id=dict(decode_worker_id=observed)),
                        usage=dict(prompt_tokens=12, completion_tokens=row["output"]))
            with self.subTest(observed=observed, content=content), \
                    patch.object(aa, "urlopen", return_value=BytesIO(json.dumps(data).encode())):
                self.assertEqual(aa.completion("http://localhost", "test/model", row, 2)["status"], expected)

    def test_real_http_headers_and_worker_mismatch(self):
        requests = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                target = int(self.headers["x-dynamo-worker-instance-id"])
                requests.append((self.path, self.headers["x-dynamo-dp-rank"], body))
                data = json.dumps(dict(choices=[dict(message=dict(content="1 2 3"))],
                                       nvext=dict(worker_id=dict(decode_worker_id=target + 1)),
                                       usage=dict(prompt_tokens=12, completion_tokens=body["max_tokens"]))).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            row = aa.make_trace(4, 4, 0, 7, [10, 20], [16, 64])[0]
            result = aa.completion(f"http://127.0.0.1:{server.server_port}", "test/model", row, 2)
            self.assertEqual(result["status"], "invalid_response")
            self.assertEqual(result["observed"], 11)
            self.assertEqual(requests[0][0:2], ("/v1/chat/completions", "0"))
            self.assertEqual(requests[0][2]["messages"][0]["content"], row["prompt"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


class DriverTests(unittest.TestCase):
    def args(self, output="unused.json"):
        return driver.parser().parse_args(["--plan-only", "--output", str(output),
                                           "--allocation-id", "test", "--rates", "4", "8",
                                           "--requests", "4", "--blocks", "2"])

    def test_invalid_experiment_configuration(self):
        for key, value in [("rates", [float("nan"), 4]), ("rates", [4, 4]),
                           ("requests", 5), ("inflight", 1), ("blocks", 1),
                           ("outputs", [16, 16]), ("pass_timeout", .1),
                           ("request_timeout", float("inf")), ("batch_size_metric", "batch")]:
            with self.subTest(key=key, value=value):
                args = self.args()
                setattr(args, key, value)
                with self.assertRaises(ValueError):
                    driver.validate(args)

    def test_plan_only_is_offline_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "plan.json"
            argv = ["--plan-only", "--output", str(path), "--allocation-id", "test", "--rates", "4", "8"]
            with patch.object(driver, "live", side_effect=AssertionError("live called")):
                self.assertEqual(driver.main(argv), 0)
            data = json.loads(path.read_text())
            self.assertEqual(data["status"], "planned")
            self.assertEqual(data["runs"], [])
            self.assertFalse(data["hardware_validated"])
            with self.assertRaises(SystemExit):
                driver.main(argv)
            self.assertEqual(json.loads(path.read_text()), data)

    def test_startup_error_persists_failed_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "failed.json"
            with patch.object(driver, "live", side_effect=RuntimeError("startup failed")):
                code = driver.main(["--run", "--output", str(path), "--allocation-id", "test", "--rates", "4", "8"])
            self.assertEqual(code, 1)
            self.assertEqual(json.loads(path.read_text())["status"], "failed")
            self.assertIn("startup failed", json.loads(path.read_text())["error"])

    def test_failed_pass_checkpoint_prevents_next_repeat(self):
        report = dict(warmup=[], runs=[])
        run = fixture_run()
        run["rows"][0]["status"] = "request_error"
        snapshots = []
        def populate(*args, **kwargs):
            kwargs["record"].update(run)
        with patch.object(driver, "run_pass", side_effect=populate) as execute:
            with self.assertRaisesRegex(RuntimeError, "undrained"):
                driver.collect_pairs(self.args(), report, [10, 20], reply, lambda: [],
                                     lambda: snapshots.append(deepcopy(report)))
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(len(snapshots[-1]["runs"]), 1)
        self.assertFalse(snapshots[-1]["summary"]["pairs"][0]["comparable"])
        self.assertEqual(snapshots[-1]["summary"]["pairs"][0]["available_passes"]["0"]["failures"], 1)

    def test_warmup_failure_is_retained(self):
        report = dict(warmup=[], runs=[])
        with self.assertRaisesRegex(RuntimeError, "warmup"):
            driver.collect_pairs(self.args(), report, [10, 20], Mock(side_effect=TimeoutError("warm")),
                                 lambda: [], lambda: None)
        self.assertEqual(report["warmup"][0]["rows"][0]["status"], "request_error")
        self.assertEqual(report["runs"], [])

    def test_complete_cpu_orchestration_has_two_passes_per_load_block(self):
        args = self.args()
        args.rates = [1000, 2000]
        report = dict(warmup=[], runs=[])
        driver.collect_pairs(args, report, [10, 20], reply, lambda: [], lambda: None)
        self.assertEqual(len(report["runs"]), 8)
        self.assertEqual(len(report["warmup"]), 4)
        summary = aa.summarize(report)
        self.assertTrue(all(p["comparable"] for p in summary["pairs"]))
        self.assertEqual([p["comparable_blocks"] for p in summary["within_allocation_variation"]], [2, 2])

    def test_single_gpu_reserves_one_worker(self):
        import topology_scheduler
        rows = [dict(worker_ids_hex=[hex(i)[2:]], metrics="", versions={}) for i in (10,)]
        probe = Mock()
        ray = SimpleNamespace(init=Mock(), shutdown=Mock(), __version__="2.55.0",
                              remote=Mock(return_value=Mock(return_value=probe)),
                              get=Mock(return_value=rows), cancel=Mock())
        service = Mock()
        service.records = [dict(node_id="node-a", gpu_ids=[0])]
        service.status.return_value = dict(state="closed")
        report = {}
        with patch.dict(sys.modules, {"ray": ray, "ray.util.scheduling_strategies": SimpleNamespace(
                NodeAffinitySchedulingStrategy=Mock())}), patch.object(driver.sys, "platform", "linux"), \
                patch.dict(driver.os.environ, ETCD_ENDPOINTS="http://localhost:2379", NATS_SERVER="nats://localhost:4222"), \
                patch.object(topology_scheduler, "DynamoService", return_value=service), \
                patch.object(driver, "collect_pairs") as collect:
            args = self.args()
            args.single_gpu = True
            driver.live(args, report, lambda: None)
        self.assertEqual(report["targets"], [10])
        self.assertEqual(report["status"], "completed")
        self.assertEqual(collect.call_args.args[2], [10])
        service.close.assert_called_once()
        ray.shutdown.assert_called_once()

    def test_single_gpu_pairs(self):
        args = self.args()
        args.single_gpu = True
        args.rates = [1000, 2000]
        report = dict(warmup=[], runs=[])
        driver.collect_pairs(args, report, [10], reply, lambda: [], lambda: None)
        self.assertEqual(len(report["runs"]), 8)
        for run in report["runs"]:
            self.assertEqual(len(run["peak_client_inflight"]), 1)
            self.assertEqual({(r["target"], r["lane"]) for r in run["rows"]}, {(10, 0)})
        for rate in aa.summarize(report)["within_allocation_variation"]:
            self.assertEqual(rate["comparable_blocks"], 2)
        with self.assertRaises(ValueError):
            aa.make_trace(1, 4, 0, 7, [10, 20], [16, 64], single_gpu=True)

    def test_live_success_stops_owned_service_and_keeps_identity(self):
        import topology_scheduler
        rows = [dict(worker_ids_hex=[hex(i)[2:]], metrics="", versions={}) for i in (10, 20)]
        probe = Mock()
        ray = SimpleNamespace(init=Mock(), shutdown=Mock(), __version__="2.55.0",
                              remote=Mock(return_value=Mock(return_value=probe)),
                              get=Mock(return_value=rows), cancel=Mock())
        service = Mock()
        service.records = [dict(node_id="node-a"), dict(node_id="node-b")]
        service.status.return_value = dict(state="closed")
        report = {}
        with patch.dict(sys.modules, {"ray": ray, "ray.util.scheduling_strategies": SimpleNamespace(
                NodeAffinitySchedulingStrategy=Mock())}), patch.object(driver.sys, "platform", "linux"), \
                patch.dict(driver.os.environ, ETCD_ENDPOINTS="http://localhost:2379", NATS_SERVER="nats://localhost:4222"), \
                patch.object(topology_scheduler, "DynamoService", return_value=service), \
                patch.object(driver, "collect_pairs") as collect:
            driver.live(self.args(), report, lambda: None)
        self.assertEqual(report["targets"], [10, 20])
        self.assertEqual(report["status"], "completed")
        self.assertEqual(collect.call_args.args[2], [10, 20])
        service.close.assert_called_once()
        ray.shutdown.assert_called_once()

    def test_live_cleanup_preserves_primary_error(self):
        import topology_scheduler
        ray = SimpleNamespace(init=Mock(), shutdown=Mock(), __version__="2.55.0")
        service = Mock()
        service.start.side_effect = RuntimeError("primary startup error")
        service.close.side_effect = RuntimeError("cleanup error")
        service.status.return_value = dict(state="cleanup_failed")
        report = {}
        with patch.dict(sys.modules, {"ray": ray, "ray.util.scheduling_strategies": SimpleNamespace(
                NodeAffinitySchedulingStrategy=Mock())}), patch.object(driver.sys, "platform", "linux"), \
                patch.dict(driver.os.environ, ETCD_ENDPOINTS="http://localhost:2379", NATS_SERVER="nats://localhost:4222"), \
                patch.object(topology_scheduler, "DynamoService", return_value=service):
            with self.assertRaisesRegex(RuntimeError, "primary startup"):
                driver.live(self.args(), report, lambda: None)
        service.close.assert_called_once()
        ray.shutdown.assert_called_once()
        self.assertIn("cleanup error", report["cleanup_error"])
        self.assertEqual(report["shutdown"]["state"], "cleanup_failed")


if __name__ == "__main__":
    unittest.main()
