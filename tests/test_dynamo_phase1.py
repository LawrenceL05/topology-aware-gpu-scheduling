import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, Mock
from urllib.request import Request

from deploy.measurement import sitecustomize as batches
from examples import _feedback, local_phase1
from examples._transport import Pool
from examples._dynamo_aa import completion, make_trace
from examples.dynamo_live54 import monitor


class PhaseOneTests(unittest.TestCase):
    def test_reuse_across_targets(self):
        with local_phase1.Server(("127.0.0.1", 0), local_phase1.Mock) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f"http://127.0.0.1:{server.server_port}"
            pool = Pool(url, 1)
            try:
                for row in make_trace(10, 4, 0, 54, [1, 2], [16, 64]):
                    reply = completion(url, "mock", row, 3, pool)
                    self.assertEqual(reply["status"], "ok")
                    self.assertEqual(reply["usage"]["completion_tokens"], row["output"])
                self.assertEqual(server.connections, 1)
                with self.assertRaises(ValueError):
                    pool.post(Request("http://example.org/"), 1)
            finally:
                pool.close()
                server.shutdown()
                thread.join()
            self.assertTrue(pool.idle.empty())

    def test_idle_http_expiry(self):
        import select

        class Expiring(local_phase1.Mock):
            timeout = .2

        with local_phase1.Server(("127.0.0.1", 0), Expiring) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f"http://127.0.0.1:{server.server_port}"
            pool = Pool(url, 1)
            try:
                for row in make_trace(10, 4, 0, 54, [1, 2], [16, 64]):
                    self.assertEqual(completion(url, "mock", row, 3, pool)["status"], "ok")
                    conn = pool.idle.get_nowait()
                    pool.idle.put_nowait(conn)
                    self.assertTrue(select.select([conn.sock], [], [], 3)[0])
                self.assertEqual(server.connections, 4)
            finally:
                pool.close()
                server.shutdown()
                thread.join()

    def test_closed_idle_socket_and_no_post_replay(self):
        import socket
        pool = Pool("http://localhost", 1)
        sock, peer = socket.socketpair()
        with sock, peer, patch("examples._transport.HTTPConnection") as factory:
            stale = Mock(sock=sock)
            pool.idle.put_nowait(stale)
            peer.close()
            import select
            self.assertTrue(select.select([sock], [], [], 1)[0])
            fresh = factory.return_value
            fresh.request.side_effect = BrokenPipeError()
            with self.assertRaises(BrokenPipeError):
                pool.post(Request("http://localhost/"), 1)
            stale.close.assert_called_once()
            stale.request.assert_not_called()
            fresh.request.assert_called_once()
            fresh.close.assert_called_once()
            self.assertTrue(pool.idle.empty())

    def test_bad_response_discards_connection(self):
        pool = Pool("http://localhost", 1)
        with patch("examples._transport.HTTPConnection") as factory:
            conn = factory.return_value
            response = conn.getresponse.return_value.__enter__.return_value
            response.status = 503
            with self.assertRaisesRegex(RuntimeError, "503"):
                pool.post(Request("http://localhost/infer", b"{}"), 1)
            conn.request.assert_called_once()
            conn.close.assert_called_once()
            self.assertTrue(pool.idle.empty())

    def test_no_retry(self):
        pool = Pool("http://localhost", 1)
        with patch("examples._transport.HTTPConnection") as factory:
            conn = factory.return_value
            conn.getresponse.side_effect = TimeoutError
            with self.assertRaises(TimeoutError):
                pool.post(Request("http://localhost/infer", b"{}"), 1)
            conn.request.assert_called_once()
            conn.close.assert_called_once()
            self.assertTrue(pool.idle.empty())

    def test_processes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "cpu.stat").write_text("usage_usec 321\n")
            (root / "cpu.max").write_text("200000 100000")
            for pid, role in [(11111111, "dynamo.frontend"), (22222222, "VLLM::EngineCore")]:
                path = root / str(pid)
                path.mkdir()
                (path / "cmdline").write_bytes(b"python\0-m\0" + role.encode() + b"\0secret")
                (path / "stat").write_text(f"{pid} (worker ) name) S " + "0 "*10 + "120 30 " + "0 "*6 + "42")
            snap = _feedback.cpu(root, root, 100)
            self.assertNotIn("secret", str(snap))
            self.assertEqual(snap["frontend_s"], 1.5)
            self.assertEqual(snap["usage_usec"], 321)
            self.assertEqual(snap["cpu.max"], "200000 100000")
            start = dict(wall_s=snap["wall_s"]-2, processes={
                "11111111:41": dict(role="frontend", user_s=0, system_s=0),
                "22222222:42": dict(role="engine", user_s=0, system_s=0)})
            self.assertEqual(_feedback.process_cores(start, snap), {"engine": .75})

    def test_batch_visibility(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(batches, "_batch", threading.local()):
            path = Path(tmp) / "batch"
            batches.append_batch("1,2\n", path)
            handle = batches._batch.file
            try:
                batches.append_batch("3,4\n", path)
                self.assertIs(handle, batches._batch.file)
                self.assertEqual(path.read_bytes(), b"1,2\n3,4\n")
            finally:
                handle.close()

    def test_nvml_interval(self):
        nv = Mock()
        nv.nvmlDeviceGetUtilizationRates.return_value = SimpleNamespace(gpu=50, memory=3)
        nv.nvmlDeviceGetMemoryInfo.return_value = SimpleNamespace(used=400)
        nv.nvmlDeviceGetUUID.return_value = b"example"
        stop = Mock()
        stop.is_set.side_effect = [False, True]
        errors = []
        with tempfile.TemporaryDirectory() as tmp, patch.dict("sys.modules", pynvml=nv):
            path = Path(tmp) / "gpu.csv"
            monitor(path, threading.Event(), stop, errors, 1.5)
            self.assertFalse(errors)
            stop.wait.assert_called_once_with(1.5)
            self.assertEqual(len(path.read_text().splitlines()), 3)
