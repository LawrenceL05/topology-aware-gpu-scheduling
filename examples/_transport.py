"""Reuse idle sockets to a fixed origin. The pass executor bounds concurrency."""
from http.client import HTTPConnection, HTTPSConnection
import json
from queue import LifoQueue, Empty, Full
from urllib.parse import urlsplit


class Pool:
    def __init__(self, origin, limit):
        self.origin = urlsplit(origin)
        if self.origin.scheme not in ("http", "https") or limit < 1:
            raise ValueError("invalid origin or pool size")
        self.idle = LifoQueue(limit)

    def post(self, req, timeout):
        url = urlsplit(req.full_url)
        if (url.scheme, url.netloc) != (self.origin.scheme, self.origin.netloc):
            raise ValueError("different origin")
        try:
            conn = self.idle.get_nowait()
        except Empty:
            cls = HTTPSConnection if url.scheme == "https" else HTTPConnection
            conn = cls(url.hostname, url.port, timeout=timeout)
        try:
            conn.timeout = timeout
            if conn.sock:
                conn.sock.settimeout(timeout)
            conn.request("POST", url.path, req.data, dict(req.header_items()))
            with conn.getresponse() as res:
                if res.status != 200:
                    raise RuntimeError(f"inference HTTP {res.status}")
                data = json.loads(res.read())
        except BaseException:
            conn.close()
            raise
        if conn.sock:
            try:
                self.idle.put_nowait(conn)
            except Full:
                conn.close()
        return data

    def close(self):
        while True:
            try:
                self.idle.get_nowait().close()
            except Empty:
                return
