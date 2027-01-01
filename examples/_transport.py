"""Reuse idle sockets to a fixed origin. The pass executor bounds concurrency."""
from http.client import HTTPConnection, HTTPSConnection
import json
import time
from itertools import count
from threading import Lock
import select
from queue import LifoQueue, Empty, Full
from urllib.parse import urlsplit


class Pool:
    def __init__(self, origin, limit, *, log=None, max_idle=None):
        self.origin = urlsplit(origin)
        if self.origin.scheme not in ("http", "https") or limit < 1:
            raise ValueError("invalid origin or pool size")
        self.idle = LifoQueue(limit)

        self.max_idle = max_idle
        self.sequence = count()
        self.lock = Lock()
        self.log = log.open("x") if log else None
        if self.log:
            self.log.write("ns,id,event,age_ms,idle_ms,uses,error\n")

    def event(self, conn, event, error=""):
        if self.log:
            now = time.monotonic()
            with self.lock:
                self.log.write(f"{time.time_ns()},{conn.serial},{event},"
                               f"{1000*(now-conn.born):.3f},{1000*(now-conn.returned):.3f},"
                               f"{conn.uses},{error}\n")

    def post(self, req, timeout):
        url = urlsplit(req.full_url)
        if (url.scheme, url.netloc) != (self.origin.scheme, self.origin.netloc):
            raise ValueError("different origin")
        while True:
            try:
                conn = self.idle.get_nowait()
            except Empty:
                cls = HTTPSConnection if url.scheme == "https" else HTTPConnection
                conn = cls(url.hostname, url.port, timeout=timeout)
                conn.serial = next(self.sequence)
                conn.born = conn.returned = time.monotonic()
                conn.uses = 0
                self.event(conn, "new")
                break
            # Every response was fully consumed. Readability before a new POST
            # signals EOF or unexpected data. Never replay an attempted POST.
            sock = conn.sock
            try:
                if sock is not None and not select.select([sock], [], [], 0)[0]:
                    if self.max_idle is None or time.monotonic()-conn.returned < self.max_idle:
                        self.event(conn, "reuse")
                        break
                    self.event(conn, "expired")
                else:
                    self.event(conn, "peer_closed")
            except (OSError, ValueError):
                self.event(conn, "invalid")
            conn.close()
        try:
            if self.log:
                conn.uses += 1
            conn.timeout = timeout
            if conn.sock:
                conn.sock.settimeout(timeout)
            conn.request("POST", url.path, req.data, dict(req.header_items()))
            with conn.getresponse() as res:
                if res.status != 200:
                    raise RuntimeError(f"inference HTTP {res.status}")
                data = json.loads(res.read())
        except BaseException as exc:
            self.event(conn, "failure", type(exc).__name__)
            conn.close()
            raise
        conn.returned = time.monotonic()
        if conn.sock:
            try:
                self.idle.put_nowait(conn)
            except Full:
                self.event(conn, "overflow")
                conn.close()
        else:
            self.event(conn, "response_closed")
            conn.close()
        return data

    def close(self):
        while True:
            try:
                conn = self.idle.get_nowait()
                self.event(conn, "shutdown")
                conn.close()
            except Empty:
                if self.log:
                    self.log.close()
                return
