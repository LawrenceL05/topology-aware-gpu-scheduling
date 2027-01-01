"""Local idle sweep against an isolated Dynamo KV frontend with existing mockers."""
import csv
import json
from pathlib import Path
import select
import subprocess
import sys
import time
from urllib.request import urlopen

from examples._dynamo_aa import completion
from examples._transport import Pool

URL = "http://127.0.0.1:8082"


def serve(log):
    proc = subprocess.Popen([sys.executable, "-m", "dynamo.frontend", "--router-mode", "kv",
                             "--http-port", "8082", "--discovery-backend", "file",
                             "--request-plane", "tcp", "--event-plane", "zmq"],
                            stdout=log, stderr=subprocess.STDOUT)
    for _ in range(100):
        if proc.poll() is not None:
            raise RuntimeError("frontend exited")
        try:
            with urlopen(URL+"/v1/models", timeout=1) as r:
                if any(m["id"] == "/model" for m in json.load(r)["data"]):
                    return proc
        except OSError:
            pass
        time.sleep(.2)
    proc.terminate()
    raise RuntimeError("frontend not ready")


def sweep(root, targets):
    root.mkdir()
    row = dict(prompt="List successive positive integers.", output=16)
    def check(pool, i):
        result = completion(URL, "/model", dict(row,target=targets[i%2]), 8, pool)
        if result["status"] != "ok":
            raise RuntimeError(result)
    with (root/"frontend.log").open("w") as log:
        proc = serve(log)
        pool = Pool(URL, 2, log=root/"events.csv", max_idle=4)
        control = Pool(URL, 1, log=root/"control.csv")
        try:
            for i, pause in enumerate((.25,2,6,16,35)):
                for client in (control,pool):
                    check(client,i)
                time.sleep(pause)
                for client in (control,pool):
                    check(client,i+1)
                print("idle",pause,"ok",flush=True)
            # Compare an unguarded stale POST with the guarded pool after peer shutdown.
            stale = control.idle.get_nowait()
            proc.terminate()
            proc.wait(timeout=30)
            if not select.select([stale.sock],[],[],5)[0]:
                raise RuntimeError("closure not observed")
            try:
                stale.request("POST","/v1/chat/completions", b"{}", {"Content-Type":"application/json"})
                stale.getresponse()
                raise RuntimeError("unexpected reply from stopped frontend")
            except OSError as exc:
                print("unguarded",type(exc).__name__,flush=True)
            finally:
                stale.close()
            proc = serve(log)
            check(pool,0)
        finally:
            pool.close()
            control.close()
            proc.terminate()
            proc.wait(timeout=30)
    for name in ("events","control"):
        with (root/(name+".csv")).open() as f:
            events = [r["event"] for r in csv.DictReader(f)]
        print(name,events)
        if "failure" in events or (name=="events" and "peer_closed" not in events):
            raise RuntimeError("unexpected lifecycle")


if __name__ == "__main__":
    sweep(Path(sys.argv[1]), list(map(int,sys.argv[2:4])))
