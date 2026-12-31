"""Loopback only. Run with python -m examples.local_phase1 results.csv."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import csv
import json
import multiprocessing as mp
from pathlib import Path
from statistics import mean
import sys
import threading
import time
from urllib.request import urlopen

from examples._dynamo_aa import completion, make_trace, run_pass, percentile, metric_values
from examples._transport import Pool


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def reply(self, data):
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.reply(b'vllm:num_requests_running 1\n' + b'other_metric{key="value"} 1234\n'*1500)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        count = body["max_tokens"]
        target = int(self.headers["x-dynamo-worker-instance-id"])
        time.sleep(.01 if count == 16 else .04)
        self.reply(json.dumps(dict(choices=[dict(message=dict(content="mock"))],
            usage=dict(prompt_tokens=22, completion_tokens=count),
            nvext=dict(worker_id=dict(decode_worker_id=target)))).encode())


class Server(ThreadingHTTPServer):
    request_queue_size = 128
    connections = 0

    def get_request(self):
        self.connections += 1
        return super().get_request()


def serve(pipe):
    with Server(("127.0.0.1", 0), Mock) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        pipe.send(server.server_port)
        while pipe.recv():
            pipe.send((time.process_time(), server.connections))
        server.shutdown()


def trial(pipe, url, trace, cap, reuse, interval):
    pool = Pool(url, cap*2) if reuse else None
    def sample():
        for _ in range(2):
            with urlopen(url+"/metrics", timeout=3) as res:
                text = res.read().decode()
            for key in ("num_requests_running","num_requests_waiting","request_queue_time_seconds_sum",
                        "request_queue_time_seconds_count","time_to_first_token_seconds_sum",
                        "time_to_first_token_seconds_count"):
                metric_values(text,"vllm:"+key)
        return []
    def counters():
        pipe.send(True)
        return pipe.recv()
    if not interval:
        sample_fn = lambda: []
    else:
        sample_fn = sample
    try:
        cpu, con = counters()
        start = time.process_time()
        run = run_pass(trace, lambda r,t: completion(url,"mock",r,t,pool),
            inflight=cap, request_timeout=5, pass_timeout=60,
            sample=sample_fn, sample_interval=interval or 61)
        client = time.process_time()-start
        end, sockets = counters()
    finally:
        if pool:
            pool.close()
    rows = run["rows"]
    if len(rows) != len(trace) or any(r["status"] != "ok" for r in rows):
        raise RuntimeError("missing or invalid completions")
    if any(m["status"] != "ok" for m in run["metrics"]):
        raise RuntimeError("failed probe")
    return dict(n=len(rows), client_ms=1000*client/len(rows), server_ms=1000*(end-cpu)/len(rows),
                sockets=sockets-con-(2*len(run["metrics"]) if interval else 0),
                probes=len(run["metrics"]) if interval else 0,
                mean_ms=1000*mean(r["jct_s"] for r in rows),
                p95_ms=1000*percentile([r["jct_s"] for r in rows]),
                queue_ms=1000*mean(r["client_queue_s"] for r in rows),
                rps=len(rows)/run["duration_s"])


def main(path):
    a,b = mp.Pipe()
    process = mp.Process(target=serve,args=(b,), daemon=True)
    process.start()
    url = f"http://127.0.0.1:{a.recv()}"
    try:
        trial(a,url,make_trace(100,50,0,54,[1,2],[16,64]),32,True,.2)
        arms = [(32,False,.2),(32,True,.2),(32,True,2),(32,True,0),(32,False,2),(8,True,2)]
        with Path(path).open("w", newline="") as f:
            writer = None
            for block in range(6):
                for rate in ([80,240] if block%2==0 else [240,80]):
                    trace = make_trace(rate,rate*5,block,54,[1,2],[16,64])
                    for pos,j in enumerate((0,1,5,2,4,3)):
                        cap,reuse,interval=arms[(block+j)%6]
                        data=dict(block=block,rate=rate,position=pos,cap=cap,reuse=reuse,interval=interval,
                                  **trial(a,url,trace,cap,reuse,interval))
                        if writer is None:
                            writer=csv.DictWriter(f,fieldnames=list(data))
                            writer.writeheader()
                        writer.writerow(data)
                        f.flush()
                    print(block,rate,flush=True)
    finally:
        a.send(False)
        process.join(5)


if __name__=="__main__":
    main(sys.argv[1])
