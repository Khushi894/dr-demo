#!/usr/bin/env python3
"""Reverse proxy + failure detector. Sends all traffic to the active node;
after N consecutive failed health probes it promotes the standby and switches."""
import argparse, http.client, json, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from common import http_json

S = {"active": None, "standby": None, "fails": 0, "failing_over": False}
EVENTS = None


def ev(name, **kw):
    with open(EVENTS, "a") as f:
        f.write(json.dumps({"t": time.time(), "event": name, **kw}) + "\n")


def monitor(interval, timeout, threshold):
    while True:
        time.sleep(interval)
        if S["failing_over"]:
            continue
        try:
            st, h = http_json(S["active"], "GET", "/health", timeout=timeout)
            ok = st == 200 and h.get("role") == "primary"
        except Exception:
            ok = False
        S["fails"] = 0 if ok else S["fails"] + 1
        if S["fails"] >= threshold and S["standby"]:
            S["failing_over"] = True
            ev("failure_detected", node=S["active"], probes=S["fails"])
            try:
                ev("promote_start", node=S["standby"])
                st, r = http_json(S["standby"], "POST", "/promote", timeout=10)
                old = S["active"]
                S["active"], S["standby"] = S["standby"], None
                ev("switched", old=old, new=S["active"], last_seq=r.get("last_seq"), epoch=r.get("epoch"))
            except Exception as ex:
                ev("promote_failed", error=repr(ex))
            S["fails"] = 0
            S["failing_over"] = False


class P(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _reply(self, code, raw):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else None
        if self.path.startswith("/_router/status"):
            return self._reply(200, json.dumps(S).encode())
        if self.path.startswith("/_router/switch"):  # manual cut-over (runbook step)
            S["active"] = json.loads(body)["port"]
            S["standby"] = None
            ev("manual_switch", new=S["active"])
            return self._reply(200, b"{}")
        try:
            c = http.client.HTTPConnection("127.0.0.1", S["active"], timeout=2)
            c.request(self.command, self.path, body=body, headers={"Content-Type": "application/json"})
            r = c.getresponse()
            raw = r.read()
            c.close()
            self._reply(r.status, raw)
        except Exception:
            self._reply(503, b'{"error":"backend_unavailable"}')

    do_GET = do_POST = _handle


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--primary", type=int, default=8001)
    p.add_argument("--standby", type=int, default=8002)
    p.add_argument("--events", required=True)
    p.add_argument("--probe-interval", type=float, default=0.2)
    p.add_argument("--probe-timeout", type=float, default=0.4)
    p.add_argument("--threshold", type=int, default=3)
    a = p.parse_args()
    EVENTS = a.events
    S["active"], S["standby"] = a.primary, a.standby
    threading.Thread(target=monitor, args=(a.probe_interval, a.probe_timeout, a.threshold), daemon=True).start()
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), P)
    srv.daemon_threads = True
    srv.serve_forever()
