#!/usr/bin/env python3
"""A database node. Role 'primary' accepts writes, journals them (fsync) BEFORE
applying, ships the journal asynchronously to the standby and to off-site
storage, and takes periodic checksummed snapshots to off-site storage.
Role 'standby' applies shipped journal entries and can be promoted."""
import argparse, json, os, sqlite3, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from common import *


class NotPrimary(Exception):
    pass


class Gap(Exception):
    pass


class Node:
    def __init__(s, a):
        s.name, s.data, s.role, s.epoch = a.name, a.data, a.role, a.epoch
        s.offsite, s.peer, s.repl, s.snap_iv = a.offsite, a.peer, a.repl_interval, a.snap_interval
        os.makedirs(s.data, exist_ok=True)
        s.conn = open_db(os.path.join(s.data, "db.sqlite"))
        s.seq = get_seq(s.conn)
        s.jpath = os.path.join(s.data, "journal.jsonl")
        s.jf = open(s.jpath, "a")
        s.lock = threading.Lock()
        s.ship_lock = threading.Lock()
        s.last_snap_seq = -1
        s.off_seq = s._offsite_seq()
        if s.role == "primary":
            s.start_background()

    # ------------------------------------------------------------ helpers
    @property
    def epoch_dir(s):
        return os.path.join(s.offsite, f"epoch-{s.epoch}")

    def _offsite_seq(s):
        j = read_journal(os.path.join(s.epoch_dir, "journal.jsonl"))
        return j[-1]["seq"] if j else s.seq

    def log(s, *m):
        print(f"[{s.name} {time.time():.3f}]", *m, file=sys.stderr, flush=True)

    # --------------------------------------------------------- write path
    def write(s, sql, params):
        with s.lock:
            if s.role != "primary":
                raise NotPrimary()
            e = make_entry(s.seq + 1, time.time(), sql, params)
            append_entry(s.jf, e)          # 1. durable intent (WAL-style)
            apply_entry(s.conn, e)         # 2. apply to DB
            s.seq = e["seq"]
            return e["seq"]

    def apply_batch(s, entries):
        with s.lock:
            if s.role != "standby":
                raise NotPrimary()
            for e in entries:
                if e["seq"] <= s.seq:
                    continue
                if e["seq"] != s.seq + 1 or e["crc"] != entry_crc(e):
                    raise Gap(f"expected {s.seq + 1} got {e['seq']}")
                append_entry(s.jf, e)
                apply_entry(s.conn, e)
                s.seq = e["seq"]
            return s.seq

    # ------------------------------------------------------- ship/backup
    def ship_once(s):
        with s.ship_lock:
            entries = read_journal(s.jpath)
            new = [e for e in entries if e["seq"] > s.off_seq]
            if new:  # off-site journal (survives loss of this host)
                os.makedirs(s.epoch_dir, exist_ok=True)
                with open(os.path.join(s.epoch_dir, "journal.jsonl"), "a") as f:
                    for e in new:
                        f.write(json.dumps(e, separators=(",", ":")) + "\n")
                    f.flush()
                    os.fsync(f.fileno())
                s.off_seq = new[-1]["seq"]
            if s.peer:  # hot standby
                st, h = http_json(s.peer, "GET", "/health", timeout=1)
                batch = [e for e in entries if e["seq"] > h["last_seq"]][:5000]
                if batch:
                    http_json(s.peer, "POST", "/apply", {"entries": batch}, timeout=3)

    def ship_loop(s):
        while True:
            try:
                s.ship_once()
            except Exception as ex:
                s.log("ship error", repr(ex))
            time.sleep(s.repl)

    def snapshot(s):
        os.makedirs(s.epoch_dir, exist_ok=True)
        tmp = os.path.join(s.data, "snap.tmp.db")
        if os.path.exists(tmp):
            os.remove(tmp)
        with s.lock:  # consistent point-in-time copy (small DB => short pause)
            dst = sqlite3.connect(tmp)
            s.conn.backup(dst)
            dst.execute("PRAGMA journal_mode=DELETE")
            dst.close()
            ts = time.time()
        m = make_snapshot_from_file(tmp, s.epoch_dir, s.epoch, ts)
        os.remove(tmp)
        s.last_snap_seq = m["seq"]
        return m

    def snap_loop(s):
        while True:
            try:
                if s.seq != s.last_snap_seq:
                    s.snapshot()
            except Exception as ex:
                s.log("snapshot error", repr(ex))
            time.sleep(s.snap_iv)

    def start_background(s):
        threading.Thread(target=s.ship_loop, daemon=True).start()
        threading.Thread(target=s.snap_loop, daemon=True).start()

    # ------------------------------------------------------------ promote
    def promote(s):
        with s.lock:
            if s.role == "primary":
                return
            s.role = "primary"
            s.epoch += 1             # fence: new history lives in a new epoch
            s.peer = None
            s.off_seq = s.seq
            s.last_snap_seq = -1
        s.log(f"PROMOTED seq={s.seq} epoch={s.epoch}")
        s.start_background()         # baseline snapshot is taken immediately

    def stats(s):
        with s.lock:
            n = s.conn.execute("SELECT count(*) FROM orders").fetchone()[0]
            return {"role": s.role, "epoch": s.epoch, "last_seq": s.seq, "rows": n,
                    "state_hash": state_hash(s.conn),
                    "quick_check": s.conn.execute("PRAGMA quick_check").fetchone()[0]}


class H(BaseHTTPRequestHandler):
    node = None

    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        b = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n)) if n else {}

    def do_GET(self):
        n = self.node
        if self.path == "/health":
            return self._send(200, {"role": n.role, "last_seq": n.seq, "epoch": n.epoch})
        if self.path == "/stats":
            return self._send(200, n.stats())
        if self.path == "/ids":
            with n.lock:
                ids = [r[0] for r in n.conn.execute("SELECT id FROM orders")]
            return self._send(200, {"ids": ids})
        self._send(404, {})

    def do_POST(self):
        n, d = self.node, self._body()
        try:
            if self.path == "/write":
                seq = n.write("INSERT OR IGNORE INTO orders(id,item,amount,ts) VALUES(?,?,?,?)",
                              [d["id"], d["item"], d["amount"], time.time()])
                return self._send(200, {"ok": True, "seq": seq})
            if self.path == "/admin/sql":      # simulates an operator / app bug
                return self._send(200, {"seq": n.write(d["sql"], [])})
            if self.path == "/apply":
                return self._send(200, {"last_seq": n.apply_batch(d["entries"])})
            if self.path == "/promote":
                n.promote()
                return self._send(200, {"last_seq": n.seq, "epoch": n.epoch})
            if self.path == "/admin/flush":
                n.ship_once()
                return self._send(200, {"off_seq": n.off_seq, "last_seq": n.seq})
            if self.path == "/admin/snapshot":
                return self._send(200, n.snapshot())
        except NotPrimary:
            return self._send(503, {"error": "not_primary"})
        except Gap as g:
            return self._send(409, {"error": str(g)})
        self._send(404, {})


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--name", required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--data", required=True)
    p.add_argument("--offsite", required=True)
    p.add_argument("--role", default="primary")
    p.add_argument("--peer", type=int, default=None)
    p.add_argument("--epoch", type=int, default=1)
    p.add_argument("--repl-interval", type=float, default=1.0)
    p.add_argument("--snap-interval", type=float, default=5.0)
    a = p.parse_args()
    H.node = Node(a)
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), H)
    srv.daemon_threads = True
    srv.serve_forever()
