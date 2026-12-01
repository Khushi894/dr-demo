#!/usr/bin/env python3
"""DR drill: runs failure scenarios against a live 3-process cluster under
write load and records measured RTO / RPO to results.json."""
import json, os, shutil, signal, sqlite3, statistics, subprocess, sys, threading, time
from common import *
from restore import restore

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.path.join(HERE, "run")
PY = sys.executable
LOG = open(os.path.join(HERE, "drill.log"), "w")


def say(*m):
    s = " ".join(str(x) for x in m)
    print(s, flush=True)
    LOG.write(s + "\n")
    LOG.flush()


class Cluster:
    def __init__(s, name, repl, snap):
        s.root = os.path.join(RUN, name)
        shutil.rmtree(s.root, ignore_errors=True)
        os.makedirs(s.root)
        s.repl, s.snap, s.procs = repl, snap, {}
        s.off = os.path.join(s.root, "offsite")
        s.events = os.path.join(s.root, "events.jsonl")

    def spawn(s, key, args):
        f = open(os.path.join(s.root, key + ".log"), "w")
        s.procs[key] = subprocess.Popen([PY, os.path.join(HERE, args[0])] + args[1:], stdout=f, stderr=f)

    def node(s, key, port, role, peer=None, epoch=1, data=None):
        a = ["node.py", "--name", key, "--port", str(port), "--data", data or os.path.join(s.root, key),
             "--offsite", s.off, "--role", role, "--epoch", str(epoch),
             "--repl-interval", str(s.repl), "--snap-interval", str(s.snap)]
        if peer:
            a += ["--peer", str(peer)]
        s.spawn(key, a)

    def start(s):
        s.node("A", 8001, "primary", peer=8002)
        s.node("B", 8002, "standby")
        s.spawn("router", ["router.py", "--events", s.events])
        for port in (8001, 8002, 8000):
            for _ in range(100):
                try:
                    http_json(port, "GET", "/health" if port != 8000 else "/_router/status", timeout=0.3)
                    break
                except Exception:
                    time.sleep(0.1)

    def kill(s, key, sig=signal.SIGKILL):
        os.kill(s.procs[key].pid, sig)
        s.procs[key].wait()

    def stop(s):
        for p in s.procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        time.sleep(0.3)

    def events_list(s):
        if not os.path.exists(s.events):
            return []
        return [json.loads(l) for l in open(s.events)]


class Load(threading.Thread):
    """Sequential client with idempotent retries; records ack time per id."""
    def __init__(s, start_id=1):
        super().__init__(daemon=True)
        s.acked, s.next_id, s.stop_flag, s.fail_attempts = {}, start_id, False, 0

    def run(s):
        while not s.stop_flag:
            i = s.next_id
            s.next_id += 1
            while not s.stop_flag:
                try:
                    st, _ = http_json(8000, "POST", "/write", {"id": i, "item": f"item-{i}", "amount": i % 97}, timeout=2)
                    if st == 200:
                        s.acked[i] = time.time()
                        break
                except Exception:
                    pass
                s.fail_attempts += 1
                time.sleep(0.05)
            time.sleep(0.008)

    def halt(s):
        s.stop_flag = True
        s.join()


def ids_of(port):
    return set(http_json(port, "GET", "/ids", timeout=10)[1]["ids"])


# ------------------------------------------------------------ scenario 1
def failover_trial(repl, trial):
    c = Cluster(f"fo-{repl}-{trial}", repl, snap=3)
    c.start()
    L = Load()
    L.start()
    time.sleep(7)
    t_kill = time.time()
    c.kill("A")                                    # hard crash: kill -9, no shutdown hooks
    time.sleep(6)
    L.halt()
    ev = {e["event"]: e for e in c.events_list()}
    after = sorted(t for t in L.acked.values() if t > t_kill)
    rto_client = after[0] - t_kill if after else None
    present = ids_of(8002)
    lost = sorted(i for i in L.acked if i not in present)
    rpo_s = (t_kill - min(L.acked[i] for i in lost)) if lost else 0.0
    # re-protection check: new primary (epoch 2) must be restorable from off-site
    http_json(8002, "POST", "/admin/flush")
    http_json(8002, "POST", "/admin/snapshot", timeout=10)
    http_json(8002, "POST", "/admin/flush")
    live = http_json(8002, "GET", "/stats", timeout=10)[1]
    td = os.path.join(c.root, "verify-restore")
    r = restore(os.path.join(c.off, "epoch-2"), td)
    out = {
        "repl_interval_s": repl, "trial": trial, "acked_writes": len(L.acked),
        "detect_s": round(ev["failure_detected"]["t"] - t_kill, 3),
        "promote_s": round(ev["switched"]["t"] - ev["promote_start"]["t"], 3),
        "rto_router_s": round(ev["switched"]["t"] - t_kill, 3),
        "rto_client_s": round(rto_client, 3),
        "failed_client_attempts": L.fail_attempts,
        "lost_acked_writes": len(lost), "rpo_observed_s": round(rpo_s, 3),
        "new_primary_epoch": live["epoch"], "new_primary_quick_check": live["quick_check"],
        "epoch2_restore_matches_live": r["state_hash"] == live["state_hash"] and r["rows"] == live["rows"],
    }
    say(f"  failover repl={repl}s trial={trial}: RTO(client)={out['rto_client_s']}s detect={out['detect_s']}s "
        f"promote={out['promote_s']}s lost={out['lost_acked_writes']} writes RPO~{out['rpo_observed_s']}s "
        f"re-protected={out['epoch2_restore_matches_live']}")
    c.stop()
    return out


# ------------------------------------------------------------ scenario 2
def logical_corruption():
    c = Cluster("pitr", repl=0.5, snap=3)
    c.start()
    L = Load()
    L.start()
    time.sleep(10)
    n_before = http_json(8000, "GET", "/stats", timeout=10)[1]["rows"]
    t_inc = time.time()
    st, r = http_json(8000, "POST", "/admin/sql", {"sql": "DELETE FROM orders WHERE id % 2 = 0"})
    bad_seq = r["seq"]
    say(f"  INCIDENT: operator ran DELETE of even ids at seq {bad_seq} (rows before: {n_before})")
    time.sleep(2.5)                                # detection delay (writes continue)
    t_detect = time.time()
    L.halt()
    time.sleep(1.2)                                # let replication run
    standby = http_json(8002, "GET", "/stats", timeout=10)[1]
    primary = http_json(8001, "GET", "/stats", timeout=10)[1]
    say(f"  replication propagated the damage: primary rows={primary['rows']} standby rows={standby['rows']}")
    http_json(8001, "POST", "/admin/flush")        # runbook step 1: flush journal off-site
    acked = set(L.acked)
    pre = {i for i, t in L.acked.items() if t < t_inc}
    epoch_dir = os.path.join(c.off, "epoch-1")

    t_dec = time.time()                            # clock starts at "decision to restore"
    # Option A: classic PITR to just before the incident (loses post-incident writes)
    a = restore(epoch_dir, os.path.join(c.root, "restoreA"), target_ts=t_inc - 0.001)
    # Option B: replay everything except the bad statement (surgical, zero loss)
    b = restore(epoch_dir, os.path.join(c.root, "restoreB"), skip_seq=bad_seq)
    t_restored = time.time()
    c.kill("B")                                    # free the standby port for the demo cutover
    c.node("C", 8003, "primary", epoch=2, data=os.path.join(c.root, "restoreB"))
    for _ in range(100):
        try:
            http_json(8003, "GET", "/health", timeout=0.3)
            break
        except Exception:
            time.sleep(0.1)
    http_json(8000, "POST", "/_router/switch", {"port": 8003})
    st, _ = http_json(8000, "POST", "/write", {"id": 10_000_000, "item": "post-recovery", "amount": 1})
    t_serving = time.time()
    ids_a, ids_b = set(), set()
    for tag, ids in (("A", ids_a), ("B", ids_b)):
        cc = sqlite3.connect(os.path.join(c.root, f"restore{tag}", "db.sqlite"))
        ids.update(r[0] for r in cc.execute("SELECT id FROM orders"))
        cc.close()
    ids_b.discard(10_000_000)
    out = {
        "rows_before_incident": n_before, "rows_after_incident": primary["rows"],
        "standby_rows_after_incident": standby["rows"],
        "detection_delay_s": round(t_detect - t_inc, 2),
        "restore_A_pitr": {**a, "missing_vs_acked": len(acked - ids_a),
                           "lost_post_incident_writes": len(acked - pre - ids_a),
                           "lost_pre_incident_writes": len(pre - ids_a)},
        "restore_B_skip_bad_txn": {**b, "missing_vs_acked": len(acked - ids_b), "unexpected_extra": len(ids_b - acked)},
        "rto_restore_validated_s": round(t_restored - t_dec, 3),
        "rto_serving_via_router_s": round(t_serving - t_dec, 3),
        "post_recovery_write_status": st,
    }
    say(f"  PITR (A): replayed {a['journal_entries_replayed']} entries, lost {out['restore_A_pitr']['lost_post_incident_writes']} post-incident writes, "
        f"{out['restore_A_pitr']['lost_pre_incident_writes']} pre-incident")
    say(f"  Skip-bad-txn (B): missing={out['restore_B_skip_bad_txn']['missing_vs_acked']} extra={out['restore_B_skip_bad_txn']['unexpected_extra']}")
    say(f"  RTO restore->validated {out['rto_restore_validated_s']}s, ->serving {out['rto_serving_via_router_s']}s")
    c.stop()
    return out, epoch_dir


# ------------------------------------------------------------ scenario 3
def backup_integrity(src_epoch_dir):
    res = {}
    work = os.path.join(RUN, "integrity")
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(src_epoch_dir, os.path.join(work, "e"))
    ed = os.path.join(work, "e")
    ms = list_manifests(ed)
    base = restore(ed, os.path.join(work, "base"))
    # 3a: corrupt newest snapshot (flip bytes) -> must fall back to older one
    p = os.path.join(ed, "snapshots", ms[0]["file"])
    raw = bytearray(open(p, "rb").read())
    raw[len(raw) // 2] ^= 0xFF
    open(p, "wb").write(raw)
    r = restore(ed, os.path.join(work, "fallback"))
    res["corrupt_newest_snapshot"] = {
        "detected": len(r["corrupt_snapshots_skipped"]) == 1, "fell_back_to": r["snapshot_used"],
        "extra_entries_replayed": r["journal_entries_replayed"] - base["journal_entries_replayed"],
        "final_state_identical_to_clean_restore": r["state_hash"] == base["state_hash"],
        "total_s": r["total_s"], "clean_total_s": base["total_s"]}
    jp = os.path.join(ed, "journal.jsonl")
    orig = open(jp).read().split("\n")
    # 3b: delete a journal line INSIDE the replay window -> restore must refuse
    lines = list(orig)
    del lines[int(len(lines) * 0.9)]
    open(jp, "w").write("\n".join(lines))
    try:
        restore(ed, os.path.join(work, "gap"))
        res["missing_journal_entry_in_replay_window"] = {"detected": False}
    except RestoreError as ex:
        res["missing_journal_entry_in_replay_window"] = {"detected": True, "message": str(ex)}
    # 3b2: delete a line BEFORE the snapshot seq -> not needed for restore, so restore succeeds
    lines = list(orig)
    del lines[int(len(lines) * 0.05)]
    open(jp, "w").write("\n".join(lines))
    try:
        r2 = restore(ed, os.path.join(work, "gap2"))
        res["missing_journal_entry_before_snapshot"] = {"restore_succeeded": True,
                                                         "state_identical": r2["state_hash"] == base["state_hash"]}
    except (RestoreError, JournalCorrupt) as ex:
        res["missing_journal_entry_before_snapshot"] = {"restore_succeeded": False, "message": str(ex)}
    # 3c: alter bytes inside a journal entry -> CRC must catch it
    lines = list(orig)
    k = len(lines) // 2
    lines[k] = lines[k].replace('"item-', '"itXm-', 1)
    open(jp, "w").write("\n".join(lines))
    try:
        restore(ed, os.path.join(work, "crc"))
        res["tampered_journal_entry"] = {"detected": False}
    except (RestoreError, JournalCorrupt) as ex:
        res["tampered_journal_entry"] = {"detected": True, "message": str(ex)}
    for k, v in res.items():
        say(f"  {k}: {v}")
    return res


# ------------------------------------------------------------ scenario 4
def scale_bench(rows=1_000_000, tail=100_000):
    d = os.path.join(RUN, "bench")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    ed = os.path.join(d, "epoch-1")
    dbf = os.path.join(d, "big.db")
    c = open_db(dbf)
    c.execute("BEGIN")
    c.executemany("INSERT INTO orders VALUES(?,?,?,?)", ((i, f"item-{i}", i % 97, 1.0) for i in range(1, rows + 1)))
    c.execute("UPDATE meta SET v=?", (str(rows),))
    c.execute("COMMIT")
    c.execute("PRAGMA journal_mode=DELETE")
    c.close()
    t = time.time()
    m = make_snapshot_from_file(dbf, ed, 1, time.time())
    t_backup = time.time() - t
    with open(os.path.join(ed, "journal.jsonl"), "w") as f:
        for k in range(1, tail + 1):
            f.write(json.dumps(make_entry(rows + k, time.time(), "INSERT OR IGNORE INTO orders(id,item,amount,ts) VALUES(?,?,?,?)",
                                          [rows + k, f"item-{rows + k}", k % 97, 2.0]), separators=(",", ":")) + "\n")
    r = restore(ed, os.path.join(d, "restored"))
    dbmb = os.path.getsize(dbf) / 1e6
    out = {"rows": rows, "db_mb": round(dbmb, 1), "snapshot_gz_mb": round(m["bytes"] / 1e6, 1),
           "backup_time_s": round(t_backup, 2), "journal_tail_entries": tail,
           "restore": r, "replay_entries_per_s": round(tail / r["phases_s"]["replay_s"]),
           "restored_rows": r["rows"], "integrity": r["integrity_check"]}
    say(f"  {rows:,} rows / {dbmb:.0f} MB: backup {t_backup:.1f}s, restore total {r['total_s']}s {r['phases_s']}, "
        f"replay {out['replay_entries_per_s']:,} entries/s")
    return out


if __name__ == "__main__":
    os.makedirs(RUN, exist_ok=True)
    results = {"started": time.strftime("%Y-%m-%d %H:%M:%S")}
    say("== Scenario 1: primary crash (kill -9) under load -> automatic failover ==")
    trials = []
    for repl in (2.0, 1.0, 0.25):
        for t in (1, 2, 3):
            trials.append(failover_trial(repl, t))
    results["failover_trials"] = trials
    say("== Scenario 2: logical corruption (bad DELETE) -> restore from backup ==")
    results["logical_corruption"], ed = logical_corruption()
    say("== Scenario 3: backup integrity checks ==")
    results["backup_integrity"] = backup_integrity(ed)
    say("== Scenario 4: restore scale benchmark ==")
    results["scale_bench"] = scale_bench()
    json.dump(results, open(os.path.join(HERE, "results.json"), "w"), indent=2)
    say("DONE")
