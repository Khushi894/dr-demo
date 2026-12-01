#!/usr/bin/env python3
"""Restore from off-site backup: newest VALID snapshot (sha256 + content hash
verified) + gap-free, CRC-checked journal replay. Supports point-in-time
recovery (--target-ts) and surgical removal of a bad statement (--skip-seq)."""
import argparse, gzip, json, os, shutil, sys, time
from common import *


def restore(epoch_dir, target_dir, target_ts=None, skip_seq=None, deep_verify=True):
    T = {}
    t0 = time.time()
    chosen, skipped = None, []
    for m in list_manifests(epoch_dir):
        if target_ts is not None and m["ts"] > target_ts:
            continue
        if skip_seq is not None and m["seq"] >= skip_seq:
            continue
        gz = os.path.join(epoch_dir, "snapshots", m["file"])
        t = time.time()
        bad = (not os.path.exists(gz)) or sha256_file(gz) != m["sha256"]
        T["checksum_s"] = T.get("checksum_s", 0) + time.time() - t
        if bad:
            skipped.append({"snapshot": m["file"], "reason": "sha256 mismatch"})
            continue
        chosen = m
        break
    if not chosen:
        raise RestoreError("no valid snapshot available")

    os.makedirs(target_dir, exist_ok=True)
    db = os.path.join(target_dir, "db.sqlite")
    t = time.time()
    with gzip.open(os.path.join(epoch_dir, "snapshots", chosen["file"]), "rb") as fi, open(db, "wb") as fo:
        shutil.copyfileobj(fi, fo, 1 << 20)
    T["gunzip_s"] = time.time() - t
    c = open_db(db)
    if deep_verify:
        t = time.time()
        if state_hash(c) != chosen["state_hash"]:
            raise RestoreError("snapshot content hash mismatch after decompression")
        T["content_verify_s"] = time.time() - t

    # ---- journal replay: contiguous from snapshot seq, CRC-verified
    t = time.time()
    entries = read_journal(os.path.join(epoch_dir, "journal.jsonl"))  # may raise JournalCorrupt
    expect, todo, last = chosen["seq"] + 1, [], chosen["seq"]
    for e in entries:
        if e["seq"] <= chosen["seq"]:
            continue
        if e["seq"] != expect:
            raise RestoreError(f"journal gap: expected seq {expect}, found {e['seq']}")
        if target_ts is not None and e["ts"] >= target_ts:
            break
        expect += 1
        last = e["seq"]
        if skip_seq == e["seq"]:
            continue
        todo.append(e)
    c.execute("BEGIN")
    for e in todo:
        c.execute(e["sql"], e["params"])
    c.execute("UPDATE meta SET v=? WHERE k='last_seq'", (str(last),))
    c.execute("COMMIT")
    T["replay_s"] = time.time() - t

    t = time.time()
    integrity = c.execute("PRAGMA integrity_check").fetchone()[0]
    rows = c.execute("SELECT count(*) FROM orders").fetchone()[0]
    sh = state_hash(c)
    c.close()
    T["integrity_s"] = time.time() - t
    open(os.path.join(target_dir, "journal.jsonl"), "a").close()
    return {"snapshot_used": chosen["file"], "snapshot_seq": chosen["seq"],
            "corrupt_snapshots_skipped": skipped, "journal_entries_replayed": len(todo),
            "last_seq": last, "rows": rows, "state_hash": sh, "integrity_check": integrity,
            "phases_s": {k: round(v, 4) for k, v in T.items()}, "total_s": round(time.time() - t0, 4)}


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--epoch-dir", required=True)
    p.add_argument("--target-dir", required=True)
    p.add_argument("--target-ts", type=float)
    p.add_argument("--skip-seq", type=int)
    a = p.parse_args()
    try:
        print(json.dumps(restore(a.epoch_dir, a.target_dir, a.target_ts, a.skip_seq), indent=2))
    except (RestoreError, JournalCorrupt) as ex:
        print("RESTORE ABORTED:", ex, file=sys.stderr)
        sys.exit(2)
