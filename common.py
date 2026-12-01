"""Shared primitives for the DR demo: SQLite store, CRC-protected journal,
checksummed snapshots, tiny HTTP helper. Standard library only."""
import glob, gzip, hashlib, http.client, json, os, shutil, sqlite3, zlib


class JournalCorrupt(Exception):
    pass


class RestoreError(Exception):
    pass


# ---------------------------------------------------------------- database
def open_db(path):
    c = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=FULL")
    c.execute("CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, item TEXT, amount INTEGER, ts REAL)")
    c.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)")
    c.execute("INSERT OR IGNORE INTO meta VALUES('last_seq','0')")
    return c


def get_seq(c):
    return int(c.execute("SELECT v FROM meta WHERE k='last_seq'").fetchone()[0])


def apply_entry(c, e):
    """Apply one journal entry atomically together with the last_seq bookmark."""
    c.execute("BEGIN IMMEDIATE")
    try:
        c.execute(e["sql"], e["params"])
        c.execute("UPDATE meta SET v=? WHERE k='last_seq'", (str(e["seq"]),))
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK")
        raise


def state_hash(c):
    h = hashlib.sha256()
    for r in c.execute("SELECT id,item,amount,ts FROM orders ORDER BY id"):
        h.update(repr(r).encode())
    return h.hexdigest()[:16]


# ----------------------------------------------------------------- journal
def entry_crc(e):
    return zlib.crc32(json.dumps([e["seq"], e["ts"], e["sql"], e["params"]],
                                 separators=(",", ":")).encode())


def make_entry(seq, ts, sql, params):
    e = {"seq": seq, "ts": ts, "sql": sql, "params": params}
    e["crc"] = entry_crc(e)
    return e


def append_entry(fh, e):
    fh.write(json.dumps(e, separators=(",", ":")) + "\n")
    fh.flush()
    os.fsync(fh.fileno())


def read_journal(path):
    """Return all entries. A torn (newline-less) tail is ignored; any other
    damaged line raises JournalCorrupt instead of silently truncating history."""
    if not os.path.exists(path):
        return []
    with open(path, "rb") as f:
        lines = f.read().split(b"\n")
    lines = lines[:-1]  # '' after final newline, or a torn partial write
    out = []
    for i, l in enumerate(lines):
        try:
            e = json.loads(l)
            ok = e["crc"] == entry_crc(e)
        except Exception:
            ok = False
        if not ok:
            raise JournalCorrupt(f"damaged journal entry at line {i + 1} of {path}")
        out.append(e)
    return out


# --------------------------------------------------------------- snapshots
def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def list_manifests(epoch_dir):
    ms = []
    for p in glob.glob(os.path.join(epoch_dir, "snapshots", "snap-*.json")):
        try:
            ms.append(json.load(open(p)))
        except Exception:
            pass  # half-written manifest == snapshot does not exist
    return sorted(ms, key=lambda m: (m["seq"], m["ts"]), reverse=True)


def make_snapshot_from_file(dbfile, epoch_dir, epoch, ts, retain=5):
    sd = os.path.join(epoch_dir, "snapshots")
    os.makedirs(sd, exist_ok=True)
    c = sqlite3.connect(dbfile)
    seq = get_seq(c)
    rows = c.execute("SELECT count(*) FROM orders").fetchone()[0]
    sh = state_hash(c)
    c.close()
    name = f"snap-{seq:010d}-{int(ts * 1000)}.db.gz"
    part = os.path.join(sd, name + ".part")
    with open(dbfile, "rb") as fi, gzip.open(part, "wb", compresslevel=3) as fo:
        shutil.copyfileobj(fi, fo, 1 << 20)
    final = os.path.join(sd, name)
    os.replace(part, final)
    m = {"file": name, "seq": seq, "ts": ts, "epoch": epoch, "rows": rows,
         "state_hash": sh, "sha256": sha256_file(final), "bytes": os.path.getsize(final)}
    mp = os.path.join(sd, name.replace(".db.gz", ".json"))
    json.dump(m, open(mp + ".part", "w"))
    os.replace(mp + ".part", mp)  # manifest written last => atomic publish
    for old in list_manifests(epoch_dir)[retain:]:
        for p in (os.path.join(sd, old["file"]), os.path.join(sd, old["file"].replace(".db.gz", ".json"))):
            if os.path.exists(p):
                os.remove(p)
    return m


# -------------------------------------------------------------------- http
def http_json(port, method, path, body=None, timeout=2.0):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        data = json.dumps(body).encode() if body is not None else None
        c.request(method, path, body=data, headers={"Content-Type": "application/json"})
        r = c.getresponse()
        raw = r.read()
        return r.status, (json.loads(raw) if raw else {})
    finally:
        c.close()
