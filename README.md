# DR demo
python3 drill.py   # ~3 min; writes results.json + drill.log (stdlib only, Python 3.10+)
Files: node.py (primary/standby, journal, shipper, snapshots), router.py (health check + failover),
restore.py (verify + restore + PITR/skip-bad-txn), common.py, drill.py (scenarios).
