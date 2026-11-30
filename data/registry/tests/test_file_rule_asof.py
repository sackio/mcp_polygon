#!/usr/bin/env python3
"""load(name, asof) on a file-level lane (asof_basis=file): newest file whose visible_file() <= asof (thread-tradedesk-105 11-30).
borrow_est_v0_daily, file_rule at 09:50 ET bdays 0: at 11-30 09:49 -> 11-27 file; at 09:51 -> 11-30 file; rows nonempty.
Usage: test_file_rule_asof.py [REGISTRY_DIR] (exit 0 = pass)"""
import os, sys
REG = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REG)
import load as L
bad = 0
for asof, want in (('2026-11-30 09:49', '2026-11-27'), ('2026-11-30 09:51', '2026-11-30')):
    try:
        d = L.load('borrow_est_v0_daily', asof=asof)
        ok = len(d) > 0 and set(d.file_date) == {want}
        got = sorted(set(d.file_date)) if len(d) else []
    except Exception as x:
        ok, got = False, repr(x)[:200]
    bad += not ok; print('PASS' if ok else 'FAIL', asof, want, got)
sys.exit(1 if bad else 0)
