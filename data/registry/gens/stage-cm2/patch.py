#!/usr/bin/env python3
"""coin_mcap / btc_dominance / btc_hashrate_daily_pit_v1: revised history fenced (quantum-navigator 12-10 ee475d26, Ben 12-06/12-08 lookahead rule,
plan:P20). pit_from = 2026-12-10 (first capture): rows before it are the vendor's revised history (modelled stamps) and as-of replay refuses them.
From 2026-12-10 a daily k8s CronJob massive-coinmetrics-capture (03:15 ET, builders/coinmetrics_pit_v1.py --capture) APPENDS first-print rows with
available_at = fetch time (available_basis 'fetched'); the first capture (75-day window) backfilled 2026-10-11..2026-12-09, all stamped 2026-12-10.
Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = {'coin_mcap_daily_pit_v1', 'btc_dominance_daily_pit_v1', 'btc_hashrate_daily_pit_v1'}
for d in ds:
    if d['name'] in N:
        assert d['pit_from'] is None
        d['pit_from'] = '2026-12-10'
        d['frontier'] = {"kind": "schedule", "schedule": "k8s CronJob massive/massive-coinmetrics-capture daily 03:15 ET (append-only, last 10 days)"}
        d['provenance']['producer'] += (" REVISED HISTORY FENCE: rows with available_basis 'modelled_d+1_06Z' (dates through 2026-10-10) are the vendor's 2026-10 view;"
            " pit_from 2026-12-10 so replay refuses them. From 2026-12-10 rows are appended by --capture with available_at = fetch time"
            " (available_basis 'fetched'), never rewritten. Captured btc_dominance rows carry dom_incl_stables only (stable_* null).")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
