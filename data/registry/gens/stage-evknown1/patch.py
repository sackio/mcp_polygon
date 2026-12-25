#!/usr/bin/env python3
"""stage-evknown1: event stores 1 of 2: earnings arrivals, SEC filing events, FinBERT news (quantum-navigator be333a6a 12-25, quantum-data/p2ed, plan:P20). Rows visible before 2026-12-28 00:00 ET are served at
their own visible_at (door_basis backfill_rule) instead of the first store build that held them; rows from 2026-12-28 on keep the
build floor. revisions.from changes; earnings_release_arrivals_v1 also gets stamping.unsafe_fields on bz_sched_time_et (always null: the
builder joins the current schedule file, which Benzinga overwrites at the print; quantum-reviewer 5da3207a). FROM env overrides the date. Applies on BASE (default: the live registry)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
FROM = os.environ.get('FROM', '2026-12-28')
WAS = {'earnings_release_arrivals_v1': None, 'sec_filing_events_v2': '2026-12-13', 'news_finbert_v1': None}   # name -> revisions.from it must have now
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n, was in WAS.items():
    rv = by[n]['revisions']; assert rv.get('from') == was and not rv.get('backfill_floor'), (n, rv); rv['from'] = FROM
st = by['earnings_release_arrivals_v1']['stamping']; assert 'unsafe_fields' not in st, st
st['unsafe_fields'] = {'fields': ['bz_sched_time_et'], 'before': '9999-12-31', 'note': 'bz_sched_time_et is the CURRENT Benzinga schedule time, overwritten at the print (108 of 337 first versions since 2026-11-20 differ from the last capture before release): always null. The schedule as known is benzinga_earnings_vintages_v1.'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
