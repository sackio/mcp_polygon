#!/usr/bin/env python3
"""stage-k13: sec_13d_filings and sec_13d_filings_2004_2012_v1: key [ticker] -> [ticker, accession], event_time_col available_at -> acceptedAt.
available_at became the EDGAR release time on 2026-12-23 (navigator a3d5a408). As the event time it (1) put every filing of a ticker held overnight at
06:10 ET, where key [ticker] stored them as versions of one row, and (2) gave a restamped filing a second event time, so it was served twice.
acceptedAt never moves. Visibility is unchanged: avail_col stays available_at. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] in ('sec_13d_filings', 'sec_13d_filings_2004_2012_v1'):
        assert d['key'] == ['ticker'] and d['event_time_col'] == 'available_at' and d['entity_col'] == 'ticker'
        d['key'] = ['ticker', 'accession']; d['event_time_col'] = 'acceptedAt'
        d['planted_future'] = {'key': {'ticker': '__planted__', 'accession': '__planted__'}}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
