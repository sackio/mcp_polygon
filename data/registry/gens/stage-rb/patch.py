#!/usr/bin/env python3
"""Signed gen (12-09, quantum-navigator 02:10Z/02:20Z, plan:P20): sec_filing_events_v2 coverage start in the registry entry.
as_known_from = 20220103 (first acceptance in the store): the engine refuses a read before it instead of returning an empty store
(catalog asof_refuse_before 2022-01-03 does the same for load.py); the producer text names EDGAR full-index (from 1993) as the source for earlier history (not built).
Base = live registry_v0.json (env BASE overrides)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
d = by['sec_filing_events_v2']
d['as_known_from'] = '20220103'
d['provenance']['producer'] = d['provenance']['producer'].split('; coverage from')[0] + ('; coverage from 2022-01-03 (as_known_from: an earlier read is refused, '
    'not served empty); backfill candidate: EDGAR full-index https://www.sec.gov/Archives/edgar/full-index/YYYY/QTRn/ (form, company, cik, filing date '
    'from 1993; acceptance time needs each filing header; existing partial sec_filings_index_2010 is refused, no pit_from). Not built.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
