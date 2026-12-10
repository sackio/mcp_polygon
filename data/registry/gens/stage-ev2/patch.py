#!/usr/bin/env python3
"""needs-registry: sec:13d_13g_13f -> sec_13d_filings, macro:factors -> ff6_monthly_usa_v1 (quantum-navigator f2214c8c; plan:P20).
f13_select_v1_parquet not aliased: a study's selection output, not 13F data. Aliases only. Patched onto the live gen."""


import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); names = {d['name'] for d in ds}
TY = {'dataset': 'treasury_yields_daily', 'event_col': 'date', 'ticker_col': None}
A = lambda ds_, col, ev=None, tk=None, note=None, **kw: dict({'dataset': ds_, 'col': col, 'event_col': ev, 'ticker_col': tk}, **({'note': note} if note else {}), **kw)
NEW = {
  'sec:13d_13g_13f': A('sec_13d_filings', 'percentOfClass', None, 'ticker', 'SC 13D/13G filings (form, filer, percentOfClass) rows from 2013 by acceptedAt; registry pit_from 2026-11-15 (provenance computed)'),
  'macro:factors': A('ff6_monthly_usa_v1', 'value', 'period', None, 'Fama-French/AQR monthly factors as published (available_at, superseded_at); filter factor=<HML|RMW|CMA|MOM|...>'),
}
for k, v in NEW.items():
    if k in al: continue
    d = next(x for x in ds if x['name'] == v['dataset']); cols = set(d['schema'])
    for c in ('col', 'event_col', 'ticker_col'):
        assert v[c] is None or v[c] in cols, (k, c, v[c])
    al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(al), '+', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
