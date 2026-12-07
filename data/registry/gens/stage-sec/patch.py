#!/usr/bin/env python3
"""Stage gen sec (12-07): sec_filing_events_v2 stamp_trusted (acceptanceDateTime is EDGAR's publication stamp) with the reviewer's
condition (quantum-reviewer d412953): tickers, company, sic, stateOfIncorporation are CAPTURE-time metadata (apis), so they are
unsafe_fields on every row visible before live capture began (2026-11-01; bulk backfill captured 2026-10-31); the symbol is
ticker_asof (the CIK's listed ticker at filing time) - entity_col ticker_asof, and the tickers explode is dropped. Rows accepted
from 2026-11-01 carry fields captured within the nightly 3-day re-pull. Storage stripped until quantum-data rebuilds.
Usage: QF_PIPELINE=<qf> patch.py   (patches live; writes registry_v0.json + entries_to_sign.tsv here; asof_v0 in place)"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'sec_filing_events_v2'
UNSAFE = {'fields': ['tickers', 'company', 'sic', 'stateOfIncorporation'], 'before': '2026-11-01T00:00:00Z',
          'note': 'capture-time metadata (apis); live capture from 2026-11-01, earlier rows backfilled 2026-10-31 (quantum-reviewer d412953)'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))
for d in live['datasets']:
    if d['name'] == N:
        d['stamping']['stamp_trusted'] = True; d['stamping']['unsafe_fields'] = UNSAFE
        d.pop('explode', None); d.pop('storage', None); d.pop('mode', None); d['entity_col'] = 'ticker_asof'; h = Q.entry_sha256(d)
SESS = ('us_equity_rth_sessions_v1', 'us_equity_session_phases_v1')   # stamp_trusted, signed quantum-reviewer@40335cc on the rebuilt known_at (mcp_polygon@ac17610)
hs = {}
for d in live['datasets']:
    if d['name'] in SESS: d['stamping']['stamp_trusted'] = True; hs[d['name']] = Q.entry_sha256(d)
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{h}\tchanged\n' + ''.join(f'{k}\t{v}\tchanged\n' for k, v in hs.items()))
a = json.load(open(f'{R}/asof_v0.json'))
if N in a['datasets']:
    e = a['datasets'][N]; e.setdefault('stamping', {}).update({'stamp_trusted': True, 'unsafe_fields': UNSAFE}); e.pop('explode', None)
    json.dump(a, open(f'{R}/asof_v0.json.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(f'{R}/asof_v0.json.tmp', f'{R}/asof_v0.json')
for k in SESS:
    if k in a['datasets']: a['datasets'][k].setdefault('stamping', {})['stamp_trusted'] = True
json.dump(a, open(f'{R}/asof_v0.json.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(f'{R}/asof_v0.json.tmp', f'{R}/asof_v0.json')
print('gen', out['generation'], N, h, hs)
