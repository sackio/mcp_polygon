#!/usr/bin/env python3
"""ticker_renames_pit_v1 entry text (quantum-reviewer non-blocking notes on gen 750447b07867, via quantum-data 12-10; plan:P20):
producer states the CIK-row rule from mcp_polygon@beb7589, schema gains known_basis. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
e = next(d for d in ds if d['name'] == 'ticker_renames_pit_v1')
e['schema'] = dict(e['schema'], known_basis='string')
e['provenance']['producer'] = ('data/registry/builders/ticker_renames_pit.py (mcp_polygon@beb7589) over quantum-data ticker_events (Massive ticker_change by '
    'composite FIGI; source figi) and cik_ticker_map (same CIK, consecutive month-end tickers within 62 days; source cik). known_at: figi rows = '
    'effective 00:00 ET (announcements not held: late, never early); cik rows = max(effective 00:00 ET, available_at of the linking evidence, the '
    'cik_ticker_monthend_pit_v1 row for the new ticker\'s first snapshot), dropped when no such row exists. known_basis = effective_00ET | '
    'evidence_available_at. FIGI rows contradicted by index history and Massive bars dropped: A->AWD, HONI->HON, NWSA->NWSAV.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
