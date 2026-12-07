#!/usr/bin/env python3
"""Stage gen cg (12-07): CIK gate = OPERATING rule on every basis (quantum-navigator 12-07, mcp_polygon@ec08a75 / 73f5534) for
cik_ticker_monthend_pit_v1, security_type_monthend_pit_v1 (provenance) and cik_ticker_map (schema cik_basis + provenance).
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here. plan:P20"""
import json, os, sys, re
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
GATE = ("CIK gate (mcp_polygon@ec08a75, every basis): a cik is kept only if that CIK is OPERATING by the snap, i.e. its first periodic report "
    "(10-K/10-Q/20-F/40-F/N-CSR/NPORT-P...) or first exchange registration (8-A12B/12G, 8-K12B/12G3) is on or before the snap "
    "(builders/cik_recover.operating_from over sec_first_filing first_periodic_date/first_listing_date). This nulls the vendor's back-dated "
    "current cik (DIS 2003 shows 0001744489), registration-only holdcos (0001744489 2018-06..2019-02, listed 2019-03-20) and non-issuer CIKs "
    "the vendor attaches (13F filers, advisers: AAC -> Renaissance Technologies). Nulled 204,333 rows, 2,627 tickers; then recovered from EDGAR "
    "names (builders/cik_recover.py: the matched name covers the snap date and the CIK is operating by it, build fails otherwise; 37,378 "
    "recovered: unique 36,490, dominant 888). cik_basis vendor | unique | dominant (one candidate with >= 5x the filings of the next) | null. "
    "Still null: mostly ETFs (adviser CIKs), ADRs, ETNs, index and preferred lines, and IPO months before the 8-A (4,781 rows, 1,029 recovered).")
rx = re.compile(r"CIK gate: the vendor back-dates.*?MIC 2013\. ", re.S)
for d in ds:
    if d['name'] in ('cik_ticker_monthend_pit_v1', 'security_type_monthend_pit_v1'):
        p = d['provenance']['producer']; assert rx.search(p), d['name']
        d['provenance']['producer'] = rx.sub(GATE + ' ', p, count=1)
    if d['name'] == 'cik_ticker_map':
        d['schema']['cik_basis'] = 'string'
        d['provenance']['producer'] += (' CIK gate + recovery (builders/cik_ticker_map_gate.py @73f5534, run after every daily update; the month-end rule): '
            "vendor pairs whose CIK never operates are dropped (1,702), first_snapshot is moved to the CIK's operating date (968; 76 pairs ending "
            'before it dropped), recovered pairs from cik_ticker_monthend_pit_v1 are added (424); cik_basis vendor | unique | dominant. Fails on a violation.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
