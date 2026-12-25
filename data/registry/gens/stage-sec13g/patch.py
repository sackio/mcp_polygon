#!/usr/bin/env python3
"""stage-sec13g: DRAFT entry sec_13g_filings (thread-quantum-data-12 2bb133d3, plan:P20). Not for signing until apis has refilled percentOfClass.
On the go: publish stage-sec13d first (its diff also adds ticker_asof to the 13G file; same diff here), run the builder, then build. BASE env = registry to apply on (default live); FROM env = day of the first build."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28'); n = 'sec_13g_filings'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; by = {d['name']: d for d in ds}; assert n not in by
e = copy.deepcopy(by['sec_13d_filings']); e['revisions'] = {}; have = pq.read_schema(f'{G}/out/{n}.parquet').names
e.update(name=n, key=['accession'], event_time_col='acceptedAt', entity_col='ticker_asof', pit_from='2013-01-02', planted_future={'key': {'accession': '__planted__'}})
e['schema'] = {**e['schema'], 'ticker_asof': 'string'}; assert set(e['schema']) == set(have), set(e['schema']) ^ set(have)
e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'stamp_trusted': True,
    'unsafe_fields': {'fields': ['ticker'], 'before': f'{FROM}T00:00:00Z', 'note': "SEC's current company_tickers mapping, not the ticker on the filing date: use ticker_asof"}}
e['revisions'] = {'class': 'versioned', 'from': FROM}
e['provenance'] = {'kind': 'fact', 'producer': 'builders/sec_13dg_stakes.py: SC 13G and 13G/A filings, one row per accession (EDGAR headers and cover pages, scraped by apis). available_at = EDGAR acceptance + 5 min, or 06:10 ET on the filing date if EDGAR held it overnight. ticker_asof = the target CIK\'s ticker in the latest listing snapshot on or before the filing date; a CIK that has left the listings keeps its last ticker. percentOfClass = the largest single reporting-person line.'}
e['storage'] = {'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{n}'}
ds.append(e); al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
json.dump({n: e}, open(f'{G}/entry.json', 'w'), indent=1, ensure_ascii=False); print('gen', out['generation'], n, Q.entry_sha256(e))
