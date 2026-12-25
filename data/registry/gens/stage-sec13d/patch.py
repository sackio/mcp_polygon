#!/usr/bin/env python3
"""stage-sec13d: sec_13d_filings CHANGED (plan:P20). Key (ticker, accession) -> (accession), new column ticker_asof.
Signed with conditions quantum-reviewer@517c312 (receipt stage-sec13d_6f47effc30b7.json): send it the final hash, FROM and CAPTURES_FROM before publishing; no re-sign needed if only those change.
Tested 2026-12-25: scratch store build keeps 77,234 of 77,234 filings, no null keys, visible_at within 60 s after available_at, ticker_asof equal to the file.
Why: ticker is SEC's mapping today, null on 35,710 of 77,234 filings (a store drops rows with a null key column), and when the mapping changes the same filing gets a second key.
Go-day order: apply sec_13dg_stakes.diff to builders/, run it for d, capture (that capture = CAPTURES_FROM), run this, publish, full store rebuild by quantum-data at once
(a changed key makes every read of the store fail until the rebuild). Env: BASE = registry to apply on (default live); FROM = day of the publish; CAPTURES_FROM = first capture that has ticker_asof."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); n = 'sec_13d_filings'
FROM = os.environ.get('FROM', '2026-12-28'); CAP = os.environ.get('CAPTURES_FROM', f'{FROM}T00:00:00Z')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; e = next(d for d in ds if d['name'] == n)
assert e['key'] == ['ticker', 'accession'], e['key']
e.update(key=['accession'], entity_col='ticker_asof', pit_from='2013-01-02', planted_future={'key': {'accession': '__planted__'}})
e['schema'] = {**e['schema'], 'ticker_asof': 'string'}; have = set(pq.read_schema(f'{G}/out/{n}.parquet').names); assert set(e['schema']) == have, set(e['schema']) ^ have
e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'stamp_trusted': True,
    'unsafe_fields': {'fields': ['ticker'], 'before': '9999-12-31', 'note': "SEC's current company_tickers mapping, not the ticker on the filing date: use ticker_asof"}}
e['revisions'] = {'class': 'versioned', 'from': FROM, 'captures_from': CAP}
e['provenance'] = {'kind': 'fact', 'producer': 'builders/sec_13dg_stakes.py: SC 13D and 13D/A filings, one row per accession (EDGAR headers and cover pages, scraped by apis). available_at = EDGAR acceptance + 5 min, or 06:10 ET on the filing date if EDGAR held it overnight. ticker_asof = the target CIK\'s ticker in the latest listing snapshot on or before the filing date; a CIK that has left the listings keeps its last ticker; null when it had none. percentOfClass = the largest single reporting-person line. Filings are captured the next morning (06:02 ET build); history is served at each filing\'s EDGAR release time, so a live read has a filing later than a replay of the same moment shows it.'}
al = live.get('aliases') or {}; out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
json.dump({n: e}, open(f'{G}/entry.json', 'w'), indent=1, ensure_ascii=False); print('gen', out['generation'], n, Q.entry_sha256(e))
