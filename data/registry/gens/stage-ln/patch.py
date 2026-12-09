#!/usr/bin/env python3
"""Signed gen (12-09, quantum-navigator 18:59Z + 19:02Z, quantum-reviewer 19:03Z, plan:P20).
1. exchange_listing_notices_v2 NEW (replay door /qf/v1/listing-notices with sec_filing_events_v2 Item 3.01): EDGAR filings
   (8-K deficiency, 25-NSE, 25, 8-A12B) by filedDate; daily cadence on period filedDate, so a row is visible from 00:00 ET of
   the day after its EDGAR filing date. IPO rows carry no filedDate and are never visible.
2. congress_ptr_public_v1 NEW: per-PTR public time (House listing 09:15 ET next listing / Senate next weekday 09:30 ET,
   MODELLED; measured first-seen where we saw it). The door's congress path serves congress_trades_v2.parquet trade rows from
   their filing's available_at (minute + 60 s).
3. stock_day_aggs_unadj_pit_v1 CHANGED (provenance only; the stamp is in the data, restamp quantum-data/p1dh): o/h/l/c of
   MODELLED rows visible at D 17:16:00 ET (measured landing_log first_seen 17:15:02-17:15:03 ET, 9 sessions 11-25..12-08,
   provisional to 20); a session first seen later is stamped at its measured first_seen. Replaces 14:55:59 ET next session.
Base = live registry_v0.json (env BASE overrides)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
cat = json.load(open(f'{R}/catalog.json')); cat = cat.get('datasets', cat)
cat = cat if isinstance(cat, dict) else {c['name']: c for c in cat}
T = {'string': 'string', 'double': 'float64', 'int64': 'int64', 'timestamp[ns]': 'string', 'timestamp[ns, tz=UTC]': 'string', 'bool': 'bool'}
schema = lambda n: {c: T.get(t, 'string') for c, t in cat[n]['columns']}
REF = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
common = {'publisher': 'massive', 'owner': 'massive', 'stores': [{'store': 'longterm', 'retention_days': None}],
          'modes': ['live', 'replay'], 'mode': 'reference'}
for n in ('exchange_listing_notices_v2', 'congress_ptr_public_v1'):
    assert n not in by, n
ds.append({'name': 'exchange_listing_notices_v2', **common, 'schema': schema('exchange_listing_notices_v2'),
           'key': ['accessionNumber', 'eventType'], 'event_time_col': 'filedDate',
           'stamping': {'asof_cadence': 'daily', 'asof_basis': 'period', 'period_col': 'filedDate',
                        'release': {'calendar': 'XNYS', 'bdays': 1, 'at': '16:00:00'}},
           'frontier': {'kind': 'schedule', 'schedule': 'daily refresh_misc (registry-daily-regen 07:00 America/New_York)'},
           'revisions': {'class': 'immutable'}, 'pit_from': '2005-01-03',
           'provenance': {'kind': 'computed', 'producer': 'data/registry/builders/exchange_listing_notices_v2.py (sackio/mcp_polygon) from EDGAR filings: '
                          '8-K listing deficiency, 25-NSE (exchange-initiated delisting), 25, 8-A12B; visible at the next XNYS session after filedDate at '
                          '16:00 ET: our daily regen (registry-regen 07:00 ET) lands a filing date the next session, first captured 07:46-11:42 ET '
                          'over 11-17..12-09 and 15:47 ET on 11-16 (snapshot captures, quantum-reviewer ad622a1 rule 5). Rows with no filedDate (IPO calendar) are never visible. '
                          'Served on the replay door as /qf/v1/listing-notices with sec_filing_events_v2 Item 3.01 rows (minute, EDGAR acceptance).'},
           'planted_future': {'key': {'accessionNumber': '__planted__', 'eventType': '__planted__'}},
           'storage': {'format': 'file', 'location': REF, 'glob': 'exchange_listing_notices_v2.parquet'}, 'entity_col': 'tickers'})
ds.append({'name': 'congress_ptr_public_v1', **common, 'schema': schema('congress_ptr_public_v1'),
           'key': ['filingId'], 'event_time_col': 'filedDate',
           'stamping': {'asof_cadence': 'minute', 'avail_col': ['available_at', 'first_seen_at'], 'avail_offset_s': 60},
           'frontier': {'kind': 'schedule', 'schedule': 'daily refresh_misc + congress_firstseen trigger'},
           'revisions': {'class': 'unconfirmed'}, 'pit_from': '2013-01-02',
           'provenance': {'kind': 'model', 'producer': 'data/registry/builders/congress_ptr_public.py (sackio/mcp_polygon): when each PTR became public. '
                          'basis house_lm_next_listing_0915 (8,259) and date_next_weekday_0930 (2,356) are MODELLED from the House PDF Last-Modified / '
                          'Senate eFD date; firstseen_measured (77) is our first capture. Stamp: the later of available_at and first_seen_at, + 60 s, then minute + 60 s, so the House 09:15 model '
                          'shows at 09:17:00 ET (House 11-11 and 12-01 were first seen 09:16:13 and 09:16:19 ET, quantum-reviewer ad622a1). The replay door path /qf/v1/congress-trades serves '
                          'congress_trades_v2.parquet trade rows (parsed from the PTR document, which is immutable once filed; an amendment is a new '
                          'filing) from their filing\'s stamp; filingStatus (Deleted/Amended, learned later) is never served. Caveat: trade rows are parser output of today\'s parser.',
                          'cutoff': '2026-12-09T14:00:00-05:00'},
           'planted_future': {'key': {'filingId': '__planted__'}},
           'storage': {'format': 'file', 'location': REF, 'glob': 'congress_ptr_public_v1.parquet'}, 'entity_col': 'member'})
d = by['stock_day_aggs_unadj_pit_v1']
d['provenance']['producer'] = d['provenance']['producer'].split(' | release 12-09:')[0] + (
    ' | release 12-09: o/h/l/c of MODELLED rows visible at D 17:16:00 ET (quantum-navigator 19:02Z, quantum-reviewer 19:03Z): measured '
    'landing_log.tsv first_seen 17:15:02-17:15:03 ET over 9 sessions 11-25..12-08, provisional until 20; a session first seen later is '
    'stamped at its measured first_seen. Replaces 14:55:59 ET next XNYS session (navigator 11-29, a MISTAKE: replay one session behind live). '
    'v/transactions keep unsafe_fields. Exposure (quantum-data p1dh, measured 12-09): modelled rows carry the vendor final; over 11-14..12-08 '
    'final OHLC differs from the 17:10 first print on 67 of 202,425 keys, which would show the final from 17:16 ET.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
