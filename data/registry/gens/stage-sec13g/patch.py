#!/usr/bin/env python3
"""stage-sec13g: NEW entry sec_13g_filings (thread-quantum-data-12 2bb133d3, 751b86bc), after the apis refill of percentOfClass. Goes without stage-sec13d: the builder adds ticker_asof to the 13G file only until then. plan:P20
BASE env = registry to apply on (default live); FROM env = day of the first build. META=1 updates the meta.json and catalog.json rows (under flock /tmp/wdcat.lock)."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28'); n = 'sec_13g_filings'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; by = {d['name']: d for d in ds}; assert n not in by
e = copy.deepcopy(by['sec_13d_filings']); e['revisions'] = {}; have = pq.read_schema(f'{G}/out/{n}.parquet').names
e.update(name=n, key=['accession'], event_time_col='acceptedAt', entity_col='ticker_asof', pit_from='2013-01-02', planted_future={'key': {'accession': '__planted__'}})
e['schema'] = {**e['schema'], 'ticker_asof': 'string'}; assert set(e['schema']) == set(have), set(e['schema']) ^ set(have)
e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'stamp_trusted': True,
    'unsafe_fields': {'fields': ['ticker'], 'before': '9999-12-31', 'note': "SEC's current company_tickers mapping, not the ticker on the filing date: use ticker_asof"}}
e['revisions'] = {'class': 'versioned', 'from': FROM}
e['provenance'] = {'kind': 'fact', 'producer': 'builders/sec_13dg_stakes.py: SC 13G and 13G/A filings, one row per accession (EDGAR headers and cover pages, scraped by apis). available_at = EDGAR acceptance + 5 min, or 06:10 ET on the filing date if EDGAR held it overnight. ticker_asof = the target CIK\'s ticker in the latest listing snapshot on or before the filing date; a CIK that has left the listings keeps its last ticker. percentOfClass = the largest single reporting-person line.'}
e['storage'] = {'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{n}'}
ds.append(e); al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
json.dump({n: e}, open(f'{G}/entry.json', 'w'), indent=1, ensure_ascii=False); print('gen', out['generation'], n, Q.entry_sha256(e))
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{n}\t{Q.entry_sha256(e)}\tnew\n')
if os.environ.get('META'):
    f = pq.ParquetFile(f'{G}/out/{n}.parquet'); cols = [[a.name, str(a.type)] for a in f.schema_arrow]
    def fix(x, cat):
        t = x['traps']
        for a, b in (('(~23% null in 13G)', '(null = unknown: 277 of 54,691 SCHEDULE 13G rows, 26,574 of 285,580 SC 13G rows, after the 2026-12-25 refill)'),
                     ('join on targetCik or cusip for PIT', 'for the ticker as of the filing date use ticker_asof (6% null), or join on targetCik or cusip'),
                     ('779 accessions apis could not parse are dropped', '1 accession apis could not parse is dropped (2026-12-25)')):
            assert a in t or b in t, a; t = t.replace(a, b)
        x.update(traps=t, avail_col='available_at', asof_cadence='minute', asof_cadence_basis='available_at is an exact release time (stage-sec13g)',
                 description='SC 13G and 13G/A filings (passive >5% stakes: institutions, index funds, exempt holders), one row per filing, filed 2013-01-02 on, 340,271 rows on 2026-12-25. acceptedAt 100%, cusip 89%, percentOfClass 92%, ticker 62%, ticker_asof 94%.')
        if cat: x['columns'] = cols; x['rows'] = f.metadata.num_rows
    for p, esc in (('meta.json', False), ('catalog.json', True)):
        j = json.load(open(f'{R}/{p}')); fix(j[n] if p[0] == 'm' else next(d for d in j['datasets'] if d['name'] == n), p[0] == 'c')
        open(f'{R}/{p}.g', 'w').write(json.dumps(j, indent=1, ensure_ascii=esc)); os.replace(f'{R}/{p}.g', f'{R}/{p}'); print('updated', p)
