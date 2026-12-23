#!/usr/bin/env python3
"""stage-sector: ticker_sector_pit_v1 restated on the reviewed ticker holders (stage-chr) and the filtered SIC file, fund months and absent months ended;
new columns gics_proxy_sector, gics_proxy_sector_code. File: gens/stage-sector/out. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'ticker_sector_pit_v1'); assert 'gics_proxy_sector' not in d['schema']
d['schema'].update({'gics_proxy_sector': 'string', 'gics_proxy_sector_code': 'int64'})
d['provenance']['producer'] += (". RESTATED 2026-12-23 (gens/stage-sector): (1) built on cik_ticker_monthend_pit_v1 with reviewed ticker holders; (2) a month the vendor types the ticker "
    "ETF, ETN, ETS, ETV or INDEX (or leaves untyped with a fund name) ends the stock label with a null-sector row, sector_source vendor_fund, reviewed exceptions excluded; (3) a ticker "
    "missing from a month-end snapshot counts as inactive, unless it traded on 5 or more days that month; a label ends at the second inactive month-end in a row, stamped by it; (4) "
    "sic_by_cik_pit_v1 no longer holds fund companies that carried their filing agent's code. 93,044 -> 51,638 rows, 27,637 -> 24,761 tickers. The rulings and vendor types behind (1) and (2) "
    "are partly later knowledge (see cik_ticker_monthend_pit_v1), so this is a record of the sector, not what a reader had then. gics_proxy_sector(_code) = "
    "taxonomy.sic_to_gics of the row's own SIC, a proxy, not the licensed GICS")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
