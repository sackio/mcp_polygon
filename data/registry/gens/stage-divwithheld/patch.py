#!/usr/bin/env python3
"""stage switch-1226/div: dividends_pit_v1 and dividends_hist_v1: 3 cash rows are withheld, no other change
election-set cash dividends (quantum-navigator f4193cb2, quantum-reviewer fe3ab9b9).
Changes provenance.producer in both entries and adds `exclude` to dividends_pit_v1. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'
OLD = 'or type unknown and more than 120 days;'
SAY = '. Withheld: the cash part of the cash-or-stock dividends in dividends_withheld.tsv (LADR 2015-12-08, ALEX 2017-11-28, CSE 2005-11-21), whose whole amount is in split_factors_pit_v1'
EX = {'path': '/mnt/nas/data/quantum/refdata/dividends_withheld.parquet', 'key': ['ticker'], 'on': 'ex_dividend_date', 'from': 'date_from', 'to': 'date_to'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}; rows = []
for n in ('dividends_pit_v1', 'dividends_hist_v1'):
    e, = [d for d in ds if d['name'] == n]; was = Q.entry_sha256(e); p = e['provenance']
    assert p['producer'].count(OLD) == 1 and 'Withheld' not in p['producer'] and 'exclude' not in e and e['stamping']['asof_cadence'] == 'minute'
    p['producer'] = p['producer'].replace(OLD, OLD) + SAY
    if n == 'dividends_pit_v1': e['exclude'] = EX
    rows.append((n, Q.entry_sha256(e), 'changed')); print(n, was, '->', rows[-1][1])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows)); print('gen', live['generation'][:12], '->', out['generation'])
# the build registry: the same, with the mask and the sources in this stage
for d in ds:
    if d['name'] == 'dividends_pit_v1': d['exclude'] = dict(EX, path=G + '/dividends_withheld.parquet')
json.dump({'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}, open(f'{G}/build_registry.json', 'w'))
c = json.load(open(f'{R}/catalog.json'))
for d in c['datasets']:
    if d['name'] == 'dividends_pit_v1': d['path'] = G + '/pit/dividends.parquet'
    if d['name'] == 'dividends_hist_v1': d['path'] = G + '/hist/dividends_hist_le20261031.parquet'
json.dump(c, open(f'{G}/regdir/catalog.json', 'w'))
