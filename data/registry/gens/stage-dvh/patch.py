#!/usr/bin/env python3
"""Stage gen dvh (12-07): dividends_pit_v1 history (navigator-8 27fea99c; restamp quantum-data b51893d0, quantum-feed@5efded2d0):
rows with no declaration_date are known at min(ex_dividend_date 00:00 ET, first_seen) (basis modelled_ex_date, first-captured version
only; revisions keep first_seen; 0 of 933 revisions stamped before first_seen). pit_from 2004-01-02: coverage measured 12-07 - every
ex-date year 2004+ has 4/yr for KO, JNJ, XOM, PG, IBM, GE, MO, SPY and 12/yr for O; 2003 is partial (feed starts late 2003);
S&P 500 members paying in-year .66 (2004) .70 (2008) .71 (2012) .75 (2016). The 2017 row jump is fund/money-market tickers (9k -> 32k
tickers), not depth per payer. Storage stripped until quantum-data rebuilds the store on the restamped file. Reviewer re-sign.
Usage: QF_PIPELINE=<qf> patch.py"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'dividends_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))
for d in live['datasets']:
    if d['name'] == N:
        d['pit_from'] = '2004-01-02'; d['provenance']['kind'] = 'model'; d['provenance']['cutoff'] = '2026-11-25T23:59:59-05:00'   # first capture; modelled stamps before
        if os.environ.get('DV_STORE'): d['storage'] = {'format': 'versions', 'location': os.environ['DV_STORE']}; d['mode'] = 'reference'
        else: d.pop('storage', None); d.pop('mode', None)
        h = Q.entry_sha256(d)
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{h}\tchanged\n')
a = json.load(open(f'{R}/asof_v0.json'))
if N in a['datasets']:
    a['datasets'][N]['pit_from'] = '2004-01-02'; json.dump(a, open(f'{R}/asof_v0.json.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(f'{R}/asof_v0.json.tmp', f'{R}/asof_v0.json')
print('gen', out['generation'], N, h)
