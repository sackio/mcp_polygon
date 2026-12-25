#!/usr/bin/env python3
"""stage-divrule: dividends_all and etf_dividends_proxyset are visible from 00:00 America/New_York on the ex-date, no longer from the declaration (a fund declares a year
of dividends at once, so rows showed months early; quantum-reviewer@33ce89c). Ex-date rule instead of a refusal: tradedesk 2e5375b6 measured that dividends_pit_v1 is
killed at the live books' memory limits and lacks some rows on their own ex-date. proxyset also leaves replay (modes [live], pit_from null). META=1 updates meta.json and
catalog.json the same way (under flock /tmp/wdcat.lock). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = ('dividends_all', 'etf_dividends_proxyset')
RULE = {'asof_cadence': 'minute', 'asof_basis': 'period', 'period_col': 'ex_dividend_date', 'release': {'bdays': 0, 'at': '08:00:00'}}
NOTE = 'visible from 08:00 ET on the ex-date (modelled). The declaration is not used: a fund declares up to a year of dividends at once. A row whose declaration date is after its ex-date (254,584 of 2,127,174, nearly all mutual funds) shows before it was declared: not point in time for mutual funds. To know a dividend ahead of its ex-date read dividends_pit_v1 or api_dividends.'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; was = {d['name']: Q.entry_sha256(d) for d in ds}; T = ['name\tentry_sha256\tnew_or_changed']
for d in ds:
    if d['name'] in N:
        assert d['stamping'].get('period_col') == 'declaration_date', d['name']
        d['stamping'] = dict(RULE); d['modes'] = ['live']; d['pit_from'] = None; d['provenance'] = dict(d['provenance'], producer=d['provenance']['producer'] + '; ' + NOTE); T.append(f"{d['name']}\t{Q.entry_sha256(d)}\tchanged")
assert len(T) == 3 and all(was[d['name']] == Q.entry_sha256(d) for d in ds if d['name'] not in N)
al = live.get('aliases') or {}; assert not [k for k, v in al.items() if v.get('dataset') in N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}; Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write('\n'.join(T) + '\n'); print('gen', out['generation'], *T[1:], sep='\n')
if os.environ.get('META'):
    def fix(e): e.pop('period_fallback', None); e.update(RULE, available_at=NOTE, pit_note=NOTE)
    for f, esc in (('meta.json', False), ('catalog.json', True)):
        j = json.load(open(f'{R}/{f}'))
        for n in N: fix(j[n] if f == 'meta.json' else next(x for x in j['datasets'] if x['name'] == n))
        open(f'{R}/{f}.dv', 'w').write(json.dumps(j, indent=1, ensure_ascii=esc)); os.replace(f'{R}/{f}.dv', f'{R}/{f}'); print('updated', f)
