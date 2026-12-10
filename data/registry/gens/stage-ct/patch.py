#!/usr/bin/env python3
"""asof:CONTRACT:shares_per_contract (thread-quantum-navigator-1 ecbd7200: replaces the hard-coded multiplier 100 in compile_rule.py; plan:P20).
Aliases keyed by the needs-registry need name onto existing registered datasets; aliases only, no entry changes. Patched onto the live gen."""


import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); names = {d['name'] for d in ds}
TY = {'dataset': 'treasury_yields_daily', 'event_col': 'date', 'ticker_col': None}
AV = lambda s: {'dataset': 'alfred_vintages_v1', 'col': 'value', 'event_col': 'date', 'ticker_col': None, 'filter': {'series': s}}
MS = lambda s, t: {'dataset': 'macro_surprise_alfred_v1', 'col': 'first_print', 'event_col': 'ref_date', 'ticker_col': None, 'filter': {'series': s, 'transform': t}}
FA = lambda c: {'dataset': 'fundamentals_asfiled_v1', 'col': c, 'event_col': None, 'ticker_col': None, 'note': 'fundamentals_asfiled_v1 entity is cik; ticker via cik_ticker_monthend_pit_v1'}
NS = {'dataset': 'benzinga_news_sentiment_daily', 'col': 'tone_tx', 'event_col': None, 'ticker_col': 'ticker', 'note': 'declared default NEWSSENTIMENT source (benzinga); no Polygon news-sentiment store exists'}
A = lambda ds_, col, ev=None, tk=None, note=None, **kw: dict({'dataset': ds_, 'col': col, 'event_col': ev, 'ticker_col': tk}, **({'note': note} if note else {}), **kw)
NEW = {'asof:CONTRACT:shares_per_contract': A('massive_rest_option_contracts', 'shares_per_contract', None, 'ticker', 'per OPRA contract ticker as pulled (pulled_at) from 2026-11-30 only; no row before that, so earlier contracts have no served value'),}
for k, v in NEW.items():
    assert k not in al, k
    d = next(x for x in ds if x['name'] == v['dataset']); cols = set(d['schema'])
    for c in ('col', 'event_col', 'ticker_col'):
        assert v[c] is None or v[c] in cols, (k, c, v[c])
    al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(al), '+', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
