#!/usr/bin/env python3
"""universe:grp:sector_etfs + universe:grp:cs_default_25 onto cs_universe_v1 (navigator 21d82d49; thread-quantum-navigator-1; memo 8adf009b; plan:P20).
Held back from stage-al2 until quantum-data/m2d closed: cs_universe_v1 rebuilt over cik_ticker_monthend_pit_v1 gen 000e554d13a5 (rejected-CIK rows kept).
Aliases only, no entry changes. Patched onto the live gen."""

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
CS = lambda u: {'dataset': 'cs_universe_v1', 'col': 'member', 'event_col': None, 'ticker_col': 'ticker', 'filter': {'universe': u}, 'note': 'member as of t, keyed by composite FIGI; ticker = the FIGI ticker at that version'}
NEW = {'universe:grp:sector_etfs': CS('sector_etfs'), 'universe:grp:cs_default_25': CS('cs_default_25')}
for k, v in NEW.items():
    assert k not in al, k
    assert v['dataset'] in names, (k, v['dataset'])
    al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(al), '+', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
