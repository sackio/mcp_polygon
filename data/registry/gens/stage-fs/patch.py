#!/usr/bin/env python3
"""stage-fs (on 649e16f5038f): benzinga_news_headlines_firstseen_v1 gains explode {col: tickers, as: ticker} and entity_col ticker,
so point reads filter by ticker (quantum-navigator ruling f5d88031 via quantum-data 64204cc6; keys {"ticker":["NVDA"]} was refused
"'ticker' is not a column"). Same shape as mind_event. No schema, key, stamping or storage change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('649e16f5038f'), live['generation']
ds = live['datasets']; e = {d['name']: d for d in ds}['benzinga_news_headlines_firstseen_v1']
assert 'explode' not in e and e['entity_col'] == 'tickers' and e['schema']['tickers'].startswith('list')
e['explode'] = {'col': 'tickers', 'as': 'ticker'}; e['entity_col'] = 'ticker'
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
