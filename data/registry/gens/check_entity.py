#!/usr/bin/env python3
"""Publish gate (main 02:47Z via thread-quantum-navigator-9 2546a1c1): every entry with storage declares exactly one of
entity_col "<column in schema or key>" or market_wide: true. entity_col null is invalid, so is neither or both.
market_wide over an entity-like column (ticker, tickers, symbol, cik, or an id in the key) needs market_wide_reason.
Usage: check_entity.py <registry_v0.json>   exit 1 on any failure.   check_entity.py --red   runs the RED fixtures."""
import json, sys
ENT = {'ticker', 'tickers', 'symbol', 'cik'}

def problems(d):
    if not d.get('storage'): return []
    n, sc, key = d['name'], d.get('schema') or {}, d.get('key') or []
    has_e, mw = 'entity_col' in d, d.get('market_wide') is True
    if 'market_wide' in d and not mw: return [f'{n}: market_wide must be true or absent']
    if has_e and d['entity_col'] is None: return [f'{n}: entity_col null (declare the column or market_wide: true)']
    if has_e and mw: return [f'{n}: both entity_col and market_wide']
    if not has_e and not mw: return [f'{n}: neither entity_col nor market_wide']
    if has_e:
        c = d['entity_col']; ex = (d.get('explode') or {}).get('as')
        return [] if (c in sc or c in key or c == ex) else [f'{n}: entity_col {c!r} not in schema/key']
    hit = sorted((ENT & set(sc)) | ({'id'} & set(key)))
    if hit and not str(d.get('market_wide_reason') or '').strip():
        return [f'{n}: market_wide over {hit} without market_wide_reason']
    return []

def red():
    base = {'storage': {'x': 1}, 'schema': {'ticker': 'string', 'v': 'float64'}, 'key': ['ticker']}
    cases = [('entity_col null', {**base, 'name': 'f1', 'entity_col': None}, False),
             ('market_wide over ticker, no reason', {**base, 'name': 'f2', 'market_wide': True}, False),
             ('neither', {**base, 'name': 'f3'}, False),
             ('both', {**base, 'name': 'f4', 'entity_col': 'ticker', 'market_wide': True}, False),
             ('id in key, market_wide no reason', {'name': 'f5', 'storage': 1, 'schema': {'id': 'string'}, 'key': ['date', 'id'], 'market_wide': True}, False),
             ('entity_col ticker', {**base, 'name': 'g1', 'entity_col': 'ticker'}, True),
             ('market_wide with reason', {**base, 'name': 'g2', 'market_wide': True, 'market_wide_reason': 'macro print'}, True),
             ('unstored ignored', {'name': 'g3', 'entity_col': None}, True)]
    bad = [(t, problems(d)) for t, d, ok in cases if (not problems(d)) != ok]
    for t, d, ok in cases: print('GREEN' if ok else 'RED', 'case:', t, '->', problems(d) or 'ok')
    sys.exit(1 if bad else 0)

if __name__ == '__main__':
    if sys.argv[1:] == ['--red']: red()
    r = json.load(open(sys.argv[1])); p = [x for d in r['datasets'] for x in problems(d)]
    print('\n'.join(p) or 'entity gate ok'); print(len(p), 'failing of', sum(1 for d in r['datasets'] if d.get('storage')), 'stored'); sys.exit(1 if p else 0)
