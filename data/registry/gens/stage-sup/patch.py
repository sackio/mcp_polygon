#!/usr/bin/env python3
"""Aliases on superseded datasets -> their api_* replacement (Ben #quantum-navigator 23:52Z "the books need to be updated to the
replacements"; navigator ASSIGN 12-12 23:53Z; plan:P20). Aliases only, no entry changes: serving-only gen, patched onto live.
Moved (column exists in store_api.FIELDS of the replacement):
  short interest x3 -> api_short_interest; dividends x3 -> api_dividends; event:news -> api_benzinga_news (published, ISO string).
Not moved: screen:day_bars (whole-market screen; api_day_aggs_unadj answers per ticker only), event:ipo (ipo_events_v1.event_date
has no single api_ipos column). Aliases on keyed_replaces datasets (fundamentals_asfiled_v1, sec_*) stay: those are not superseded."""

import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q, store_api as A
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))
ds = live['datasets']; al = dict(live.get('aliases') or {})
SI = lambda c: {'dataset': 'api_short_interest', 'col': c, 'event_col': None, 'ticker_col': 'ticker'}
DV = lambda c: {'dataset': 'api_dividends', 'col': c, 'event_col': 'ex_dividend_date', 'ticker_col': 'ticker'}
NEW = {'asof:FUNDAMENTAL:short_int': SI('short_interest'), 'asof:FUNDAMENTAL:short_interest': SI('short_interest'),
       'asof:FUNDAMENTAL:short_interest_ratio': SI('days_to_cover'),
       'asof:FUNDAMENTAL:dividend_cash': DV('cash_amount'), 'ref:dividends': DV('cash_amount'), 'event:dividend': DV('ex_dividend_date'),
       'event:news': {'dataset': 'api_benzinga_news', 'col': 'published', 'event_col': 'published', 'ticker_col': 'tickers',
                      'note': 'tickers is list-valued: per-ticker by membership; published is an ISO-8601 UTC string'}}
for k, v in NEW.items():
    assert k in al and al[k]['dataset'] in A.REPLACED and A.REPLACED[al[k]['dataset']] == v['dataset'], k
    for c in [v['col'], v.get('event_col'), v.get('ticker_col')]:
        assert c is None or c in A.FIELDS[v['dataset']], (k, c)
    al[k] = v
left = sorted(k for k, v in al.items() if v.get('dataset') in A.REPLACED)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n')
print('gen', out['generation'][:12], 'moved', len(NEW), 'still on superseded:', left)
