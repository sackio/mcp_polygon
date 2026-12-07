#!/usr/bin/env python3
"""Serving-only gen (12-07, quantum-navigator 5e6836bd): event:<name> aliases for every event series the evolver compiler
maps in EVENT_DS (pilot-100/tools/compile_rule.py l.288). col = the event date/time column; ticker_col set for per-ticker
series; filter for one release out of a multi-release calendar. Aliases are outside entry_sha256. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
def A(d_, col, tcol=None, flt=None, note=None):
    assert col in by[d_]['schema'], (d_, col); assert tcol is None or tcol in by[d_]['schema'], (d_, tcol)
    a = {'dataset': d_, 'col': col, 'event_col': col, 'ticker_col': tcol}
    if flt:
        for k in flt: assert k in by[d_]['schema'], (d_, k)
        a['filter'] = flt
    if note: a['note'] = note
    return a
NEW = {'earnings': A('benzinga_earnings_vintages_v1', 'date', 'ticker', note='scheduled dates visible ahead only from 2026-11-08 captures; earnings_calendar_pit_v1 from 2026-10-20'),
       'fomc': A('fomc_calendar_v3_pit', 'decision_date'),
       'dividend': A('dividends_pit_v1', 'ex_dividend_date', 'ticker'),
       'split': A('split_factors_pit_v1', 'ex_date', 'ticker'),
       'sec_filing': A('sec_filing_events_v2', 'acceptanceDateTime', 'ticker_asof'),
       'news': A('benzinga_news_headlines_v2_intraday', 'published_at', 'tickers', note='tickers is list-valued: per-ticker by membership'),
       'pce_release': A('macro_release_calendar_pit_v1', 'release_ts_utc', flt={'release': 'pce'})}
for m in ('cpi', 'nfp', 'ppi'): NEW[m] = A('macro_release_calendar_pit_v1', 'release_ts_utc', flt={'release': m})
for k, a in NEW.items(): assert 'event:' + k not in al, k; al['event:' + k] = a
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
