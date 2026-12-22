#!/usr/bin/env python3
"""stage-scr (on live gen 6227434d1635): NEW symphony_code_rank_pit_v1, per session D >= 2024-01-03 the CS tickers ranked by prior-session
dollar volume within their symphony code (Ben #quantum-navigator 12-22 03:48 symphony similar days; quantum-navigator 82edb86b;
quantum-data 46e92a1b). Shaped like earnings_overnight_rank_pit_v1. plan:P20"""
import copy, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
BUILDER = os.environ.get('SCR_BUILDER_SHA', 'f65cec9')
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('6227434d1635')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
assert 'symphony_code_rank_pit_v1' not in E
e = copy.deepcopy(E['earnings_overnight_rank_pit_v1'])
e['name'] = 'symphony_code_rank_pit_v1'
e['frontier'] = {'kind': 'schedule', 'schedule': 'on rebuild by quantum-data (selection_ranks_v1.py --only e)'}
e['schema'] = {'date': 'timestamp[us]', 'ticker': 'string', 'code': 'string', 'code_d5': 'string', 'T': 'string', 'V': 'string',
    'provisional': 'bool', 'code_date': 'timestamp[us]', 'prev_session': 'timestamp[us]', 'dollar_volume': 'float64', 'rank': 'int32',
    'available_at': 'timestamp_ns_utc', 'inputs_visible_at': 'int64'}
e['provenance'] = {'kind': 'derived_asof', 'inputs': ['symphony_ticker_v1', 'stock_day_aggs_unadj_pit_v1', 'cik_ticker_monthend_pit_v1', 'us_equity_rth_sessions_v1'],
    'producer': (f'data/registry/builders/selection_ranks_v1.py part e (--only e; mcp_polygon@{BUILDER}): session D >= 2024-01-03, type CS '
    '(newest month-end snapshot available by the cut). Each ticker gets its code from the newest symphony_ticker_v1 row visible at '
    'D 09:30 ET - 1 ns, not carried more than 5 sessions past its code_date. Rank is by prior-session first-version c*v within (D, code), '
    'ties by ticker, null if that bar was not visible by the cut. Kept: rank <= 50, plus the null ranks. available_at = inputs_visible_at = '
    'the cut (D 09:30 America/New_York - 1 ns). Build f65cec9: 674,859 rows, 746 sessions 2024-01-03..2026-12-22, 18 codes.')}
e['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/symphony_code_rank_pit_v1'}
ds.append(e); ds.sort(key=lambda x: x['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
