#!/usr/bin/env python3
"""stage-lvm2: levinv_map_pit_v1 RESTATED from builder mcp_polygon@6fb7bbd (quantum-data, navigator 73b3f9ee): new columns live,
proxy_ticker, proxy_beta, proxy_corr, proxy_n; inputs gain total_returns_daily_v1 + dollar_volume_rank_pit_v1. Rows 3,031 -> 5,023.
Key, latest_per [ticker], derived_asof stamping unchanged. Gate: --cut rebuild == stored rows visible at t, 3/3 EQUAL (2024-06-15,
2026-11-30, 2026-12-18 14:29:59Z). massive/p11y. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
assert {'total_returns_daily_v1', 'dollar_volume_rank_pit_v1'} <= set(old)
e = E['levinv_map_pit_v1']; assert 'live' not in e['schema']
e['schema'] = {'ticker': 'string', 'name': 'string', 'class': 'string', 'multiplier': 'float64', 'direction': 'int8',
               'leverage': 'float64', 'underlying_ticker': 'string', 'live': 'bool', 'proxy_ticker': 'string',
               'proxy_beta': 'float64', 'proxy_corr': 'float64', 'proxy_n': 'int32', 'rule': 'string',
               'available_at': 'timestamp_ns_utc', 'inputs_visible_at': 'timestamp_ns_utc'}
e['provenance'] = {'kind': 'derived_asof',
    'inputs': ['levinv_etfs_splice_v1', 'cik_ticker_monthend_pit_v1', 'total_returns_daily_v1', 'dollar_volume_rank_pit_v1'],
    'producer': (
    'data/registry/builders/levinv_map_pit_v1.py (mcp_polygon@6fb7bbd): each row computed at one levinv_etfs_splice_v1 snapshot S '
    'from input rows visible by S. Fund name parsed by rule (explicit_x | ultrapro | ultra | double | triple | plain | not_levinv | '
    'unparsed) into multiplier, direction, leverage = direction * multiplier. underlying_ticker = an all-caps name token that is a '
    'ticker in cik_ticker_monthend_pit_v1 rows visible by S (not the fund\'s own), dropped when the returns contradict it. '
    'live = false for a fund missing from snapshot S (a version at S). proxy_ticker/proxy_beta/proxy_corr/proxy_n = the best |corr| '
    'of daily ret_px (total_returns_daily_v1) over 60 sessions visible at S, against the dollar_volume_rank_pit_v1 ETF list plus the '
    'name token; null before 2024-01-02. available_at is the splice row\'s; inputs_visible_at = the newest input row used. '
    'A version where any value changes. 2026-12-22 restatement of history (3,031 -> 5,023 rows), not an append. '
    'Gate: --cut t rebuild == stored rows visible at t, 3/3 EQUAL (2024-06-15, 2026-11-30, 2026-12-18 14:29:59Z). '
    'No vendor leverage field (ETF Global levered_amount: 403 not entitled).')}
e['frontier'] = {'kind': 'schedule', 'schedule': 'on rebuild by quantum-data (builders/levinv_map_pit_v1.py); no timed refresh yet'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
