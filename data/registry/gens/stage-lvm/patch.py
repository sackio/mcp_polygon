#!/usr/bin/env python3
"""stage-lvm: levinv_map_pit_v1 NEW, derived_asof store over levinv_etfs_splice_v1 + cik_ticker_monthend_pit_v1, the same contract
as ticker_sector_pit_v1 (key [ticker, available_at], latest_per [ticker]). Builder mcp_polygon@40ae590 (quantum-data/p1pb);
gate: --cut rebuild == stored rows visible at t, 3/3 EQUAL (2019-03-01, 2025-06-01, 2026-12-01). quantum-data 2026-12-22 ASSIGN,
for quantum-navigator's levered-ETF study (Ben #quantum-navigator 12-21 22:33). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'levinv_map_pit_v1' not in old and {'levinv_etfs_splice_v1', 'cik_ticker_monthend_pit_v1'} <= set(old)
s = copy.deepcopy({d['name']: d for d in ds}['ticker_sector_pit_v1'])
s.update(name='levinv_map_pit_v1', owner='quantum-data',
         schema={'ticker': 'string', 'name': 'string', 'class': 'string', 'multiplier': 'float64', 'direction': 'int8',
                 'leverage': 'float64', 'underlying_ticker': 'string', 'rule': 'string', 'available_at': 'timestamp_ns_utc',
                 'inputs_visible_at': 'timestamp_ns_utc'},
         key=['ticker', 'available_at'], event_time_col='available_at',
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['ticker']},
         frontier={'kind': 'schedule', 'schedule': 'on rebuild by quantum-data (builders/levinv_map_pit_v1.py, append-only against the stored file); no timed refresh yet'},
         revisions={'class': 'versioned', 'from': '2016-10-31'}, pit_from='2016-10-31',
         provenance={'kind': 'derived_asof', 'inputs': ['levinv_etfs_splice_v1', 'cik_ticker_monthend_pit_v1'], 'producer': (
             'data/registry/builders/levinv_map_pit_v1.py (mcp_polygon@40ae590): each row from ONE levinv_etfs_splice_v1 row, its fund '
             'name parsed by rule (explicit_x | ultrapro | ultra | double | triple | plain | not_levinv | unparsed) into multiplier, '
             'direction, leverage = direction * multiplier; underlying_ticker = an all-caps name token that is a ticker in '
             'cik_ticker_monthend_pit_v1 rows visible at or before that splice row (not the fund\'s own). available_at and '
             'inputs_visible_at are the splice row\'s own. A version where the name or any derived value changes. Append-only. '
             'Gate: --cut t rebuild == stored rows visible at t, 3/3 EQUAL (2019-03-01, 2025-06-01, 2026-12-01). No vendor leverage '
             'field (ETF Global levered_amount: 403 not entitled).')},
         planted_future={'key': {'ticker': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/levinv_map_pit_v1'})
ds.append(s); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
