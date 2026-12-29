#!/usr/bin/env python3
"""stage-treastotals: treasury_auctions_pit_v1, the Fiscal Data totals served from totals_known_ts (quantum-data/p39o, 511f457c). BASE = registry it goes on.
DO NOT PUBLISH before quantum-data's DM: live before the file has the column, every past total disappears. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'treasury_auctions_pit_v1'
NOTE = (" total_tendered, total_accepted and primary_dealer_accepted come from Fiscal Data and can arrive months after the auction. They are served from "
        "totals_known_ts, the time our copy first held them. For totals already in the file when that column was added, it is result_ts. Totals that arrived "
        "between 2026-11-27 and 2026-12-27 are therefore served from result_ts, although we held them only later. totals_known_ts can be read before that "
        "time; it only says when our copy arrived and must not be used as a signal.")
OLD = "^(high_yield|high_discount_rate|high_investment_rate|bid_to_cover|total_tendered|total_accepted|indirect_accepted|direct_accepted|primary_dealer_accepted|has_result|source)$"
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == N); assert 'totals_known_ts' not in e['schema'] and e['stamping']['field_avail'] == {OLD: 'result_ts'}
e['schema']['totals_known_ts'] = 'timestamp_us_utc'
e['stamping']['field_avail'] = {"^(high_yield|high_discount_rate|high_investment_rate|bid_to_cover|indirect_accepted|direct_accepted|has_result|source)$": 'result_ts',
                                "^(total_tendered|total_accepted|primary_dealer_accepted)$": 'totals_known_ts'}
e['provenance']['producer'] += NOTE
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {N}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
