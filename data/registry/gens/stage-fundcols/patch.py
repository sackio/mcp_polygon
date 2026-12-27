#!/usr/bin/env python3
"""stage-fundcols: 65 columns more in fundamentals_asfiled_v1 and fundamentals_pit_v1 (thread-quantum-data-19 bf6fe0c2, quantum-data/p2ch). No
key, stamp or frontier change. Publish only after thread-quantum-data-19 says the live files carry the columns. BASE env = registry to
apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
C = json.load(open(f'{G}/fund_columns.json')); N = ('fundamentals_asfiled_v1', 'fundamentals_pit_v1'); assert set(C['add_to_schema_of']) == set(N) and len(C['columns']) == 65
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
num = [c for c, t in C['columns'].items() if t == 'float64']; rows = []
T = (' Columns added 2026-12: balance-sheet items (retained_earnings, accounts_receivable, accounts_payable, intangible_assets_net, ppe_net, preferred_stock) and _q / _ttm of'
     ' share_repurchases, rnd_expense, stock_comp, operating_expenses, cff, sga_expense, cfi, pretax_income, and _q of interest_expense and da: as first filed; _q = the quarter'
     ' (Q4 = full year minus nine months), _ttm = trailing twelve months, _concept = the SEC tag used. Null = not reported under those tags, never zero.')
for d in ds:
    if d['name'] in N:
        assert not set(C['columns']) & set(d['schema']); d['schema'].update(C['columns']); d['provenance']['producer'] += T
        for k, v in (('value_kind', 'number'), ('value_unit', 'usd')):
            if k in d: d[k].update({c: v for c in num})
        rows.append((d['name'], Q.entry_sha256(d)))
assert len(rows) == 2
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{a}\t{b}\tchanged\n' for a, b in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
