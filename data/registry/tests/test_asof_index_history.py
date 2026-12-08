"""asof_index a9b history is registry-driven (quantum-navigator DISPUTE massive/pj8 12-08): no id list in code. A new registry entry with
pit_from + a row rule qualifies with no code change; mode=derived does not; removing an entry's pit_from removes its history row."""
import os, sys, copy
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import asof_index as A, visible, json
src = open(A.__file__).read(); assert 'HISTORY_OK' not in src, 'an id list is back in asof_index'
A.V0 = {}; A.REG_E.clear(); A.REV.clear()
for d in json.load(open(os.path.join(A.REG, 'registry_v0.json')))['datasets']:
    A.REG_E[d['name']] = d; A.REV[d['name']] = d['revisions']['class']
    if d.get('pit_from'): A.V0[d['name']] = {'pit_from': d['pit_from']}
A.REG_E['zz_new_store'] = {'name': 'zz_new_store', 'pit_from': '2010-01-04', 'stamping': {'avail_col': 'available_at'}, 'revisions': {'class': 'versioned'}}
assert A.history_ok('zz_new_store'), 'a new registry entry with pit_from + row rule must qualify'
A.REG_E['zz_derived'] = dict(A.REG_E['zz_new_store'], mode='derived'); assert not A.history_ok('zz_derived')
assert not A.history_ok('stock_day_aggs_adj'), 'derived adj file must not get history'
rows, basis, _ = A.classify('vix_daily_cboe', {'path': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/vix_daily_cboe.parquet'}, visible)
assert rows[0][3] == 'row_rule' and 'revises:' in rows[0][6], rows[0]
e = copy.deepcopy(A.REG_E['vix_daily_cboe']); e.pop('pit_from'); A.REG_E['vix_daily_cboe'] = e; A.V0.pop('vix_daily_cboe')
rows2, _, _ = A.classify('vix_daily_cboe', {'path': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/vix_daily_cboe.parquet'}, visible)
assert rows2[0][3] == 'capture', rows2[0]
print('PASS: history follows the registry entry (pit_from + row rule, not derived); no id list in code')
