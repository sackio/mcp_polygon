#!/usr/bin/env python3
"""stage-three: stage-from3 + stage-cbxhol + stage-stmx in one publish (generation 369b2cbab12c, all signed, quantum-reviewer@d90b77e). Run right before the
publish: re-applies each signed change when the live file has gained rows since staging. Refuses when a live row would be lost. plan:P20"""
import sys, pandas as pd, pyarrow.parquet as pq
L, O = '/mnt/server6_nvme_c/massive-refdata/', 'gens/stage-three/out/'
s = open('gens/stage-cbxhol/cboe_index_daily_pit_v1.py').read(); ns = {'__file__': '/x/y.py'}; exec(s[:s.rindex('\nmain()')], ns)
n = pq.read_table(L + 'cboe_index_daily_pit_v1.parquet').to_pandas(); m = n.available_basis.str.startswith('modelled'); was = n.available_at.copy()
n.loc[m, 'available_at'] = pd.Series(ns['release'](n.date[m]), index=n.index[m]).astype('datetime64[us, UTC]'); n['available_at'] = n.available_at.astype('datetime64[us, UTC]')
assert (n.available_at >= was).all() and (n.available_at != was).sum() == 34, 'expected exactly the 34 signed restamps'
n.to_parquet(O + 'cboe_index_daily_pit_v1.parquet', index=False)
bad = 0
for f, k in (('cboe_index_daily_pit_v1', ['symbol', 'date', 'close']), ('fomc_calendar_v3_pit', ['decision_date']), ('tsa_checkpoint_daily', ['date']), ('security_type_monthend_pit_v1', ['snap', 'ticker'])):
    a, b = pq.read_table(L + f + '.parquet', columns=k).to_pandas().astype(str), pq.read_table(O + f + '.parquet', columns=k).to_pandas().astype(str)
    lost = a.merge(b.drop_duplicates(), how='left', indicator=True)._merge.eq('left_only').sum(); print(f, 'live', len(a), 'staged', len(b), 'live rows missing from staged', lost); bad += lost
sys.exit(f'REFUSED: rebuild the staged file first ({bad} live rows would be lost)' if bad else 0)
