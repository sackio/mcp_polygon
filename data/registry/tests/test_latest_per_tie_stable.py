#!/usr/bin/env python3
"""latest_per tie-break (quantum-data 12-10, financials_asfiled_v1 cik 0001089297): two versions of one key with the same
visible_at. visible() must serve the LATER row in file order, as qf_data::registry::visible does (quantum-feed@e0c2fa703).
RED on the old code: sort_values('_v') is quicksort, so the row served on a tie was arbitrary.
Usage: python3 tests/test_latest_per_tie_stable.py"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import visible

N = 'test_latest_per_tie_stable'
E = {'name': N, 'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['k']}
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E
U = lambda s: pd.Timestamp(s, tz='UTC')
rows = []
for i in range(500):   # big enough that numpy's quicksort leaves insertion sort; mixed times so the sort really moves rows
    t = U('2021-05-17 18:27') + pd.Timedelta(minutes=(i * 7919) % 97)
    rows += [{'k': i, 'ver': 'first', 'available_at': t}, {'k': i, 'ver': 'second', 'available_at': t}]
df = pd.DataFrame(rows)
out = visible.visible(N, df, U('2022-01-01'))
wrong = int((out.ver != 'second').sum())
ok = len(out) == 500 and wrong == 0
print('PASS' if ok else 'FAIL', f'tie -> later row in file order: {len(out)} keys, {wrong} served the earlier row')
sys.exit(0 if ok else 1)
