"""cs_universe_sector_v1.held_snap_times: a live month-end snap is known once its file was held (quantum-reviewer 92544522).
Run: python3 -m pytest -q data/registry/builders/test_cs_universe_sector_held_snaps.py"""
import ast
import os

import pandas as pd

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'cs_universe_sector_v1.py')).read()
FN = next(n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == 'held_snap_times')
ns_ = {'pd': pd, 'HELD_SNAPS_AFTER': '2026-12-31'}
exec(compile(ast.Module([FN], []), 'held_snap_times', 'exec'), ns_)
held_snap_times = ns_['held_snap_times']


def test_new_snaps_wait_for_the_store_and_old_rows_keep_their_stamps():
    t = 1_798_805_874_549_167_000   # past 2**53: a float64 detour would change the last digits
    rows = [('2026-09-30', 'fetched', t - 9), ('2026-12-31', 'fetched', t), ('2027-01-31', 'fetched', t + 100), ('2027-02-28', 'fetched', t + 200),
            ('2027-03-31', 'fetched', t + 999)]
    tsm = pd.DataFrame(rows, columns=['snap', 'basis', 'available_at']).assign(vis=lambda d: d.available_at)
    ct = pd.DataFrame({'snap': ['2026-12-31', '2027-01-31', '2027-01-31', '2027-03-31', '2027-01-31', '2027-02-28'],   # the last two: filled in later
                       'visible_at': [t + 50, t + 109, t + 500, t + 300, t + 101, t + 201],
                       'available_basis': ['fetched'] * 4 + ['backfill_next_snap'] * 2})
    got = held_snap_times(tsm, ct).set_index('snap')
    assert got.available_at.to_dict() == {'2026-09-30': t - 9, '2026-12-31': t, '2027-01-31': t + 109, '2027-03-31': t + 999}
    assert got.vis.equals(got.available_at) and str(got.vis.dtype) == 'int64'
