"""sec_fsds_pit gate receipt (12-08, stage-fs): a read at t returns only rows with available_at_utc <= t; a filing accepted after
17:30 ET Friday is invisible until Monday 06:00 ET; a planted future row (2099) is never visible."""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import visible
P = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_fsds_pit.parquet'
d = pd.read_parquet(P, filters=[('filed', '>=', pd.Timestamp('2015-01-01')), ('filed', '<', pd.Timestamp('2015-03-01'))])
acc = d.accepted.dt.tz_localize('America/New_York')
late = d[(acc.dt.dayofweek == 4) & (acc.dt.hour >= 18)].adsh.iloc[0]   # a Friday-evening acceptance
x = d[d.adsh == late]; a = x.accepted.iloc[0]; av = x.available_at_utc.iloc[0]
print('filing', late, 'accepted ET', a, 'available_at_utc', av)
for t, want in [(a + pd.Timedelta(minutes=30), 0), (av.tz_convert('America/New_York').tz_localize(None) - pd.Timedelta(minutes=1), 0),
                (av.tz_convert('America/New_York').tz_localize(None) + pd.Timedelta(minutes=1), len(x))]:
    v = visible.visible('sec_fsds_pit', x, str(t)); assert len(v) == want, (t, len(v), want); print('read at', t, 'ET ->', len(v), 'rows')
for t in ['2015-02-01 12:00', '2015-03-01 00:00']:
    v = visible.visible('sec_fsds_pit', d, t); tu = pd.Timestamp(t, tz='America/New_York').tz_convert('UTC')
    assert len(v) and (v.available_at_utc <= tu).all(); print('read at', t, ':', len(v), 'rows, max available_at_utc', v.available_at_utc.max())
pf = x.iloc[[0]].copy(); pf['adsh'] = '__planted__'; pf['available_at_utc'] = pd.Timestamp('2099-01-01', tz='UTC'); pf['accepted_utc'] = pf.available_at_utc
v = visible.visible('sec_fsds_pit', pd.concat([d, pf]), '2026-12-08 12:00'); assert (v.adsh != '__planted__').all(); print('planted future row: not visible')
print('PASS')
