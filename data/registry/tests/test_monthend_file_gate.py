"""Gate for stage-msf (security_type_monthend_pit_v1, cik_ticker_monthend_pit_v1 storage -> file; quantum-navigator 12-10 09:26Z,
plan:P20). Per lane, with visible.py's own rule on the refdata file:
  modelled  a modelled_snap+1d row (SPY snap 2015-06-30): hidden 1 s before visible_at, shown at it
  fetched   a fetched row: same
  floor     no row visible before snap+1d 00:00 ET (so never before the month-end close); no null visible_at
  basis     every row carries available_basis
Run: python3 tests/test_monthend_file_gate.py [--out receipts.tsv]"""
import os, sys
import pandas as pd
REG = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, REG); import visible as V  # noqa: E402
REF = os.path.join(REG, '..', 'refdata')
ok = []
for n in ('security_type_monthend_pit_v1', 'cik_ticker_monthend_pit_v1'):
    df = pd.read_parquet(f'{REF}/{n}.parquet', columns=['snap', 'ticker', 'available_at', 'available_basis'])
    va = V.visible_at(n, df)
    floor = (pd.to_datetime(df.snap) + pd.Timedelta('1D')).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    ok.append((n, 'floor: 0 rows visible before snap+1d 00:00 ET, 0 null', int((va < floor).sum()) == 0 and int(va.isna().sum()) == 0))
    ok.append((n, 'basis: every row has available_basis', int(df.available_basis.isna().sum()) == 0))
    for basis, sel in (('modelled_snap+1d', (df.ticker == 'SPY') & (df.snap.astype(str) == '2015-06-30')), ('fetched', df.ticker == 'SPY')):
        i = df.index[sel & (df.available_basis == basis)][0]
        row = df.loc[[i]]; t = va.loc[i]
        ok.append((n, f'{basis} SPY {row.snap.iat[0]}: hidden 1 s before {t.isoformat()}', len(V.visible(n, row, t - pd.Timedelta('1s'))) == 0))
        ok.append((n, f'{basis} SPY {row.snap.iat[0]}: control, shown at {t.isoformat()}', len(V.visible(n, row, t)) == 1))
lines = [f"{n}\t{c}\t{'PASS' if g else 'FAIL'}" for n, c, g in ok]
print('\n'.join(lines))
if '--out' in sys.argv:
    open(sys.argv[sys.argv.index('--out') + 1], 'w').write('lane\tcheck\tresult\n' + '\n'.join(lines) + '\n')
sys.exit(0 if all(g for *_, g in ok) else 1)
