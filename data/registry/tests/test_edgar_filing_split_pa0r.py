"""Planted controls for edgar_filing_2019_now's field-group split (massive 12-06, navigator eb6d5eee, plan:P18).
Planted rows go through visible.visible() with the live catalog rule (no file reads):
  A1  as-filed fields visible at acceptance (sec_accepted_at) rounded up to the minute, and not one minute before.
  A2  date-only row: visible from filed date 23:59 ET (EFFECT: +2 business days 02:00 ET), not before.
  B1  old filing (2019), as-of 2020: row visible, mind-derived fields (items, tickers, first_seen_at, exported_at, landed_at, ...) NULL.
  B2  same filing, as-of after its available_at (landed): mind fields visible.
  N1  NEGATIVE CONTROL: with field_avail removed from the rule, B1 shows tickers -> the split is what hides them."""
import sys, os, copy, pandas as pd
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import visible as V
N = 'edgar_filing_2019_now'
U = lambda s: pd.Timestamp(s, tz='UTC')
B = ['items', 'tickers', 'first_seen_at', 'landed_available_at', 'exported_at', 'filing_available_at', 'row_hash', 'landed_at', 'landed_basis']
def row(acc, form, filed, prec, accepted, landed):
    fd = pd.Timestamp(filed).tz_convert('America/New_York').tz_localize(None).normalize()
    fb = fd + (pd.offsets.BDay(2) + pd.Timedelta(hours=2) if form == 'EFFECT' else pd.Timedelta(hours=23, minutes=59))
    acc_t = accepted if accepted is not None else (filed if prec == 'second' else None)
    return dict(accession=acc, cik='1', form_type=form, items='2.02', filed_at=pd.Timestamp(filed), filed_at_precision=prec,
                accepted_at=accepted, tickers='PLNT', first_seen_at=landed, filing_available_at=pd.Timestamp(filed), landed_available_at=landed,
                exported_at=landed, row_hash=1, landed_at=landed, landed_basis='modelled', available_at=landed,
                sec_accepted_at=acc_t, available_at_filed_2359=fb.tz_localize('America/New_York').tz_convert('UTC'))
def vis(rows, t):
    d = pd.DataFrame(rows)
    for c in ('accepted_at', 'sec_accepted_at'): d[c] = pd.to_datetime(d[c], utc=True)
    return V.visible(N, d, t)
ok = True
def check(name, cond):
    global ok; ok &= bool(cond); print(('PASS' if cond else 'FAIL'), name)
L = U('2026-10-06 17:21:00')
a = row('P-A1', '8-K', U('2023-03-01 21:05:13'), 'second', U('2023-03-01 21:05:13'), L)
check('A1 not visible 1 min before acceptance', len(vis([a], U('2023-03-01 21:04:13'))) == 0)
r = vis([a], U('2023-03-01 21:06:00')); check('A1 visible at acceptance (next minute), as-filed fields present', len(r) == 1 and r.form_type.iloc[0] == '8-K' and r.cik.iloc[0] == '1')
b = row('P-A2', '10-K', U('2019-02-15 05:00'), 'date', None, L)
check('A2 date-only hidden at filed date 23:58 ET', len(vis([b], U('2019-02-16 04:58'))) == 0)
check('A2 date-only visible at filed date 23:59 ET', len(vis([b], U('2019-02-16 05:00'))) == 1)
e = row('P-A2e', 'EFFECT', U('2019-02-01 05:00'), 'date', None, L)
check('A2 EFFECT hidden at +1 bday', len(vis([e], U('2019-02-04 12:00'))) == 0)
check('A2 EFFECT visible at +2 bdays 02:00 ET', len(vis([e], U('2019-02-05 07:01'))) == 1)
r = vis([b], U('2020-06-01'))
check('B1 2019 filing as of 2020: row visible', len(r) == 1)
check('B1 mind-derived fields all NULL', all(r[c].isna().iloc[0] for c in B))
check('B1 as-filed fields present', r.accession.iloc[0] == 'P-A2' and r.form_type.iloc[0] == '10-K' and pd.notna(r.filed_at.iloc[0]))
r = vis([b], U('2026-10-06 17:23'))
check('B2 after landed: mind fields visible', r.tickers.iloc[0] == 'PLNT' and r['items'].iloc[0] == '2.02')
rule = V.rule(N); saved = copy.deepcopy(rule)
try:
    V._RULES = getattr(V, '_RULES', None)
    orig = V.rule
    V.rule = lambda n: ({k: v for k, v in orig(n).items() if k != 'field_avail'} if n == N else orig(n))
    r = vis([b], U('2020-06-01'))
    check('N1 negative control: without field_avail, tickers LEAK (expected)', r.tickers.iloc[0] == 'PLNT')
finally:
    V.rule = orig
print('ALL PASS' if ok else 'FAILURES'); sys.exit(0 if ok else 1)
