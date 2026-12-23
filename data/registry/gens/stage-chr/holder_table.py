"""Freeze quantum-data's reviewed collision lists (tsect-side-1223: resolved, manual, pass5, in that order) as one explicit table
cik_ticker_holder_reviewed_v1: every decision with its window and target, incumbents decided once here and never re-derived.
argv: SIDE_DIR VERSIONS OUT. plan:P20"""
import os, sys, pandas as pd
S, V, OUT = sys.argv[1:4]
o = pd.concat([pd.read_csv(f'{S}/cik-collisions-{n}.csv').assign(list=n) for n in ('resolved', 'manual', 'pass5')], ignore_index=True)
o['cik'] = pd.to_numeric(o.cik, errors='coerce'); o['right_cik'] = pd.to_numeric(o.right_cik, errors='coerce')
for c in ('fix_from', 'fix_until'): o[c] = o[c].where(o[c].notna(), None).map(lambda x: None if x is None else str(x)[:10])
last = o.drop_duplicates(['cik', 'ticker'], keep='last')   # the last row per pair decides
wrong = last[last.verdict == 'wrong']
v = pd.read_parquet(V, columns=['ticker', 'cik', 'active']); v = v[v.active.fillna(False).astype(bool)]
act = v.assign(c=pd.to_numeric(v.cik, errors='coerce')).groupby(['c', 'ticker']).size()
held = set(o[o.verdict.isin(['holder', 'keep'])].cik); cs = set(act.index.get_level_values(0))
inc = {c: act.loc[c].idxmax() for c in set(wrong.cik) - held if c in cs}
start = {('ATMR', 1420520): '2021-01-01', ('CCC', 1764046): '2025-10-01'}
z = lambda x: None if pd.isna(x) else str(int(x)).zfill(10)
rows = []
def add(action, r, a, b, new, why): rows.append((action, r.ticker, z(r.cik), a or '0001-01-01', b or '9999-12-31', new, why if isinstance(why, str) else None, r.list))
for r in wrong.itertuples():
    force = str(r.force).lower() in ('1', '1.0', 'true')
    if inc.get(r.cik) == r.ticker and pd.isna(r.right_cik) and not force:
        add('keep', r, None, None, z(r.cik), 'incumbent: most active snaps under this cik and no EDGAR name points elsewhere; ' + str(r.why)); continue
    w = o[(o.ticker == r.ticker) & (o.cik == r.cik) & (o.verdict == 'wrong') & (o.fix_from.notna() | o.fix_until.notna())]
    if len(w):
        for x in w.itertuples(): add('move' if pd.notna(x.right_cik) else 'blank', x, max(filter(None, [x.fix_from, start.get((x.ticker, x.cik))]), default=None), x.fix_until, z(x.right_cik), x.why)
    else: add('move' if pd.notna(r.right_cik) else 'blank', r, start.get((r.ticker, r.cik)), None, z(r.right_cik), r.why)
for r in o[o.verdict == 'fill'].itertuples(): add('fill', r, r.fix_from, r.fix_until, z(r.right_cik), r.why)
for r in last[last.verdict.isin(['holder', 'keep'])].itertuples(): add('keep', r, None, None, z(r.cik), r.why)
t = pd.DataFrame(rows, columns=['action', 'ticker', 'cik', 'snap_from', 'snap_to', 'cik_new', 'why', 'source_list'])
g = pd.DataFrame([('add', 'ATMR', None, '2021-03-31', '2021-03-31', '0001836176', 'gap row: absent from the vendor snap', 'manual'),
                  ('add', 'CCC', None, '2025-10-31', '2025-10-31', '0001818201', 'gap row: absent from the vendor snap', 'manual')], columns=t.columns)
t = pd.concat([t, g], ignore_index=True)
t['reviewed_by'] = 'quantum-navigator-2'; t['reviewed_at'] = pd.Timestamp(max(os.path.getmtime(f'{S}/cik-collisions-{n}.csv') for n in ('resolved', 'manual', 'pass5')), unit='s', tz='UTC').floor('s')   # when the newest list was written
t = t.sort_values(['ticker', 'cik', 'snap_from'], na_position='last').reset_index(drop=True)
m = t[t.action.isin(['move', 'blank'])].sort_values(['ticker', 'cik', 'snap_from'])
print(t.action.value_counts().to_dict(), '| overlapping windows', int((m.snap_from <= m.groupby(['ticker', 'cik']).snap_to.shift()).sum()))
t['rule_id'] = t.ticker + '|' + t.cik.fillna('none') + '|' + t.snap_from + '|' + t.action   # the registry key: a null cik (nobody held it) is a value here
assert not t.rule_id.duplicated().any()
t.to_parquet(OUT, index=False)
