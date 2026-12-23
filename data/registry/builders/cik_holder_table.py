"""Freeze quantum-data's reviewed collision lists (tsect-side-1223: resolved, manual, pass5, in that order) as one explicit table
cik_ticker_holder_reviewed_v1: every decision with its window and target, incumbents decided once here and never re-derived.
argv: SIDE_DIR VERSIONS OUT. plan:P20"""
import os, sys, pandas as pd
START = {'0001393311': '2007-06-04', '0001408075': '2008-03-01', '0001681714': '2016-12-12', '0001808898': '2020-04-15'}


def amend(t):
    """quantum-reviewer d22ae30: 36 open-ended moves wrote a successor company over its predecessor. Each now starts when the successor operates (GPK: the
    vendor still lists GRAPHIC PACKAGING CORP on 2008-02-29, so March). Before that: PSA, GPK and WRD keep the vendor's cik (WRD = WEINGARTEN REALTY
    INVESTORS NTS until 2016-11); the PSA preferred lines were issued by Public Storage Inc /CA/; BNTC was Benitec Biopharma Limited (ADR), as the vendor has it
    until 2019-10. Holders read from the vendor's name on each month's own listing."""
    t = t.copy(); m = t.action.eq('move') & t.cik_new.isin(list(START)) & t.snap_from.eq('0001-01-01'); t.loc[m, 'snap_from'] = t.cik_new[m].map(START)
    rows = []
    for old, new, why in (('0000225775', '0000318380', "before the 2007-06 reorganization the line's issuer is Public Storage Inc /CA/"),
                          ('0001674657', '0001552795', 'Benitec Biopharma Limited (ADR) until the 2020-04 redomicile; the vendor cik is Motif Bio')):
        x = t[m & t.cik.eq(old)].copy(); x['snap_to'] = [str((pd.Timestamp(v) - pd.Timedelta(days=1)).date()) for v in x.snap_from]; x['snap_from'] = '0001-01-01'
        x['cik_new'] = new; x['why'] = why; x['source_list'] = 'reviewer-d22ae30'; x['reviewed_by'] = 'massive'; rows.append(x)
    print('amended starts', int(m.sum()), 'predecessor rulings added', sum(map(len, rows)))
    return pd.concat([t] + rows, ignore_index=True)


if len(sys.argv) == 3:   # IN OUT: amend a table frozen before the amendment
    t = amend(pd.read_parquet(sys.argv[1])); t['reviewed_at'] = pd.Timestamp.now('UTC').floor('s')
    t['rule_id'] = t.ticker + '|' + t.cik.fillna('none') + '|' + t.snap_from + '|' + t.action; assert not t.rule_id.duplicated().any()
    t.sort_values(['ticker', 'cik', 'snap_from'], na_position='last').reset_index(drop=True).to_parquet(sys.argv[2], index=False); sys.exit()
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
t['reviewed_by'] = 'quantum-navigator-2'
t = amend(t); t['reviewed_at'] = pd.Timestamp.now('UTC').floor('s')   # when this table was built, not when its inputs were written
t = t.sort_values(['ticker', 'cik', 'snap_from'], na_position='last').reset_index(drop=True)
m = t[t.action.isin(['move', 'blank'])].sort_values(['ticker', 'cik', 'snap_from'])
print(t.action.value_counts().to_dict(), '| overlapping windows', int((m.snap_from <= m.groupby(['ticker', 'cik']).snap_to.shift()).sum()))
t['rule_id'] = t.ticker + '|' + t.cik.fillna('none') + '|' + t.snap_from + '|' + t.action   # the registry key: a null cik (nobody held it) is a value here
assert not t.rule_id.duplicated().any()
t.to_parquet(OUT, index=False)
