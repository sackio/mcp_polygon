#!/usr/bin/env python3
"""factor_returns_v1 = store.factor_returns (Ben #quantum-navigator 12-08 17:55Z: factor models come in through our getfactormodels fork,
replacing ff5_mom_daily_v2; a9b 17:53Z: one standard pull, each row stamped at its publication time, sources that revise history tagged
revisable; massive/p0jk, plan:P20). One pull per model (daily where the model has it, else monthly, else yearly), long rows:
  model, frequency, factor, date, value, available_at (UTC), pulled_at (UTC), basis, superseded_at (UTC|null)
basis:
  modelled  - in the FIRST pull: when the source first published the value is not observed. available_at = the source's release rule
              (LAG below, conservative): monthly-updated libraries (Ken French, AQR) 00:00 ET on the 1st of period-month + 3 (M+2 was early in 2 of 58 Wayback captures of the French library, 2012-07 and 2019-05; M+3 clears all 58: quantum-reviewer 2b651ae6. Earlier measure for
              ff6/aqr in factor_monthly_pit.py: a month appears inside month+1); annually-updated academic sets 00:00 ET July 1 of the
              following year. The value is the pull's revision, not the first print: the class is revisable.
  captured  - first seen in a later pull: available_at = that pull's time. A changed value is a new version at the pull time and the old
              one gets superseded_at.
Read: available_at <= T and (superseded_at null or T < superseded_at); latest_per [model, frequency, factor, date].
Env: GFM_SRC (default the fork checkout's src), FACTOR_OUT (default refdata). Last line 'factor_returns'."""
import os, sys, datetime as dt
import pandas as pd
sys.path.insert(0, os.environ.get('GFM_SRC', '/mnt/nas/data/code/forks/getfactormodels/src'))
import getfactormodels as gfm
from getfactormodels.utils.registry import _MODEL_REGISTRY, get_model_class
OUT = os.environ.get('FACTOR_OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata') + '/factor_returns_v1.parquet'
MONTHLY = {'ff3', 'ff4', 'ff5', 'ff6', 'aqr6', 'bab', 'qmj', 'hmld', 'vme'}   # sources updated monthly; everything else annual
def released(model, date):
    d = pd.Timestamp(date)
    if model in MONTHLY: s = (d.to_period('M') + 3).start_time
    else: s = pd.Timestamp(year=d.year + 1, month=7, day=1)
    return s.tz_localize('America/New_York').tz_convert('UTC')
now = pd.Timestamp.now(tz='UTC').floor('s'); got, fails = [], []
for key in _MODEL_REGISTRY:
    frs = None
    for f in ('d', 'm', 'y'):
        try:
            m = gfm.model(model=key, region='usa', frequency=f); df = m.to_pandas()
            if df is not None and len(df): frs = f; break
        except Exception as x: err = f'{type(x).__name__}: {str(x)[:120]}'
    if frs is None: fails.append((key, err)); print('FAIL', key, err, flush=True); continue
    df = df.reset_index(); dc = df.columns[0]
    lg = df.melt(id_vars=[dc], var_name='factor', value_name='value').rename(columns={dc: 'date'}).dropna(subset=['value'])
    lg['date'] = pd.to_datetime(lg['date']).dt.date; lg.insert(0, 'frequency', frs); lg.insert(0, 'model', key)
    got.append(lg); print(key, frs, len(lg), 'rows', lg.date.min(), '..', lg.date.max(), flush=True)
new = pd.concat(got, ignore_index=True); new['value'] = new.value.astype(float); K = ['model', 'frequency', 'factor', 'date']
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); old['available_at'] = pd.to_datetime(old.available_at, utc=True); cur = old[old.superseded_at.isna()]
    j = new.merge(cur[K + ['value']], on=K, how='left', suffixes=('', '_old'), indicator=True)
    chg = j[(j._merge == 'both') & (j.value != j.value_old)][K + ['value']]
    # a changed value whose current version is not yet available (modelled release still ahead of now) was never visible:
    # update it in place, keep its conservative available_at; only a visible version is superseded by a captured one
    fut = cur.loc[cur.available_at > now, K].reset_index().set_index(K)['index']
    if len(fut):
        upd = chg.set_index(K).join(fut, how='inner')
        old.loc[upd['index'].values, 'value'] = upd['value'].values; old.loc[upd['index'].values, 'pulled_at'] = now
        chg = chg.merge(upd.reset_index()[K], on=K, how='left', indicator='_f'); chg = chg[chg._f == 'left_only'][K + ['value']]
        print('updated in place (not yet available):', len(upd), flush=True)
    add = pd.concat([j[j._merge == 'left_only'][K + ['value']], chg], ignore_index=True)
    chg = chg[K]
    if len(chg):
        ix = old.reset_index().merge(chg, on=K)['index']; old.loc[ix[old.loc[ix, 'superseded_at'].isna().values], 'superseded_at'] = now
    add['available_at'] = now; add['pulled_at'] = now; add['basis'] = 'captured'; add['superseded_at'] = pd.NaT
    d = pd.concat([old, add], ignore_index=True)
else:
    d = new.copy(); d['available_at'] = [released(m_, x) for m_, x in zip(d.model, d.date)]
    d['pulled_at'] = now; d['basis'] = 'modelled'; d['superseded_at'] = pd.NaT
for c in ('available_at', 'pulled_at', 'superseded_at'): d[c] = pd.to_datetime(d[c], utc=True).astype('datetime64[us, UTC]')
d = d.sort_values(K + ['available_at']).reset_index(drop=True)
assert not (d.superseded_at.notna() & (d.superseded_at <= d.available_at)).any(), 'a version superseded before it was available'
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
s = d.groupby(['model', 'frequency']).agg(first=('date', 'min'), last=('date', 'max'), rows=('value', 'size'), factors=('factor', 'nunique'))
print(s.to_string()); print('failed', fails)
print('factor_returns', len(d), 'rows', d.model.nunique(), 'models', 'basis', d.basis.value_counts().to_dict())
