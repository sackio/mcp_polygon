"""borrow_proxy: a free, point-in-time estimate of the IBKR stock-borrow fee per ticker-day, labelled 'borrow_proxy (fit 2025-26)'.
Ben 11-13 17:17 declined the paid borrow history; quantum-navigator 11-13 asked for a proxy from short interest, short volume and FTDs.
TARGET (fit only): iBorrowDesk daily IBKR fee % (refdata/iborrowdesk_daily_v1.parquet, 2025-11-14 onward). The fit year is ALL the model has
seen: earlier history is an out-of-sample EXTRAPOLATION of 2025-26 relationships, not a measurement.
PIT: a row for session D carries available_at = D 09:00 ET and uses only inputs published by then:
  finra_short_interest (latest settlement with available_at <= cutoff), finra_short_volume_daily (per-ticker sum of its last 20 rows with
  available_at <= cutoff), SEC FTD (last 15 settlement dates whose file was available by cutoff; availableAt per file), and
  stock_day_aggs_unadj strictly before D (last close, 20-session mean volume, dollar volume).
Two models: 'full' (all inputs; short interest starts 2017-12-29, so rows from 2018-01-02) and 'lite' (no short interest; rows from
2009-08-03, short volume start). Each row is scored by full when short interest is present, else lite.
Usage: borrow_proxy.py fit     -> H1->H2 stability + unseen-ticker tests, saves models to refdata/_models/borrow_proxy_{full,lite}.txt
       borrow_proxy.py build   -> refdata/borrow_proxy_daily_v1.parquet (needs lightgbm; run as a k8s Job)."""
import os, sys, numpy as np, pandas as pd, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; MD = R + '_models/'; FTD = '/mnt/nas/data/code/apis/ftd/data/ftd.parquet'
TAG = os.environ.get('BP_TAG', '')   # '' = v1 models/output; '_v2' = refit on the lab names (v1 stays fixed)
OUT = os.environ.get('BP_OUT', R + 'borrow_proxy_daily' + (TAG or '_v1') + '.parquet'); LABEL = 'borrow_proxy (fit 2025-26)'
FULL = ['days_to_cover', 'change_pct', 'si_adv', 'svr20', 'ftd_rel', 'ftd_days', 'lc', 'ldv']
LITE = ['svr20', 'ftd_rel', 'ftd_days', 'lc', 'ldv']
H2_START = pd.Timestamp('2026-05-14')

def utc(s): return pd.to_datetime(s, utc=True)

def panel(start, end, tickers=None):
    """features for every (ticker, session D) in stock_day_aggs_unadj, start <= D <= end."""
    lo = str((pd.Timestamp(start) - pd.Timedelta(days=60)).date())
    da = pq.read_table(R + 'stock_day_aggs_unadj.parquet', columns=['date', 'ticker', 'c', 'v'], filters=[('date', '>=', lo), ('date', '<=', str(pd.Timestamp(end).date()))]).to_pandas()
    da = da[da.ticker.notna()]
    if tickers is not None: da = da[da.ticker.isin(tickers)]
    da['date'] = pd.to_datetime(da.date); da = da.sort_values(['ticker', 'date'], kind='stable').reset_index(drop=True)
    g = da.groupby('ticker', sort=False)
    da['c1'] = g.c.shift(1); da['adv'] = g.v.transform(lambda s: s.shift(1).rolling(20, min_periods=5).mean())
    p = da[(da.date >= pd.Timestamp(start)) & da.c1.notna() & da.adv.notna()][['date', 'ticker', 'c1', 'adv']].rename(columns={'c1': 'c'})
    p['dv'] = p.c * p.adv; p['cut'] = (p.date + pd.Timedelta(hours=9)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    del da, g
    # short interest: latest settlement published by the cutoff
    si = pq.read_table(R + 'finra_short_interest.parquet', columns=['settlement_date', 'ticker', 'short_interest', 'days_to_cover', 'change_pct', 'available_at'],
                       filters=[('settlement_date', '>=', pd.Timestamp(start) - pd.Timedelta(days=120)), ('settlement_date', '<=', pd.Timestamp(end))]).to_pandas()
    si['available_at'] = utc(si.available_at); si = si.dropna(subset=['available_at', 'ticker']).sort_values(['available_at', 'settlement_date'])
    p = p.sort_values('cut'); p = pd.merge_asof(p, si[['available_at', 'ticker', 'short_interest', 'days_to_cover', 'change_pct']], left_on='cut', right_on='available_at', by='ticker', direction='backward').drop(columns='available_at')
    del si
    # short volume: per-ticker sum of the last 20 published rows
    sv = pq.read_table(R + 'finra_short_volume_daily.parquet', columns=['date', 'ticker', 'short_volume', 'total_volume', 'available_at'],
                       filters=[('date', '>=', pd.Timestamp(start) - pd.Timedelta(days=60)), ('date', '<=', pd.Timestamp(end))]).to_pandas()
    if tickers is not None: sv = sv[sv.ticker.isin(tickers)]
    sv['available_at'] = utc(sv.available_at); sv = sv.dropna(subset=['available_at', 'ticker']).sort_values(['ticker', 'date'], kind='stable')
    g = sv.groupby('ticker', sort=False)
    sv['s20'] = g.short_volume.transform(lambda s: s.rolling(20, min_periods=5).sum()); sv['t20'] = g.total_volume.transform(lambda s: s.rolling(20, min_periods=5).sum())
    sv = sv.dropna(subset=['s20']).sort_values('available_at')
    p = pd.merge_asof(p, sv[['available_at', 'ticker', 's20', 't20']], left_on='cut', right_on='available_at', by='ticker', direction='backward').drop(columns='available_at')
    del sv, g
    # FTD: last 15 market settlement dates among files available by the cutoff
    ft = pq.read_table(FTD, columns=['settlementDate', 'symbol', 'quantityFails', 'availableAt'], filters=[('settlementDate', '>=', (pd.Timestamp(start) - pd.Timedelta(days=90)).date()), ('settlementDate', '<=', pd.Timestamp(end).date())]).to_pandas()
    ft = ft.dropna(subset=['symbol', 'availableAt']); ft['availableAt'] = utc(ft.availableAt); ft['sd'] = pd.to_datetime(ft.settlementDate)
    if tickers is not None: ft = ft[ft.symbol.isin(tickers)]
    sds = np.sort(ft.sd.unique()); rk = {d: i for i, d in enumerate(sds)}; ft['rk'] = ft.sd.map(rk)
    av = ft.groupby('rk').availableAt.max().sort_index(); av = av.cummax()   # settlement rank r is known once its file (and all earlier) published
    p['R'] = np.searchsorted(av.values.astype('datetime64[ns]'), p.cut.values.astype('datetime64[ns]'), side='right') - 1
    ft = ft.sort_values('rk'); rks = ft.rk.values; parts = []
    for r in np.unique(p.R):
        if r < 0: continue
        a, b = np.searchsorted(rks, r - 14, 'left'), np.searchsorted(rks, r, 'right')
        x = ft.iloc[a:b].groupby('symbol').quantityFails.agg(['sum', 'count']); x['R'] = r; parts.append(x.reset_index())
    f = pd.concat(parts, ignore_index=True).rename(columns={'symbol': 'ticker', 'sum': 'ftd_sum', 'count': 'ftd_n'}) if parts else pd.DataFrame(columns=['ticker', 'ftd_sum', 'ftd_n', 'R'])
    p = p.merge(f, on=['ticker', 'R'], how='left'); del ft, f
    p['svr20'] = p.s20 / p.t20; p['ftd_rel'] = p.ftd_sum.fillna(0) / (p.adv * 15); p['ftd_days'] = p.ftd_n.fillna(0)
    p['si_adv'] = p.short_interest / p.adv; p['lc'] = np.log(p.c); p['ldv'] = np.log1p(p.dv)
    return p[p.c >= 1].reset_index(drop=True)

def target():
    t = pd.read_parquet(R + 'iborrowdesk_daily_v1.parquet', columns=['ticker', 'date', 'fee'])
    return t.dropna(subset=['fee'])

class lgbm:
    """same model as LGBMRegressor(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=50) without needing sklearn."""
    def fit(self, X, y):
        import lightgbm as lgb
        self.booster_ = lgb.train({'objective': 'regression', 'learning_rate': 0.05, 'num_leaves': 31, 'min_data_in_leaf': 50, 'verbose': -1}, lgb.Dataset(X, y), 300); return self
    def predict(self, X): return self.booster_.predict(X)

def roc_auc_score(y, s):
    from scipy.stats import rankdata
    y = np.asarray(y, bool); r = rankdata(s); n1 = y.sum(); n0 = len(y) - n1
    return (r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)

if __name__ == '__main__':
    mode = sys.argv[1] if len(sys.argv) > 1 else 'fit'
    if mode == 'fit':
        from scipy.stats import spearmanr
        y = target(); X = panel(y.date.min(), y.date.max(), set(y.ticker)).merge(y, on=['ticker', 'date'])
        X['y'] = np.log1p(X.fee.clip(lower=0))
        print('fit rows', len(X), 'tickers', X.ticker.nunique(), X.date.min().date(), X.date.max().date(), 'fee>=1%', round((X.fee >= 1).mean(), 3), 'fee>=5%', round((X.fee >= 5).mean(), 3))
        def score(nm, te, pr):
            ff = te.fee.values; cs = te.assign(pr=pr).groupby('date').apply(lambda d: spearmanr(d.pr, d.fee).statistic if d.fee.nunique() > 1 else np.nan).mean()
            a1 = roc_auc_score(ff >= 1, pr) if 0 < (ff >= 1).mean() < 1 else np.nan; a5 = roc_auc_score(ff >= 5, pr) if 0 < (ff >= 5).mean() < 1 else np.nan
            print(f'  {nm}: rows {len(te)} tickers {te.ticker.nunique()} | spearman {spearmanr(pr, ff).statistic:.3f} daily-xs {cs:.3f} AUC>=1% {a1:.3f} AUC>=5% {a5:.3f}')
        rng = np.random.default_rng(0); tk = X.ticker.unique(); hold = set(rng.choice(tk, len(tk) // 4, replace=False))
        for nm, F in [('full', FULL), ('lite', LITE)]:
            print(nm, F)
            h1, h2 = X[X.date < H2_START], X[X.date >= H2_START]
            m = lgbm().fit(h1[F], h1.y)
            score('H1 in-sample', h1, m.predict(h1[F])); score('H1->H2 (fit H1, test H2)', h2, m.predict(h2[F]))
            m = lgbm().fit(h1[~h1.ticker.isin(hold)][F], h1[~h1.ticker.isin(hold)].y)
            score('H1->H2 unseen tickers', h2[h2.ticker.isin(hold)], m.predict(h2[h2.ticker.isin(hold)][F]))
            m2 = lgbm().fit(h2[F], h2.y); score('H2->H1 (reverse)', h1, m2.predict(h1[F]))
            os.makedirs(MD, exist_ok=True); lgbm().fit(X[F], X.y).booster_.save_model(MD + f'borrow_proxy_{nm}{TAG}.txt')
        print('models saved', MD)
    elif mode == 'build':
        import lightgbm as lgb
        start, end = (sys.argv[2:4] + ['2009-08-03', str(pd.Timestamp.now().date())][len(sys.argv[2:4]):])[:2]
        bf, bl = lgb.Booster(model_file=MD + f'borrow_proxy_full{TAG}.txt'), lgb.Booster(model_file=MD + f'borrow_proxy_lite{TAG}.txt')
        import pyarrow as pa, pyarrow.compute as pc
        SC = pa.schema([('date', pa.timestamp('ns')), ('ticker', pa.string()), ('fee_proxy_pct', pa.float64()), ('fee_proxy_rank', pa.float64()),
                        ('model', pa.dictionary(pa.int8(), pa.string())), ('available_at', pa.timestamp('ns', tz='UTC')), ('label', pa.dictionary(pa.int8(), pa.string()))])
        tmp = OUT + '.part'; n = 0; built = []
        with pq.ParquetWriter(tmp, SC, compression='zstd') as w:   # streamed one year at a time: bounded memory
            for y0 in range(pd.Timestamp(start).year, pd.Timestamp(end).year + 1):
                a, b = max(pd.Timestamp(start), pd.Timestamp(f'{y0}-01-01')), min(pd.Timestamp(end), pd.Timestamp(f'{y0}-12-31'))
                p = panel(a, b); full = (p.short_interest.notna() & p.days_to_cover.notna()).values
                pr = np.full(len(p), np.nan)
                if full.any(): pr[full] = bf.predict(p.loc[full, FULL])
                if (~full).any(): pr[~full] = bl.predict(p.loc[~full, LITE])
                o = pd.DataFrame({'date': p.date.values, 'ticker': p.ticker.values, 'fee_proxy_pct': np.expm1(pr).clip(min=0)})
                o['fee_proxy_rank'] = o.groupby('date').fee_proxy_pct.rank(pct=True)
                o['model'] = pd.Categorical(np.where(full, 'full', 'lite')); o['available_at'] = p.cut.values; o['label'] = pd.Categorical([LABEL] * len(o))
                o = o.sort_values(['date', 'ticker']); w.write_table(pa.Table.from_pandas(o, schema=SC, preserve_index=False)); n += len(o)
                built += list(o.date.unique()); print(y0, len(o), 'full', int(full.sum()), flush=True); del p, o
            if os.path.exists(OUT) and pd.Timestamp(start) > pd.Timestamp('2009-08-03'):   # incremental: keep the old dates not rebuilt
                pf = pq.ParquetFile(OUT); bs = pa.array(built, pa.timestamp('ns'))
                for i in range(pf.num_row_groups):
                    t = pf.read_row_group(i).cast(SC); t = t.filter(pc.invert(pc.is_in(t['date'], value_set=bs)))
                    if t.num_rows: w.write_table(t); n += t.num_rows
        os.replace(tmp, OUT); print('borrow_proxy', n, 'rows', start, end)
