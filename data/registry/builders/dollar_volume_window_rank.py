#!/usr/bin/env python3
"""dollar_volume_window_rank_pit_v1 (thread-quantum-navigator-1 27fadf80 + 269dc29a, quantum-navigator 57e18fe3, plan:P20): "the N most traded" over a window, as data.
Key [date, ticker]: one row for EVERY ticker with a bar on `date`, from the first bar date. Columns per stat: <stat> (the value), n_<stat> (bars used), and rank_<pool>_<stat> for pool
cs | all | etf. A rank is null where the ticker is not in the pool or has too few bars, so a ticker's newest row never keeps an old rank. (One row per (pool, stat) as first asked would be
173,000 rows a day, over 400M from 2015.)
Bars: stock_day_aggs_unadj_pit_v1, the FIRST version of each (ticker, date), c * v unadjusted (the dollar_volume_rank_pit_v1 rule). cut(date) = the latest visible_at
of that date's first versions. available_at = max(cut, date + 1 day 00:00 ET, and from 2026-12-28 the fetch of the date's VWAPs + 60 s): v counts trades to 20:00 ET, but most of the store's bars are visible from 17:16 ET. A window bar first seen after cut counts as missing. Window = the last N sessions with bars, ending on `date`.
stat   median_20 median_60 mean_20 mean_252   over the window; needs 3/4 of its sessions (15, 45, 15, 189); value = over the bars present
       week_sum               sum over the last completed calendar week (complete on its last session, so Friday's row already holds that week); needs 3/4 of its sessions
       mean_63_month_end, median_20_month_end   the window ending on the last completed month-end session (complete on that session)
       median_12_month_end    median over the 12 newest month-end sessions; needs all 12
  Held stats (week, month-end) are valued AND ranked once, on their anchor session with the bars visible at the anchor's cut, and carried unchanged to the next anchor.
day_close   the date's own c * v (one bar), with a rank in cs, all, etf and unlev; no n_ column (always 1)
pool   unlev = all less the levinv_etfs_splice_v1 snapshot available at the cut (the list the etf pool leaves out), ranked after they are removed; null before 2016-11-01; day_close only
pool   cs = type CS; all = every ticker with a bar (funds, warrants, units and tickers not yet in a month-end listing included); etf = type ETF less the newest
       levinv_etfs_splice_v1 snapshot available at the cut (that table = levinv_etfs_pit from 2026-11-16, month-end lists before; null before 2016-11-01, its first list).
  type = newest month-end listing snapshot available at the cut (first row per ticker), as dollar_volume_rank_pit_v1. Rank within the pool, value descending, ties by ticker.
sum_3_whole_months_month_end   sum over the last three whole calendar months, needs 3/4 of their sessions; fixed on the last completed month-end session and held to the next; ranked in csadr only
pool   csadr = types CS and ADRC (common stocks and ADRs of common stock)
day   the date's volume x its VWAP, or x its close where the vendor gives no VWAP; rank_all_day and rank_cs_day. VWAP = --vwap DIR/YYYY.parquet (refdata-scripts/stock_day_vwap.py, the vendor's grouped
  daily call): history was fetched on 2026-12-25, so a VWAP the vendor corrected since is the corrected one. A session with no VWAP file rows stops the build.
Usage: dollar_volume_window_rank.py --out FILE [--asof DIR] [--refdata DIR] [--since DATE] [--until DATE]"""
import argparse, os, numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq

ap = argparse.ArgumentParser(); ap.add_argument('--out', required=True); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof')
ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); ap.add_argument('--since', default='2015-12-01'); ap.add_argument('--until'); ap.add_argument('--vwap', default='/mnt/db/quantum/qf-data/vintages/stock_day_vwap'); ap.add_argument('--vwap-live', default='2026-12-28')
a = ap.parse_args(); SENT = 4_000_000_000_000_000_000; since = pd.Timestamp(a.since)
def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')

lo = (since - pd.DateOffset(months=14)).strftime('%Y-%m-%d')
t = pq.read_table(f'{a.asof}/stock_day_aggs_unadj_pit_v1/versions.parquet', columns=['ticker', 'date', 'c', 'v', 'visible_at', 'seq'], filters=[('date', '>=', lo), ('visible_at', '<', SENT)] + ([('date', '<=', a.until)] if a.until else []))
b = t.to_pandas(strings_to_categorical=True); del t
b['ticker'] = b.ticker.cat.remove_unused_categories(); b['ticker'] = b.ticker.cat.reorder_categories(sorted(b.ticker.cat.categories))
b['date'] = pd.to_datetime(b.date.astype(str)); b = b.sort_values(['ticker', 'date', 'visible_at', 'seq']).drop_duplicates(['ticker', 'date'], keep='first')
b['dv'] = b.c.astype(float) * b.v.astype(float); b = b[b.dv.notna()]
TK = b.ticker.cat.categories.to_numpy(dtype=object); days = pd.DatetimeIndex(np.sort(b.date.unique())); nd, nt = len(days), len(TK)
di = days.get_indexer(b.date); ti = b.ticker.cat.codes.to_numpy()
V = np.full((nd, nt), np.nan); V[di, ti] = b.dv.to_numpy(); S = np.full((nd, nt), SENT, np.int64); S[di, ti] = b.visible_at.to_numpy(np.int64)
vw = pd.concat([pd.read_parquet(f'{a.vwap}/{y}.parquet', columns=['date', 'ticker', 'vw', 'fetched_at']) for y in sorted({d.year for d in days if d >= since})])   # day: volume x VWAP
short = days[days >= since].difference(pd.DatetimeIndex(vw.date.unique())); assert not len(short), ('sessions with no VWAP', short[:5])
vw = vw[vw.vw > 0]; vi = days.get_indexer(vw.date); vt = b.ticker.cat.categories.get_indexer(vw.ticker); ok = (vi >= 0) & (vt >= 0); X = np.full((nd, nt), np.nan); X[vi[ok], vt[ok]] = vw.vw.to_numpy()[ok]
px = X[di, ti]; none = ~np.isfinite(px); late = (b.date >= since).to_numpy(); vf = vw.groupby('date').fetched_at.max(); DV = np.full((nd, nt), np.nan); DV[di, ti] = np.where(none, b.c, px) * b.v.to_numpy(float); print('bars with no VWAP (close used)', int((none & late).sum()), 'of', int(late.sum())); del b, vw, X, px
cut = np.where(S < SENT, S, 0).max(axis=1)   # which window bars and listings count
pub = np.maximum(cut, ns((days + pd.Timedelta(days=1)).tz_localize('America/New_York')).to_numpy())   # when the row is visible
got = vf.reindex(days); live = np.asarray((days >= pd.Timestamp(a.vwap_live)) & (days >= since)); assert got[live].notna().all(), 'VWAP without a fetch time'
pub[live] = np.maximum(pub[live], ns(got[live]).to_numpy() + 60 * 10**9)   # from --vwap-live on, not before we held the date's VWAPs

cal = pd.read_parquet(f'{a.refdata}/us_equity_rth_sessions_v1.parquet', columns=['date', 'session_type', 'known_at']).sort_values(['date', 'known_at']).drop_duplicates('date', keep='last')
cal = pd.DatetimeIndex(pd.to_datetime(cal[cal.session_type != 'CLOSED'].date)).sort_values(); cal = cal[cal >= days[0]]   # the first week and month of the bars are cut short: their week_sum is null
nobar = cal[(cal <= days[-1])].difference(days); odd = days.difference(cal); print('sessions with no bars', [str(x.date()) for x in nobar], 'bar dates that are no session', [str(x.date()) for x in odd])
assert len(nobar) == 0 and len(odd) == 0
wk = cal.to_period('W-SUN'); mo = cal.to_period('M')
week_end = set(cal[:-1][wk[:-1] != wk[1:]]); month_end = set(cal[:-1][mo[:-1] != mo[1:]])   # the last session of each week / month; the calendar's own last date is open-ended

sn = pq.read_table(f'{a.refdata}/ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'type', 'fetched_at'], filters=[('snap', '>=', lo)]).to_pandas()
m = (pd.to_datetime(sn.snap).dt.normalize() + pd.Timedelta(days=1)).dt.tz_localize('America/New_York')
sn['av'] = np.maximum(ns(m), ns(pd.to_datetime(sn.fetched_at, utc=True).fillna(pd.Timestamp(0, tz='UTC'))))   # = selection_ranks_v1.snap_available
snaps = sn.groupby('snap').av.max().sort_values(); sn = sn.drop_duplicates(['snap', 'ticker'])
ix = pd.Series(np.arange(nt), index=TK); CS, ETF, ADR, KNOWN = {}, {}, {}, {}
for k, g in sn.groupby('snap'):
    for D, ty in ((CS, 'CS'), (ETF, 'ETF'), (ADR, 'ADRC'), (KNOWN, None)):
        x = g.ticker[g.type.eq(ty) if ty else g.type.notna()]; z = np.zeros(nt, bool); z[ix.reindex(x).dropna().astype(int).to_numpy()] = True; D[k] = z
lv = pd.read_parquet(f'{a.refdata}/levinv_etfs_splice_v1.parquet', columns=['date', 'ticker', 'available_at']); lv['av'] = ns(lv.available_at)
lva = lv.groupby('date').av.max(); LV = {}
for k, g in lv.groupby('date'):
    z = np.zeros(nt, bool); z[ix.reindex(g.ticker).dropna().astype(int).to_numpy()] = True; LV[k] = z

NO = np.zeros(nt, bool)
def pools(i):
    s = snaps[snaps <= cut[i]]; l = lva[lva <= cut[i]]; k = s.index[-1]
    return {'cs': CS[k], 'csadr': CS[k] | ADR[k], 'all': np.ones(nt, bool), 'etf': ETF[k] & ~LV[l.index.max()] if len(l) else NO, 'unlev': ~LV[l.index.max()] if len(l) else NO}, KNOWN[k]

def value(rows, i, f, need):
    w = np.where(S[rows] <= cut[i], V[rows], np.nan); n = np.isfinite(w).sum(axis=0); ok = np.flatnonzero(n >= need); r = np.full(nt, np.nan)
    if len(ok): r[ok] = f(w[:, ok], axis=0)
    return r, n

def ranked(v, pool):
    r = np.full(nt, -1, np.int32); j = np.flatnonzero(pool & np.isfinite(v)); r[j[np.lexsort((j, -v[j]))]] = np.arange(1, len(j) + 1); return r   # column order = ticker order

def med(w, axis=0):   # nanmedian, much faster: sort puts NaN last
    x = np.sort(w, axis=0); n = np.isfinite(x).sum(axis=0); c = np.arange(x.shape[1]); return (x[(n - 1) // 2, c] + x[n // 2, c]) / 2
def win(n, i): return np.arange(max(0, i - n + 1), i + 1)
ROLL = {'median_20': (med, 20, 15), 'median_60': (med, 60, 45), 'mean_20': (np.nanmean, 20, 15), 'mean_252': (np.nanmean, 252, 189)}
mes = [i for i, d in enumerate(days) if d in month_end]; wes = [i for i, d in enumerate(days) if d in week_end]; cache = {}; week = days.to_period('W-SUN'); month = days.to_period('M')
def held(st, i):
    """(value, n, {pool: rank}) at anchor i, computed once"""
    if (st, i) in cache: return cache[st, i]
    if i is None: return np.full(nt, np.nan), np.zeros(nt, int), {p: np.full(nt, -1, np.int32) for p in ('cs', 'all', 'etf', 'csadr')}
    if st == 'week_sum': rows = np.flatnonzero(week == week[i]); v, n = value(rows, i, np.nansum, int(np.ceil(.75 * len(rows))) if week[i] != week[0] else 99)
    elif st == 'median_12_month_end': k = mes.index(i); v, n = value(np.array(mes[max(0, k - 11):k + 1]), i, med, 12)
    elif st == Q3: rows = np.flatnonzero((month > month[i] - 3) & (month <= month[i])); v, n = value(rows, i, np.nansum, int(np.ceil(.75 * len(rows))) if month[i] - 3 >= month[0] else 999)   # the bars' first month may be cut short
    elif st == 'mean_63_month_end': v, n = value(win(63, i), i, np.nanmean, 48)
    else: v, n = value(win(20, i), i, med, 15)
    P, _ = pools(i); cache[st, i] = (v, n, {p: ranked(v, z) for p, z in P.items()}); return cache[st, i]

Q3 = 'sum_3_whole_months_month_end'; HELD = ['mean_63_month_end', 'median_12_month_end', 'median_20_month_end', 'week_sum']; ST = sorted(list(ROLL) + HELD); PO = ['all', 'cs', 'etf']; DP = PO + ['unlev']
SC = pa.schema([('date', pa.timestamp('us')), ('ticker', pa.string())] + [(f'rank_{p}_{s}', pa.int32()) for p in PO for s in ST] + [(s, pa.float64()) for s in ST] + [('n_' + s, pa.int32()) for s in ST]
               + [(f'rank_{p}_day_close', pa.int32()) for p in DP] + [('day_close', pa.float64())] + [('rank_all_day', pa.int32()), ('rank_cs_day', pa.int32()), (f'rank_csadr_{Q3}', pa.int32()), (Q3, pa.float64()), ('n_' + Q3, pa.int32())] + [('available_at', pa.timestamp('ns', 'UTC')), ('inputs_visible_at', pa.int64())])
tot = 0; unk = {}; w = pq.ParquetWriter(a.out + '.part', SC, compression='zstd'); TA = pa.array(TK); buf = []; nr = 0
for i in np.flatnonzero(days >= since):
    P, known = pools(i); j = np.flatnonzero(np.isfinite(V[i])); unk[days[i]] = int((~known[j]).sum())
    me = max((k for k in mes if k <= i), default=None); we = max((k for k in wes if k <= i), default=None); X = {}
    for s in ST:
        if s in ROLL: f, n_, need = ROLL[s]; v, n = value(win(n_, i), i, f, need); rk = {p: ranked(v, P[p]) for p in PO}
        else: v, n, rk = held(s, we if s == 'week_sum' else me)
        X[s] = (v, n, rk)
    # a held rank counts only while the ticker is still in the pool
    cols = [pa.array(np.full(len(j), days[i].to_datetime64())).cast(pa.timestamp('us')), TA.take(pa.array(j))]
    for p in PO:
        for s in ST: r = np.where(P[p], X[s][2][p], -1)[j]; cols.append(pa.array(r, mask=r < 0))
    cols += [pa.array(X[s][0][j], from_pandas=True) for s in ST] + [pa.array(X[s][1][j].astype(np.int32)) for s in ST]
    for p in DP: r = ranked(V[i], P[p])[j]; cols.append(pa.array(r, mask=r < 0))
    cols.append(pa.array(V[i][j]))
    for p in ('all', 'cs'): r = ranked(DV[i], P[p])[j]; cols.append(pa.array(r, mask=r < 0))
    v, n, rk = held(Q3, me); r = np.where(P['csadr'], rk['csadr'], -1)[j]; cols += [pa.array(r, mask=r < 0), pa.array(v[j], from_pandas=True), pa.array(n[j].astype(np.int32))]
    cols += [pa.array(np.full(len(j), pub[i])).cast(pa.timestamp('ns', 'UTC')), pa.array(np.full(len(j), pub[i]))]
    buf.append(pa.table(cols, schema=SC)); nr += len(j); tot += len(j)
    if nr > 200_000: w.write_table(pa.concat_tables(buf).combine_chunks(), row_group_size=nr); buf = []; nr = 0
    for k in [k for k in cache if k[1] < min(x for x in (me, we, i) if x is not None)]: del cache[k]
if buf: w.write_table(pa.concat_tables(buf).combine_chunks(), row_group_size=nr)
w.close(); os.replace(a.out + '.part', a.out)
import resource; print('dollar_volume_window_rank_pit_v1 rows', tot, 'dates', str(days[days >= since][0].date()), str(days[-1].date()), 'tickers', nt, 'bar tickers with no listed type, first/last date', unk[min(unk)], unk[max(unk)],
      'cut lag h after 16:00 ET p50/max', *np.round(np.percentile((cut - (days + pd.Timedelta(hours=21)).asi8)[days >= since] / 3.6e12, [50, 100]), 1), 'peak MB', resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024)
