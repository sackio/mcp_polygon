#!/usr/bin/env python3
"""Universe selection as DATA (Ben accepted a0ct, #quantum-navigator 2026-12-21 22:48 ET: selection moves out of the engine into the
store; the engine only reads the list). quantum-navigator ASSIGN b54b578c. plan:P20. Three stores, each a ranked list a reader takes as is:

dollar_volume_rank_pit_v1   keys [date, type], latest_per [date, type, rank]
    date = the bar's session; dollar_volume = c * v of its unadjusted day bar (stock_day_aggs_unadj_pit_v1, the FIRST version of each
    (ticker, date): later revisions are not re-ranked); type = the vendor reference type of the ticker in the newest month-end listing
    snapshot (ticker_snapshots_monthend) available when the ranking is; ranks 1..RANK_CAP per (date, type), ties by ticker.
    available_at = the latest visible_at of that date's bars (the ranking needs every bar of the date), and never before the next day 00:00 ET (next_day).
    Read for D: keys {"type":["ETF"]}, as_of D open - 1 ns, lookback_days 7; take the newest date (the prior session).
earnings_overnight_rank_pit_v1   keys [date, ticker]
    date = session D; the tickers whose release falls between the prior session's close and D's open: report_date = prior session and
    session amc, or report_date = D and session bmo. The schedule is earnings_calendar_pit_v1 as visible at D open - 1 ns (per ticker the
    newest row with report_date within 45 days of D: a moved date supersedes its old one, massive 663c57a4); rank = by prior-session dollar_volume (null if its bar was not visible by then).
    available_at = D 09:30 America/New_York - 1 ns (the list is decided at that cut, from inputs visible by it).
    Sessions run through the one after the newest bar, so D is listed before its own open; that session is written only when the stored
    earnings calendar was built on D (ET): from an older calendar the list would change once D's capture is in.
options_oi_rank_pit_v1   keys [underlying, expiration], latest_per [underlying, expiration, oi_session, rank]
    from options_oi_contract_daily_v1 (the first version of each (contract, oi_session)); rank 1..n by open_interest over EVERY contract (no cap: a cap at 100 dropped 7.0M of the contracts in
    76,700 of 195,468 groups, near-the-money ones among them, so a reader filtering by delta would miss them), ties by
    contract; carries strike, type and delta (the vendor's, from the same row: a reader filters by delta, then takes the top n);
    available_at = the latest available_at of that (underlying, expiration, oi_session)'s rows.
top1500_dv_median12me_every_close5_pit_v1   keys [date, rank]   (quantum-navigator ASSIGN 1afd0985, plan:P20)
    qf-library TOP1500_DV_MEDIAN12ME_EVERY_CLOSE5 (subuniverse/screens.rs) over pit_type CS, as a stored list. For session S: the 12
    newest month-end sessions <= S (month-end = the last session of a calendar month in us_equity_rth_sessions_v1); per ticker the
    unadjusted c * v and c of each, from the FIRST version of each (ticker, date) bar as in (a); a ticker ranks only with all 12 bars
    present and every one of the 12 closes >= 5.00; rank 1..1500 by the median of the 12 dollar volumes descending, ties by ticker
    ascending; type CS from the newest month-end listing snapshot available by the window's last month-end bars (as in (a)).
    available_at = max(the 12 month-ends' bar visible_at, S's own bar visible_at, S + 1 day 00:00 ET (next_day)): the row for S is visible only once S's bars are, so
    a reader at D open (as_of D open - 1 ns, take the newest date = the prior session) gets the month-ends strictly before D, as the
    library's "all before the decision day". A window with a calendar month-end that has no bars at all is not listed.
symphony_code_rank_pit_v1   keys [date, ticker]   (quantum-navigator ASSIGN 82edb86b, plan:P20; Ben 12-22 03:48 "add symphony context as a
    factor and use it to find similar days")
    session D (from 2024-01-03; us_equity_rth_sessions_v1 sessions, per date the newest row known by its 00:00 ET and not CLOSED, through the one after the newest bar), type CS, code not null: each ticker's Symphony code (code, code_d5, T, V, provisional, code_date) from the newest
    symphony_ticker_v1 row visible at D 09:30 ET - 1 ns, a row older than SYM_STALE sessions not carried; type from the newest month-end
    listing snapshot available by the cut (as in (a)); dollar_volume = the prior session's first-version unadjusted c * v, null when that
    bar was not visible by the cut; rank by dollar_volume within (D, code), ties by ticker, null when dollar_volume is; kept: rank
    <= SYM_TOP, and the null ranks. available_at = inputs_visible_at = the cut.
    Read for D: keys {"date": [D], "code": ["D.H"]}, as_of D 09:30 ET - 1 ns.
Usage: selection_ranks_v1.py [--asof DIR] [--refdata DIR] --out-dir DIR [--only a,b,c,d,e]"""
import argparse, json, os, sys, pandas as pd, numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _known

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof')
ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata')
ap.add_argument('--out-dir', required=True); ap.add_argument('--only', default='a,b,c')  # --out-dir has no default: a dropped or mangled flag must fail, not write the live refdata file (massive/m1n)
a = ap.parse_args(); only = set(a.only.split(','))
SENTINEL = 4_000_000_000_000_000_000; RANK_CAP = 1000


def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')


def snap_available(sn):
    """The cik_ticker_monthend_pit_v1 rule (memo: modelled_snap+1d): a snap backfilled before fetched_at existed (fetched_at NaT) is
    the vendor's record of that date, available snap+1d 00:00 America/New_York; a snap fetched live is max(that, fetched_at)."""
    m = (pd.to_datetime(sn.snap).dt.normalize() + pd.Timedelta(days=1)).dt.tz_localize('America/New_York')
    f = pd.to_datetime(sn.fetched_at, utc=True)
    return ns(pd.concat([ns(m), ns(f.fillna(pd.Timestamp(0, tz='UTC')))], axis=1).max(axis=1))


def load(name, cols):
    """String columns come back categorical with LEXICALLY sorted categories (sorts and ties by ticker are unchanged) and int64
    stamps stay int64: the day-bar lane is 27M rows from 2015-12 (12-22), and object strings would need ~3x the memory."""
    import pyarrow.parquet as pq, pyarrow.compute as pc
    lean = only == {'a'}   # part a only: its merges/sorts/cumcount are categorical-safe; b/d/e groupby ticker (observed=False would add empty groups)
    p = os.path.join(a.asof, name, 'versions.parquet'); held = [_known.HELD] if _known.HELD in pq.read_schema(p).names else []
    v = pq.read_table(p, columns=cols + ['visible_at', 'seq'] + held)
    h = pc.fill_null(v[_known.HELD], 0).to_numpy() if held else None; v = v.select(cols + ['visible_at', 'seq']).to_pandas(strings_to_categorical=lean)
    for c in v.columns:
        if isinstance(v[c].dtype, pd.CategoricalDtype): v[c] = v[c].cat.reorder_categories(sorted(v[c].cat.categories), ordered=False)
    v['visible_at'] = ns(v.visible_at)
    if held: v['stamp'] = v.visible_at; v['visible_at'] = np.where(v.visible_at < SENTINEL, np.maximum(v.visible_at, h), v.visible_at)   # known from when we held it
    return v[v.visible_at < SENTINEL]



def load_bars():
    """stock_day_aggs_unadj_pit_v1 -> the FIRST version of each (ticker, date) with dollar_volume = c * v, streamed by record batch into
    compact arrays (ticker codes, int32 days): 27M rows since 2015-12-01 (12-22) OOM'd a 4Gi pod as an object-string frame. Ticker is
    categorical with lexically sorted categories, so sorts and ticker ties are unchanged; write() casts it back to string."""
    import pyarrow.parquet as pq, pyarrow.compute as pc
    f = pq.ParquetFile(os.path.join(a.asof, 'stock_day_aggs_unadj_pit_v1', 'versions.parquet')); n = f.metadata.num_rows
    want_c = bool(only & {'d', 'e'})   # the close is read only by parts d/e; part a needs c * v alone
    tk, day = np.empty(n, np.int32), np.empty(n, np.int32); dv, vis, seq = np.empty(n), np.empty(n, np.int64), np.empty(n, np.int64)
    c = np.empty(n) if want_c else np.zeros(0)
    code, k = {}, 0
    for rb in f.iter_batches(batch_size=250_000, columns=['ticker', 'date', 'c', 'v', 'visible_at', 'seq']):
        t = rb.column(0).dictionary_encode(); m = np.array([code.setdefault(x, len(code)) for x in t.dictionary.to_pylist()], dtype=np.int32)
        e = k + rb.num_rows; cc = rb.column(2).to_numpy(zero_copy_only=False).astype(float)
        tk[k:e] = m[t.indices.to_numpy(zero_copy_only=False)]
        day[k:e] = pc.cast(pc.strptime(rb.column(1), format='%Y-%m-%d', unit='s'), 'int64').to_numpy() // 86400
        dv[k:e] = cc * rb.column(3).to_numpy(zero_copy_only=False).astype(float)
        vis[k:e] = rb.column(4).to_numpy(zero_copy_only=False); seq[k:e] = rb.column(5).to_numpy(zero_copy_only=False)
        if want_c: c[k:e] = cc
        k = e; del rb, t
    assert k == n, (k, n)
    keep = vis < SENTINEL
    if not keep.all():
        tk, day, dv, vis, seq = tk[keep], day[keep], dv[keep], vis[keep], seq[keep]
        if want_c: c = c[keep]
    del keep
    o = np.lexsort((seq, vis, day, tk)); del seq
    tk, day, dv, vis = tk[o], day[o], dv[o], vis[o]
    if want_c: c = c[o]
    del o
    first = np.ones(len(tk), bool); first[1:] = (tk[1:] != tk[:-1]) | (day[1:] != day[:-1])
    first &= ~np.isnan(dv)   # NOTE: the first version is chosen before the NaN filter, as before
    names = np.array(sorted(code, key=code.get), dtype=object); lex = np.argsort(names); rank = np.empty_like(lex); rank[lex] = np.arange(len(lex))
    tk, day, dv, vis = tk[first], day[first], dv[first], vis[first]
    if want_c: c = c[first]
    del first
    out = pd.DataFrame({'ticker': pd.Categorical.from_codes(rank[tk].astype(np.int32), categories=names[lex])}); del tk
    out['date'] = pd.to_datetime(day.astype('int64'), unit='D'); del day
    if want_c: out['c'] = c; del c
    out['dollar_volume'] = dv; out['visible_at'] = vis
    return out

def next_day(av, dates):
    """max(av, date + 1 day 00:00 ET), int ns. v counts trades to 20:00 ET while most bars are visible from 17:16 ET, and this file reads the raw bars, where the door's
    v rule (unsafe_fields) does not apply (quantum-data 970aa1e5, quantum-navigator ddb8b244 12-25). Which bars and snapshot count is still decided at av."""
    u, i = np.unique(np.asarray(pd.to_datetime(dates).values, dtype='datetime64[ns]'), return_inverse=True)
    f = (pd.DatetimeIndex(u) + pd.Timedelta(days=1)).tz_localize('America/New_York').tz_convert('UTC').as_unit('ns').asi8
    return np.maximum(np.asarray(av, dtype='int64'), f[i])

def rth_sessions():
    """The sessions of us_equity_rth_sessions_v1. The calendar is bitemporal: per date the newest row known by that date's 00:00 ET; a
    CLOSED one (Juneteenth, 2025-01-09) is no session."""
    cr = pd.read_parquet(os.path.join(a.refdata, 'us_equity_rth_sessions_v1.parquet'), columns=['date', 'session_type', 'known_at'])
    cr['date'] = pd.to_datetime(cr.date).dt.normalize().astype('datetime64[ns]')
    cr = cr[ns(cr.known_at) <= ns(cr.date.dt.tz_localize('America/New_York'))]
    cr = cr.sort_values(['date', 'known_at']).drop_duplicates('date', keep='last')
    return pd.Series(sorted(cr.loc[cr.session_type != 'CLOSED', 'date'].unique())).astype('datetime64[ns]')

def write(df, name, key):
    assert not df.duplicated(key).any(), f'{name}: duplicate key'
    for c in [c for c in df.columns if c.endswith('available_at')]:
        df[c] = pd.to_datetime(df[c].astype('int64'), utc=True).astype('datetime64[ns, UTC]')
    for c in df.columns:
        if isinstance(df[c].dtype, pd.CategoricalDtype): df[c] = df[c].astype(object)   # the stored schema stays plain string
    out = os.path.join(a.out_dir, name + '.parquet'); df = df.sort_values(key).reset_index(drop=True)
    df.to_parquet(out + '.part', index=False); os.replace(out + '.part', out); print(name, 'rows', len(df)); return df


# ---------- prior-session dollar volume, shared by (a) and (b)
if only & {'a', 'b', 'd', 'e'}:
    b = load_bars()
    day_av = b.groupby('date').visible_at.max().rename('available_at')

if only & {'a', 'd', 'e'}:
    import pyarrow.parquet as pq
    _t = pq.read_table(os.path.join(a.refdata, 'ticker_snapshots_monthend.parquet'), columns=['snap', 'ticker', 'type', 'fetched_at']
                       + (['composite_figi', 'cik'] if 'a' in only else []))
    sn = _t.to_pandas(strings_to_categorical=True); del _t   # 5.8M rows: categorical strings (part a maps codes, b/d/e use snap/type)
    for _c in ('ticker', 'type'):
        if isinstance(sn[_c].dtype, pd.CategoricalDtype): sn[_c] = sn[_c].astype(object) if only - {'a'} else sn[_c]
    sn['snap_av'] = snap_available(sn); sn = sn.drop(columns='fetched_at')
    snaps = sn.groupby('snap').snap_av.max().sort_values().reset_index()
if 'a' in only:
    # array form (12-22, 27M bars from 2015-12-01 OOM'd a 4Gi pod in the frame merge): the same rule as before. Per date the newest
    # snap available by the date's available_at; per (snap, ticker) the snap's type (first listing row; absent or null -> UNKNOWN);
    # rank per (date, type) by dollar_volume desc, ties by ticker asc; keep rank <= RANK_CAP.
    d = day_av.reset_index().sort_values('available_at')
    d = pd.merge_asof(d, snaps.rename(columns={'snap_av': 'available_at_snap'}), left_on='available_at', right_on='available_at_snap',
                      direction='backward')
    d = d.dropna(subset=['snap']).set_index('date')
    cats = b.ticker.cat.categories; used = pd.Index(d.snap.unique())
    # type fill (navigator a500a93e): a NULL type takes the type of the ticker's NEXT typed snap when that row is the same listing
    # (same composite FIGI; with no FIGI on the NULL row, same CIK); a reused ticker stays UNKNOWN. type_basis says which.
    def _cat(x): return x if isinstance(x.dtype, pd.CategoricalDtype) else x.astype('category')
    snc = _cat(sn.snap); scats = pd.Index([str(c) for c in snc.cat.categories]); used_s = pd.Index([str(u) for u in used])
    keep_snap = np.asarray(scats >= used_s.min())[snc.cat.codes.values]   # codes only: no 5.8M-row object copies (4Gi pod)
    s1 = sn.loc[keep_snap, ['snap', 'ticker', 'type', 'composite_figi', 'cik']].drop_duplicates(['snap', 'ticker'])
    s1 = s1.sort_values(['ticker', 'snap']).reset_index(drop=True)
    tkv = _cat(s1.ticker); tkc = tkv.cat.codes.values; tyv = _cat(s1.type); tyc = tyv.cat.codes.values.astype(np.int32)
    fgc = pd.factorize(s1.composite_figi)[0]; ckc = pd.factorize(s1.cik)[0]   # NaN -> -1, no string copies
    snp = used_s.get_indexer(pd.Index([str(c) for c in _cat(s1.snap).cat.categories]))[_cat(s1.snap).cat.codes.values]; del s1
    typed = tyc >= 0
    nx = pd.Series(np.where(typed, np.arange(len(tyc)), np.nan)).groupby(tkc).bfill().values   # next typed row of the same ticker (same row if typed)
    has = ~np.isnan(nx); jj = np.where(has, nx, 0).astype(np.int64)
    same = has & (((fgc >= 0) & (fgc == fgc[jj])) | ((fgc < 0) & (ckc >= 0) & (ckc == ckc[jj])))
    cand = ~typed & same
    # quantum-reviewer 16fd94eb: where the listing's typed snaps disagree (the next typed snap vs the typed snap after it, same
    # listing), the filled type would be a later fact: leave UNKNOWN.
    tp = np.flatnonzero(typed); nt2 = np.full(len(tyc), -1, np.int64)
    if len(tp) > 1:
        st = tkc[tp][1:] == tkc[tp][:-1]; nt2[tp[:-1][st]] = tp[1:][st]
    j2 = nt2[jj]; j2c = np.maximum(j2, 0)
    same2 = (j2 >= 0) & np.where(fgc[jj] >= 0, fgc[j2c] == fgc[jj], ckc[j2c] == ckc[jj])
    disagree = cand & same2 & (tyc[j2c] != tyc[jj])
    fill = cand & ~disagree
    print('type fill: NULL rows', int((~typed).sum()), 'filled', int(fill.sum()), 'left UNKNOWN (disagree)', int(disagree.sum()),
          'listings disagreeing', len(set(zip(fgc[disagree].tolist(), ckc[disagree].tolist()))), flush=True)
    tyc = np.where(fill, tyc[jj], tyc); bas = np.where(typed, 0, np.where(fill, 1, 2)).astype(np.int8)
    tnames = [str(c) for c in tyv.cat.categories]
    types = sorted(set(tnames) | {'UNKNOWN'}); unk = types.index('UNKNOWN')
    BAS = ['snap', 'filled_next_snap', 'none']
    tmap = np.array([types.index(t) for t in tnames] + [unk], np.int16)   # index -1 (NULL) -> UNKNOWN
    ty1 = tmap[np.where(tyc >= 0, tyc, len(tnames))]
    tc1 = cats.get_indexer(pd.Index([str(c) for c in tkv.cat.categories]))[tkc]
    ok = (tc1 >= 0) & (snp >= 0)
    T = np.full((len(used), len(cats)), unk, np.int16); T[snp[ok], tc1[ok]] = ty1[ok]
    Bt = np.full((len(used), len(cats)), 2, np.int8); Bt[snp[ok], tc1[ok]] = bas[ok]
    del tkc, tyc, fgc, ckc, snp, typed, nx, has, jj, same, cand, tp, nt2, j2, j2c, same2, disagree, fill, bas, ty1, tc1, ok
    if only == {'a'}: del sn
    import gc; gc.collect()   # 12-22: the fill's temporaries + sn held through the bar sort OOM'd 4Gi
    keep = b.date.isin(d.index).values
    bd = b.date.values[keep].astype('datetime64[ns]').astype('int64'); tc = np.asarray(b.ticker.cat.codes)[keep]; dv = b.dollar_volume.values[keep]
    if only == {'a'}: del b   # nothing else reads the bars: free ~1 GB before the sort
    ud = np.unique(bd); si = used.get_indexer(d.snap.reindex(pd.to_datetime(ud)).values)
    ri = si[np.searchsorted(ud, bd)]; ty = T[ri, tc]; bs = Bt[ri, tc]; del T, Bt, keep, ri
    o = np.lexsort((tc, -dv, ty, bd)); bd, tc, dv, ty, bs = bd[o], tc[o], dv[o], ty[o], bs[o]; del o
    new = np.ones(len(bd), bool); new[1:] = (bd[1:] != bd[:-1]) | (ty[1:] != ty[:-1])
    start = np.maximum.accumulate(np.where(new, np.arange(len(bd)), 0)); rk = np.arange(len(bd)) - start + 1
    k = rk <= RANK_CAP; dates = pd.to_datetime(bd[k]).astype('datetime64[us]')   # the stored schema: timestamp[us]
    av = next_day(d.available_at.reindex(pd.to_datetime(bd[k])).values.astype('int64'), dates)
    x = pd.DataFrame({'date': dates, 'type': np.array(types, dtype=object)[ty[k]], 'rank': rk[k].astype('int64'),
                      'ticker': cats.values[tc[k]].astype(object), 'dollar_volume': dv[k], 'available_at': av, 'inputs_visible_at': av,
                      'type_basis': np.array(BAS, dtype=object)[bs[k]]})
    A = write(x, 'dollar_volume_rank_pit_v1', ['date', 'type', 'rank'])

SAME_Q = 45
LISTED_FROM = pd.Timestamp('2026-12-29')   # from here D's list is written on D before the open; its inputs stop at 07:00 ET, so a later rebuild gives the same list (quantum-reviewer)
if 'b' in only:
    sess = pd.Series(sorted(b.date.unique()))
    cs = rth_sessions(); nxt = cs[cs > sess.iloc[-1]].min()
    with open(os.path.join(a.asof, 'earnings_calendar_pit_v1', 'frontier.json')) as f: built = pd.Timestamp(json.load(f)['built_utc']).tz_convert('America/New_York')
    if nxt == built.tz_localize(None).normalize() and built.hour >= 7: sess = pd.concat([sess, pd.Series([nxt])], ignore_index=True)
    else: print('earnings_overnight_rank_pit_v1 next session', nxt.date(), 'not written: the stored calendar was built', built.strftime('%Y-%m-%d %H:%M ET'))
    cal = load('earnings_calendar_pit_v1', ['ticker', 'report_date', 'session', 'time'])
    cal['report_date'] = pd.to_datetime(cal.report_date).dt.normalize()
    bd = {k: g[['ticker', 'dollar_volume', 'visible_at']] for k, g in b.groupby('date')}
    rows = []
    for prev, D in zip(sess[:-1], sess[1:]):
        if D < pd.Timestamp('2024-01-03'): continue
        cut = pd.Timestamp(D.strftime('%Y-%m-%d') + ' 09:30', tz='America/New_York').value - 1
        seen = cut if D < LISTED_FROM else pd.Timestamp(D.strftime('%Y-%m-%d') + ' 07:00', tz='America/New_York').value - 1
        # the calendar keys on (ticker, report_date) and carries no fiscal period, so a MOVED date is a new key beside the old one.
        # One release per ticker per quarter: of the rows within +-SAME_Q days of D (a release cycle is ~91 d, two releases of one
        # ticker are never closer than ~60 d), the newest visible at the cut is the ticker's date for this quarter. Then the
        # amc/bmo test. CAG 12-18 (seen 11-27) is superseded by 2027-01-06 (seen 12-16): not listed on 12-18 (massive 663c57a4).
        if D >= LISTED_FROM and 'stamp' in cal:   # D's calendar is stamped 06:00 and lands ~07:15-07:55: the list is known once it is held, and never after the open
            h = cal.visible_at[(cal['stamp'] <= seen) & (cal.visible_at > seen) & (cal.visible_at <= cut)]
            if len(h): seen = int(h.max())
        c = cal[(cal.visible_at <= seen) & (cal.report_date >= D - pd.Timedelta(days=SAME_Q)) & (cal.report_date <= D + pd.Timedelta(days=SAME_Q))]
        c = c.sort_values(['ticker', 'visible_at', 'seq']).drop_duplicates('ticker', keep='last')
        c = c[((c.report_date == prev) & (c.session == 'amc')) | ((c.report_date == D) & (c.session == 'bmo'))]
        if c.empty: continue
        dv = bd[prev]; dv = dv[dv.visible_at <= seen][['ticker', 'dollar_volume']]
        c = c.merge(dv, on='ticker', how='left').sort_values(['dollar_volume', 'ticker'], ascending=[False, True], na_position='last')
        c['rank'] = np.arange(1, len(c) + 1); c.loc[c.dollar_volume.isna(), 'rank'] = pd.NA
        c['date'] = D; c['prev_session'] = prev; c['available_at'] = cut; c['inputs_visible_at'] = seen  # the calendar rows AND the prior-session bars used were visible by the cut
        rows.append(c[['date', 'ticker', 'report_date', 'session', 'time', 'prev_session', 'dollar_volume', 'rank', 'available_at', 'inputs_visible_at']])
    B = pd.concat(rows, ignore_index=True); B['rank'] = B['rank'].astype('Int32')
    B = write(B, 'earnings_overnight_rank_pit_v1', ['date', 'ticker'])

if 'c' in only:
    o = pd.read_parquet(os.path.join(a.asof, 'options_oi_contract_daily_v1', 'versions.parquet'),
                        columns=['contract', 'oi_session', 'underlying', 'expiration', 'strike', 'type', 'delta', 'open_interest', 'available_at', 'visible_at', 'seq'])
    o['visible_at'] = ns(o.visible_at); o = o[o.visible_at < SENTINEL]; o['available_at'] = ns(o.available_at)
    o = o.sort_values(['contract', 'oi_session', 'visible_at', 'seq']).drop_duplicates(['contract', 'oi_session'], keep='first')
    o = o[o.open_interest.notna()]
    g = ['underlying', 'expiration', 'oi_session']
    o = o.sort_values(g + ['open_interest', 'contract'], ascending=[True, True, True, False, True])
    o['rank'] = o.groupby(g).cumcount() + 1
    o['available_at'] = o.groupby(g).available_at.transform('max')
    o['inputs_visible_at'] = o.groupby(g).visible_at.transform('max')
    C = write(o[g + ['rank', 'contract', 'strike', 'type', 'delta', 'open_interest', 'available_at', 'inputs_visible_at']].copy(), 'options_oi_rank_pit_v1', g + ['rank'])

TOPN, ME_WIN, FLOOR = 1500, 12, 5.0
if 'd' in only:
    cal = pd.to_datetime(pd.read_parquet(os.path.join(a.refdata, 'us_equity_rth_sessions_v1.parquet'), columns=['date']).date).dt.normalize()
    me = cal.groupby(cal.dt.to_period('M')).max().sort_values().reset_index(drop=True)   # calendar month-end sessions
    have = set(day_av.index); sess = pd.Series(sorted(have))
    me = me[(me >= sess.min()) & (me <= sess.max())].reset_index(drop=True)
    m = b[b.date.isin(set(me))]
    dv = m.pivot(index='ticker', columns='date', values='dollar_volume'); cl = m.pivot(index='ticker', columns='date', values='c').astype(float)
    snap_t = sn.drop_duplicates(['snap', 'ticker'])[['snap', 'ticker', 'type']]
    out = []; skipped = 0
    for k in range(ME_WIN - 1, len(me)):
        w = list(me[k - ME_WIN + 1:k + 1])
        if not all(x in have for x in w): skipped += 1; continue
        cut = int(day_av.loc[w].max())   # every window bar visible
        sp = snaps[snaps.snap_av <= cut]
        if sp.empty: skipped += 1; continue
        t = snap_t[snap_t.snap == sp.snap.iloc[-1]]; cs = set(t.ticker[t.type == 'CS'])
        v = dv.reindex(columns=w); c = cl.reindex(columns=w)
        ok = v.notna().all(axis=1) & np.isfinite(v).all(axis=1) & (c >= FLOOR).all(axis=1) & v.index.isin(cs)
        r = pd.DataFrame({'ticker': v.index[ok], 'median_dv': v[ok].median(axis=1).values})
        r = r.sort_values(['median_dv', 'ticker'], ascending=[False, True]).head(TOPN)
        r['rank'] = np.arange(1, len(r) + 1); r['window_from'] = w[0]; r['window_to'] = w[-1]; r['snap'] = sp.snap.iloc[-1]
        nxt = me[k + 1] if k + 1 < len(me) else sess.max() + pd.Timedelta(days=1)
        for S in sess[(sess >= w[-1]) & (sess < nxt)]:
            x = r.copy(); x['date'] = S; x['available_at'] = max(cut, int(day_av.loc[S])); out.append(x)
    D = pd.concat(out, ignore_index=True); D['available_at'] = next_day(D.available_at, D.date); D['type'] = 'CS'; D['inputs_visible_at'] = D['available_at']
    print('windows skipped (a month-end with no bars, or no snapshot yet)', skipped)
    D = write(D[['date', 'rank', 'ticker', 'type', 'median_dv', 'window_from', 'window_to', 'snap', 'available_at', 'inputs_visible_at']].copy(),
              'top1500_dv_median12me_every_close5_pit_v1', ['date', 'rank'])

SYM_TOP, SYM_STALE, SYM_FROM = 50, 5, pd.Timestamp('2024-01-03')
if 'e' in only:
    # sessions from the calendar through the one after the newest bar date: D is listed before its own open (live: built ~07:30 ET)
    cal = rth_sessions()
    nxt = cal[cal > b.date.max()].min()
    sess = cal[(cal >= SYM_FROM - pd.Timedelta(days=10)) & (cal <= nxt)].reset_index(drop=True)
    S = pd.DataFrame({'D': sess, 'prev_session': sess.shift(1), 'i': np.arange(len(sess))})
    S['cut'] = ns(pd.to_datetime(S.D.dt.strftime('%Y-%m-%d') + ' 09:30').dt.tz_localize('America/New_York')) - 1   # int ns (ns(): a us-unit column would give us)
    S = S.dropna(subset=['prev_session'])
    s = load('symphony_ticker_v1', ['date', 'ticker', 'code', 'code_d5', 'T', 'V', 'provisional'])
    s['code_date'] = pd.to_datetime(s.date).dt.normalize().astype('datetime64[ns]'); s = s.drop(columns='date')
    s = s[s.code_date >= SYM_FROM - pd.Timedelta(days=30)].sort_values('visible_at')
    # the first session whose cut sees the row (visible_at <= cut)
    s = pd.merge_asof(s, S[['cut', 'i']].sort_values('cut'), left_on='visible_at', right_on='cut', direction='forward').dropna(subset=['i'])
    s['i'] = s.i.astype(int)
    # newest row per (ticker, first session): latest code_date, then latest version
    s = s.sort_values(['ticker', 'i', 'code_date', 'visible_at', 'seq']).drop_duplicates(['ticker', 'i'], keep='last')
    s = s[s.code_date >= s.groupby('ticker').code_date.cummax()]   # an older day restated later does not replace a newer day already seen
    # a row stays the ticker's newest until the next one becomes visible, and is not carried past SYM_STALE sessions after its code_date
    s['i_end'] = s.groupby('ticker').i.shift(-1).fillna(len(sess)).astype(int)
    ci = pd.Series(np.arange(len(sess)), index=sess)
    s['i_cd'] = s.code_date.map(ci)
    s = s[s.i_cd.notna()]
    s['i_end'] = np.minimum(s.i_end, s.i_cd.astype(int) + SYM_STALE + 1)
    s = s[s.i_end > s.i]
    n = (s.i_end - s.i).to_numpy()
    g = s.loc[s.index.repeat(n)].copy(); g['i'] = g.i.to_numpy() + np.concatenate([np.arange(k) for k in n])
    g = g.drop(columns=['cut', 'i_end', 'i_cd', 'visible_at', 'seq']).merge(S[['i', 'D', 'prev_session', 'cut']], on='i')
    g = g[g.D >= SYM_FROM]
    # type CS from the newest month-end snapshot available by the cut
    dsn = pd.merge_asof(S[['i', 'cut']].sort_values('cut'), snaps.rename(columns={'snap_av': 'cut_snap'}), left_on='cut', right_on='cut_snap', direction='backward')
    g = g.merge(dsn[['i', 'snap']], on='i', how='left').merge(sn.drop_duplicates(['snap', 'ticker'])[['snap', 'ticker', 'type']], on=['snap', 'ticker'], how='left')
    g = g[(g.type == 'CS') & g.code.notna()]   # a newest row with no code (too little history) is in no code's list
    bp = b[['ticker', 'date', 'dollar_volume', 'visible_at']].rename(columns={'date': 'prev_session'}); bp['prev_session'] = bp.prev_session.astype('datetime64[ns]')
    g = g.merge(bp, on=['ticker', 'prev_session'], how='left')
    g.loc[g.visible_at.isna() | (g.visible_at > g.cut), 'dollar_volume'] = np.nan
    g = g.sort_values(['D', 'code', 'dollar_volume', 'ticker'], ascending=[True, True, False, True], na_position='last')
    g['rank'] = (g.groupby(['D', 'code']).cumcount() + 1).astype('Int32'); g.loc[g.dollar_volume.isna(), 'rank'] = pd.NA
    g = g[g['rank'].isna() | (g['rank'] <= SYM_TOP)]
    g['date'] = g.D; g['available_at'] = g.cut; g['inputs_visible_at'] = g.cut
    E = write(g[['date', 'ticker', 'code', 'code_d5', 'T', 'V', 'provisional', 'code_date', 'prev_session', 'dollar_volume', 'rank',
                 'available_at', 'inputs_visible_at']].copy(), 'symphony_code_rank_pit_v1', ['date', 'ticker'])
    print('symphony_code_rank_pit_v1 sessions', E.date.nunique(), E.date.min().date(), E.date.max().date(), 'codes', E.code.nunique(),
          'null rank', int(E['rank'].isna().sum()), 'provisional', int(E.provisional.sum()))
