#!/usr/bin/env python3
"""ticker_renames_pit_v1: point-in-time ticker renames (old_ticker -> new_ticker at effective), thread-quantum-navigator-8 46f68a4e, plan:P20.
Sources, in order: (1) quantum-data ticker_events_pit_v1 (Massive ticker_change events keyed by composite FIGI: consecutive tickers
of one FIGI = a rename at the later event date; source 'figi'); (2) cik_ticker_monthend_pit_v1 ACTIVE rows (same CIK, one ticker's last active month-end snapshot
followed by another's first active one within 62 days, where (1) has no rename for that old ticker; effective = the new ticker's first
snapshot, so up to a month LATE; source 'cik'). A reorganisation that keeps the ticker (AVGO 2018, new FIGI) is no rename.
known_at = effective 00:00 ET for 'figi' rows (the public announcement date is not held; renames are announced ahead, so this is late,
never early). 'cik' rows (12-10, quantum-data / quantum-navigator a5eb0d18): known_at = max(effective 00:00 ET, available_at of the
linking evidence = cik_ticker_monthend_pit_v1 row (snap = new ticker's first snapshot, ticker = new, cik)); no such row -> dropped.
known_basis says which. --self-test runs the RED test (evidence after effective is withheld until it lands) and exits.
(3) ticker_renames_reviewed.tsv (source 'reviewed'): S&P 500 renames neither route has, or has only at month-end.
Usage: ticker_renames_pit.py [ticker_events.parquet] [--self-test]   OUT=<path> overrides the output (last line 'renames')."""
import os, re, sys, json, pandas as pd, numpy as np
def cik_known_at(o, pit):
    """o: rows with source, new_ticker, effective_date, cik, known_at (effective 00:00 ET). pit: snap, ticker, cik, available_at.
    'cik' rows -> max(known_at, evidence available_at); a 'cik' row with no evidence row is dropped. Other rows unchanged."""
    ev = pit.assign(snap=pd.to_datetime(pit.snap).dt.date)[['snap', 'ticker', 'cik', 'available_at']].drop_duplicates(['snap', 'ticker', 'cik'])
    ev = ev.rename(columns={'snap': 'effective_date', 'ticker': 'new_ticker', 'available_at': '_ev'})
    o = o.merge(ev, on=['effective_date', 'new_ticker', 'cik'], how='left')
    c = o.source == 'cik'
    o = o[~c | o._ev.notna()].copy(); c = o.source == 'cik'
    ka = pd.to_datetime(o.known_at, utc=True); evt = pd.to_datetime(o._ev, utc=True)
    o.loc[c, 'known_at'] = pd.concat([ka[c], evt[c]], axis=1).max(axis=1).astype(o.known_at.dtype)
    o['known_basis'] = np.where(c, np.where(evt > ka, 'evidence_available_at', 'effective_00ET'), 'effective_00ET')
    return o.drop(columns=['_ev'])
SHARE = {'CS', 'ADRC', 'OS', 'GDR', 'NYRS'}; LINKABLE = {'S', 'WARRANT', 'UNIT', 'RIGHT', 'PFD'}
SUF = re.compile(r'\.(WS|W|U|UN|RT|R|PR)(\.?[A-Z]*)$'); SUFK = {'WS': 'WARRANT', 'W': 'WARRANT', 'U': 'UNIT', 'UN': 'UNIT', 'RT': 'RIGHT', 'R': 'RIGHT', 'PR': 'PFD'}
def kinds(g):
    """g: one cik's rows (t, typ). -> {t: kind}. The vendor type decides; without one the suffix (.WS .U .R .PRx), then a five-letter
    W/U/R/M/N/O/P ticker whose base is another ticker of the same cik; else 'S' (share). M/N/O/P (Nasdaq preferred) also overrides a vendor
    share type: the vendor calls UCBIO, a preferred of UCBI, CS."""
    ts = set(g.t); out = {}
    for t, y in zip(g.t, g.typ):
        if len(t) == 5 and t[-1] in 'MNOP' and t[:-1] in ts and (not isinstance(y, str) or y in SHARE): out[t] = 'PFD'; continue
        if isinstance(y, str) and y: out[t] = 'S' if y in SHARE else y; continue
        m = SUF.search(t)
        if m: out[t] = SUFK[m.group(1)]
        elif len(t) >= 5 and t[-1] in 'WUR' and any(t[:-1] == b or t[:-1] == b[:4] for b in ts if b != t): out[t] = {'W': 'WARRANT', 'U': 'UNIT', 'R': 'RIGHT'}[t[-1]]
        else: out[t] = 'S'
    return out
def series(t): return t.rsplit('.PR', 1)[1] if '.PR' in t else t.rsplit('.', 1)[1] if '.' in t else t[-1]   # preferred series / class letter
TESTT = re.compile(r'^[A-Z]{0,2}TEST(\.[A-Z]+)?$')   # exchange test symbols (NTEST, NTEST.B) carry a real company's cik on some snaps
AMBIG = []   # (cik, old, candidates): two equally good successors or predecessors, no link made
HARD = {'WARRANT', 'UNIT', 'RIGHT', 'PFD', 'SP', 'INDEX'}; TRUST = {'ETF', 'ETN', 'ETS', 'ETV'}
STRONG = set()   # (old, new, effective): price bars show the handover
def bar_strong(P, path):
    """P: [(old, new, effective)]. -> the ones whose old ticker's last bar and new ticker's first bar, both in the 75 days to the effective
    snap (never later: no look-ahead), lie in consecutive sessions with a close ratio of 0.67-1.5."""
    import duckdb
    if not P: return set()
    c = duckdb.connect(); c.execute("set threads=2"); c.execute("set memory_limit='3GB'")
    c.register('x0', pd.DataFrame(P, columns=['o', 'n', 'e']).assign(i=range(len(P)), e=lambda d: d.e.astype(str))); c.execute('create temp table x as select i, o, n, cast(substr(e, 1, 10) as date) e from x0')
    c.execute(f"""create temp table b as select upper(replace(ticker, '-', '.')) t, cast(date as date) d, c from read_parquet('{path}')
        where upper(replace(ticker, '-', '.')) in (select o from x union select n from x)""")
    c.execute(f"create temp table s as select d, row_number() over (order by d) k from (select distinct cast(date as date) d from read_parquet('{path}'))")
    q = c.execute("""with o as (select i, max(d) od, arg_max(c, d) oc from x join b on b.t = x.o and d between e - 75 and e group by i),
        w as (select i, min(d) nd, arg_min(c, d) nc from x join b on b.t = x.n and d between e - 75 and e group by i)
        select i from o join w using (i) join s so on so.d = od join s sn on sn.d = nd where sn.k - so.k = 1 and nc / oc between 0.67 and 1.5""").fetchall()
    return {(P[i][0], P[i][1], pd.Timestamp(P[i][2]).date()) for (i,) in q}
def cik_pairs(act, have, norm, taken=(), strong=None):
    """act: ACTIVE month-end rows (snap, ticker, cik[, composite_figi, vendor_type]) of cik_ticker_monthend_pit_v1. Per (cik, ticker): first
    and last ACTIVE snap. a -> b links within one cik when a ended, b started with 0 < b.first - a.last <= 62 d (coexisting tickers are no
    rename; gap 0 = a handover month, never at the vendor's first snap), a is not already renamed by FIGI, and both are the same kind of
    security (share, warrant, unit, right, preferred of the same series): a SPAC's share, warrant and unit all switch at one snap.
    Known unequal FIGIs never link. Funds, notes and other types need equal FIGIs (a trust closes one fund and opens another).
    taken: (new ticker, date) of the FIGI renames; b is no candidate within 62 d of one (UCBI>UCB is FIGI, so UCBIO>UCB is none).
    strong (bar_strong): a pair whose price bars show the handover links although its FIGIs differ or its vendor types do (GMHI > LAZR typed ETF,
    TWMC > KSPN new FIGI), but never across warrant / unit / right / preferred / note, nor between two ETFs of one trust.
    A called line (X > X.CL) is the same security.
    One link per a and per b: the best by (equal FIGIs, bars, gap), mutual, and unique; a tie makes no link (AMBIG). So the result depends on
    the row values only, never on the row order (quantum-reviewer fd2ff79). Inactive rows never count (12-22 quantum-data 67a37679)."""
    a = act.assign(t=act.ticker.map(norm), snap=pd.to_datetime(act.snap))
    for c in ('composite_figi', 'vendor_type'):
        if c not in a: a[c] = None
    a = a.sort_values(['cik', 't', 'snap', 'ticker'], kind='stable'); s0 = a.snap.min(); G = a.groupby(['cik', 't'])
    cm = G.snap.agg(f='min', l='max'); cm['ff'] = G.composite_figi.first(); cm['lf'] = G.composite_figi.last(); cm['typ'] = G.vendor_type.last()
    cm = cm.reset_index(); D62 = pd.Timedelta(days=62); D0 = pd.Timedelta(0); rows = []; tk = {}
    for t, d in taken: tk.setdefault(t, []).append(pd.Timestamp(d))
    cm = cm[~cm.t.str.match(TESTT)]; n = cm.groupby('cik').t.transform('size')
    pool = []
    for c, g in cm[n > 1].groupby('cik'):
        kd = kinds(g); L = list(g.itertuples())
        for x in L:
            if x.t in have: continue
            for y in L:
                gap = y.f - x.l
                if x.t == y.t or gap > D62 or gap < D0 or (gap == D0 and not x.l > s0) or y.l <= x.l: continue
                if any(abs(y.f - d) <= D62 for d in tk.get(y.t, ())): continue
                kx, ky = kd[x.t], kd[y.t]; both = isinstance(x.lf, str) and isinstance(y.ff, str); eq = both and x.lf == y.ff
                plain = not both and ((kx == ky and kx in LINKABLE and (kx != 'PFD' or series(x.t) == series(y.t))) or y.t == x.t + '.CL')
                soft = not eq and kx not in HARD and ky not in HARD and not (kx in TRUST and ky in TRUST)
                if eq or plain or soft: pool.append((c, x.t, y.t, y.f, gap, eq, plain))
    st = strong([(q[1], q[2], q[3]) for q in pool if not q[5]]) if strong else set(); STRONG.update(st); byc = {}
    for c, o_, n_, f, gap, eq, plain in pool:
        z = (o_, n_, f.date()) in st
        if eq or plain or z: byc.setdefault(c, []).append(((0 if eq else 1, 0 if eq or z else 1, gap), o_, n_, f))
    for c, cand in byc.items():
        bx, by = {}, {}
        for k, o_, n_, _ in cand:
            bx.setdefault(o_, []).append((k, n_)); by.setdefault(n_, []).append((k, o_))
        def one(v):
            m = min(k for k, _ in v); w = [t for k, t in v if k == m]; return w[0] if len(w) == 1 else None
        for k, o_, n_, f in sorted(cand, key=lambda r: (r[1], r[2])):
            i, j_ = one(bx[o_]), one(by[n_])
            if i == n_ and j_ == o_:
                rows.append((o_, n_, f, 'cik', None, c))
                if k[2] == D0: HANDOVER.add((o_, n_, f.date()))
            elif i is None or j_ is None: AMBIG.append((c, o_, n_))
    return rows
HANDOVER = set()   # (old, new, effective) cik pairs linked by a handover month: kept only with equal FIGIs (keep_cik)
def keep_cik(cik, both, eq, still, ho, bars=False):
    """quantum-reviewer b9542f1: a cik row survives if both FIGIs are known and equal, or a FIGI is missing and the old ticker is listed
    active nowhere within 62 d after. 57c6903 (12-22): a handover-month row needs equal FIGIs, never the missing-FIGI branch
    (GL>GL.PRAC 2004-03-31: common -> preferred, GL gone only at the next snap). bars (12-23): price bars show the handover (bar_strong)."""
    return ~cik | (both & eq) | bars | (~both & ~still & ~ho)
def spell(t): return (t[:-3] + 'W' if t.endswith('.WS') else t.replace('.WS.', 'W')).replace('.', '')   # ANDA.U = ANDAU, ROIC.W = ROICW, AMBC.WS = AMBCW
def spelling_only(o, path):
    """quantum-reviewer d697bb39 (12-23): bool per row; a cik row that only changes the vendor's spelling of one ticker (equal under spell()),
    where either side has no daily bar in the 75 days up to the effective date. With bars on both sides it is a real symbol change and stays."""
    import duckdb
    k = o.source.eq('cik') & pd.Series([spell(a) == spell(b) for a, b in zip(o.old_ticker, o.new_ticker)], index=o.index, dtype=bool); x = o[k]
    if not len(x): return k
    c = duckdb.connect(); c.execute("set threads=2"); c.execute("set memory_limit='3GB'")
    c.register('x0', pd.DataFrame([(i, t, str(e)[:10]) for i, a, b, e in zip(x.index, x.old_ticker, x.new_ticker, x.effective_date) for t in (a, b)], columns=['i', 't', 'e']))
    n = c.execute(f"""with b as (select upper(replace(ticker, '-', '.')) t, cast(date as date) d from read_parquet('{path}') where upper(replace(ticker, '-', '.')) in (select t from x0))
        select x0.i, x0.t, count(b.d) from x0 left join b on b.t = x0.t and b.d between cast(x0.e as date) - 75 and cast(x0.e as date) group by 1, 2""").fetchall()
    bad = {i for i, _, m in n if m == 0}
    return k & pd.Series([i in bad for i in o.index], index=o.index)
def same_day(j, path):
    """Two tickers of one FIGI dated the same day (ONOV and CTM 2022-10-13, NIOB and NB 2023-03-21, both moves from OTC to an exchange) have
    no order of their own: the pair used to follow the input row order and flipped between runs. The one with a daily bar that day is the new
    ticker (k = 1, last). With no bar or more than one the day's order is unknown: all its rows are dropped, so no link is made from them."""
    import duckdb
    j = j.drop_duplicates(['composite_figi', 't', 'd']).assign(k=0); n = j.groupby(['composite_figi', 'd']).t.transform('size'); x = j[n > 1]
    if not len(x): return j
    c = duckdb.connect(); c.register('x', x[['t', 'd']].drop_duplicates())
    bar = set(c.execute(f"""select distinct x.t, x.d from x join read_parquet('{path}') b on upper(replace(b.ticker, '-', '.')) = x.t
        and cast(b.date as date) = cast(x.d as date)""").fetchall()); bar = {(t, pd.Timestamp(d)) for t, d in bar}
    k = pd.Series([int((t, d) in bar) for t, d in zip(x.t, x.d)], index=x.index); j.loc[x.index, 'k'] = k
    bad = (k.groupby([x.composite_figi, x.d]).transform('sum') != 1) | (n[x.index] > 2)
    print('same-day ticker events', x.groupby(['composite_figi', 'd']).ngroups, 'unordered, dropped', x[bad][['t', 'd']].astype(str).values.tolist(), flush=True)
    return j.drop(index=x.index[bad])
def named(j):
    """Events that carry a ticker. The vendor sends ticker '' when it no longer has one for the FIGI (160 events, 145 with nothing after, most dated
    2023-11-18, some while the old ticker still trades). '' is no ticker: a link through it joins unrelated securities (quantum-reviewer b64e4ddd).
    The event is ignored, so the tickers before and after it are consecutive tickers of one FIGI and link at the later one's date."""
    return j[j.t != '']
BAD_CIK = {('GRT', 'WPG', '2015-01-31'), ('GECCZ', 'GECCG', '2025-09-30')}   # d697bb39: WPG was listed under its own CIK beside GRT; two notes that traded side by side
def append_only(live, new):
    """quantum-reviewer fd2ff79 (12-23): a full rebuild may not replace the live file until cik_pairs has a fixed tie order (shares and
    warrants of one SPAC start on the same snap, so the pairs flip between runs). Every live row is kept as is; a new row is added only if
    its key is new and, for a cik row, it is effective within 62 days of the newest live row and neither its old nor its new ticker already
    has a live row within 62 days (a flipped pair shares one of them)."""
    K = ['old_ticker', 'new_ticker', 'effective_date']; d = lambda x: pd.to_datetime(x.effective_date.astype(str))
    seen = set(zip(live.old_ticker, live.new_ticker, live.effective_date.astype(str))); W = pd.Timedelta(days=62); ld = d(live); top = ld.max()
    def ok(r):
        e = pd.Timestamp(str(r.effective_date))
        if (r.old_ticker, r.new_ticker, str(r.effective_date)) in seen: return False
        near_ = ((live.old_ticker == r.old_ticker) | (live.new_ticker == r.new_ticker)) & ((ld - e).abs() <= W)
        return r.source != 'cik' or (e >= top - W and not near_.any())
    add = new[[ok(r) for r in new.itertuples()]]
    print('append-only: live', len(live), 'added', len(add), add[K + ['source']].astype(str).values.tolist()[:20])
    if not len(add): return live
    add = add[list(live.columns)].copy(); add['known_at'] = pd.to_datetime(add.known_at, utc=True).dt.tz_convert(live.known_at.dt.tz).astype(live.known_at.dtype)
    return pd.concat([live, add], ignore_index=True).sort_values(['effective_date', 'old_ticker'], kind='stable').reset_index(drop=True)
if '--self-test' in sys.argv:   # RED: a cik row whose evidence lands after the effective date is withheld until the evidence arrives
    k = pd.Timestamp('2020-03-31', tz='America/New_York').tz_convert('UTC')
    o = pd.DataFrame({'old_ticker': ['OLD', 'OLD2', 'F1'], 'new_ticker': ['NEW', 'NEW2', 'F2'], 'effective_date': [pd.Timestamp('2020-03-31').date()] * 3,
                      'known_at': [k] * 3, 'source': ['cik', 'cik', 'figi'], 'composite_figi': [None, None, 'X'], 'cik': ['1', '2', None]})
    late = pd.Timestamp('2020-04-15 13:00', tz='UTC')
    pit = pd.DataFrame({'snap': ['2020-03-31'], 'ticker': ['NEW'], 'cik': ['1'], 'available_at': [late]})
    r = cik_known_at(o, pit).set_index('new_ticker')
    assert r.loc['NEW', 'known_at'] == late and r.loc['NEW', 'known_basis'] == 'evidence_available_at', r
    assert 'NEW2' not in r.index, 'cik row without evidence must be dropped'
    assert r.loc['F2', 'known_at'] == k, 'figi rows unchanged'
    asof = pd.Timestamp('2020-04-01 12:00', tz='UTC'); assert not (r.loc['NEW', 'known_at'] <= asof), 'visible before evidence'
    # RED on the cik_ticker_map route: the old ticker is inactive after the gap (delisted rows run on), the rename must still be emitted
    act = pd.DataFrame({'snap': ['2019-07-31', '2019-08-31', '2019-09-30', '2019-10-31'], 'ticker': ['HEB', 'HEB', 'AIM', 'AIM'], 'cik': ['946644'] * 4})
    _r = cik_pairs(act, set(), lambda t: t)
    assert [(x[0], x[1], str(x[2].date())) for x in _r] == [('HEB', 'AIM', '2019-09-30')], _r
    co = pd.DataFrame({'snap': ['2019-07-31', '2019-08-31', '2019-08-31', '2019-09-30', '2019-09-30'], 'ticker': ['A1', 'A1', 'B1', 'A1', 'B1'], 'cik': ['9'] * 5})
    assert cik_pairs(co, set(), lambda t: t) == [], 'coexisting'
    ho = pd.DataFrame({'snap': ['2021-11-30', '2021-12-31', '2021-12-31', '2022-01-31'], 'ticker': ['CLI', 'CLI', 'VRE', 'VRE'], 'cik': ['924901'] * 4})
    assert [(x[0], x[1]) for x in cik_pairs(ho, set(), lambda t: t)] == [('CLI', 'VRE')], 'handover month'
    assert ('CLI', 'VRE', pd.Timestamp('2021-12-31').date()) in HANDOVER
    sp = pd.DataFrame([(s, t, '7', None, y) for t, y, ss in [('LOAK', 'CS', ('2020-10-31', '2020-11-30')), ('LOAKW', 'WARRANT', ('2020-10-31', '2020-11-30')),
        ('DNMR', 'CS', ('2020-12-31', '2021-01-31')), ('DNMR.WS', None, ('2020-12-31', '2021-01-31'))] for s in ss], columns=['snap', 'ticker', 'cik', 'composite_figi', 'vendor_type'])
    want = {('LOAK', 'DNMR'), ('LOAKW', 'DNMR.WS')}   # RED on the old code: which pair came out depended on the row order
    for q in range(8): assert {x[:2] for x in cik_pairs(sp.sample(frac=1, random_state=q), set(), lambda t: t)} == want, q
    fd = pd.DataFrame({'snap': ['2020-01-31', '2020-02-29', '2020-03-31', '2020-04-30'], 'ticker': ['FA', 'FA', 'FB', 'FB'], 'cik': ['8'] * 4, 'composite_figi': None, 'vendor_type': 'ETF'})
    assert cik_pairs(fd, set(), lambda t: t) == [], 'two funds of one trust'
    tw = pd.DataFrame({'snap': ['2020-01-31', '2020-02-29', '2020-03-31', '2020-03-31'], 'ticker': ['T', 'T', 'TA', 'TB'], 'cik': ['8'] * 4, 'composite_figi': None, 'vendor_type': 'CS'})
    assert cik_pairs(tw, set(), lambda t: t) == [], 'two equally good successors'
    uc = pd.DataFrame([(s, t, '6', None, 'CS') for t, ss in [('UCBI', ('2024-06-30', '2024-07-31')), ('UCBIO', ('2024-06-30', '2024-07-31')), ('UCB', ('2024-08-31', '2024-09-30'))]
        for s in ss], columns=['snap', 'ticker', 'cik', 'composite_figi', 'vendor_type'])
    assert cik_pairs(uc, {'UCBI'}, lambda t: t) == [] and cik_pairs(uc.replace('UCBIO', 'UCBQ'), {'UCBI'}, lambda t: t, {('UCB', '2024-08-02')}) == [], 'preferred > common; taken by a FIGI rename'
    ts_ = pd.DataFrame({'snap': ['2016-08-31', '2016-09-30', '2016-09-30'], 'ticker': ['AMTG', 'NTEST', 'NTEST.B'], 'cik': ['5'] * 3})
    assert cik_pairs(ts_, set(), lambda t: t) == [], 'test symbols'
    gm = pd.DataFrame([(s, t, '4', g, y) for t, y, g, ss in [('GMHI', 'CS', 'F1', ('2020-10-31', '2020-11-30')), ('LAZR', 'ETF', 'F2', ('2020-12-31', '2021-01-31')), ('LAZRW', 'WARRANT', None, ('2020-12-31', '2021-01-31'))]
        for s in ss], columns=['snap', 'ticker', 'cik', 'composite_figi', 'vendor_type'])
    assert cik_pairs(gm, set(), lambda t: t) == [], 'unequal FIGIs, no bars'
    assert [x[:2] for x in cik_pairs(gm, set(), lambda t: t, (), lambda P: {(a, b, f.date()) for a, b, f in P})] == [('GMHI', 'LAZR')], 'bars prove it; the warrant is never offered'
    import tempfile; bf = tempfile.mkdtemp() + '/b.parquet'
    pd.DataFrame([(d, t, c) for t, c, ds in [('O', 10., ('2020-12-01', '2020-12-02')), ('N', 10.5, ('2020-12-03', '2020-12-04')), ('L', 10., ('2020-12-02', '2020-12-03')), ('Z', 10., ('2021-01-04',))] for d in ds], columns=['date', 'ticker', 'c']).to_parquet(bf)
    e_ = pd.Timestamp('2020-12-31'); assert bar_strong([('O', 'N', e_), ('O', 'L', e_), ('O', 'Z', e_), ('L', 'Z', e_)], bf) == {('O', 'N', e_.date())}, 'next session only, nothing after the snap'
    sx = pd.DataFrame([('O', 'O.', 'cik'), ('AU', 'A.U', 'cik'), ('N', 'L', 'cik'), ('LW', 'L.WS', 'cik'), ('AU', 'A.U', 'figi')], columns=['old_ticker', 'new_ticker', 'source']).assign(effective_date=e_.date())
    pd.DataFrame([('2020-12-01', 'LW', 1.), ('2020-12-02', 'L.WS', 1.), ('2020-12-01', 'AU', 1.), ('2021-01-04', 'A.U', 1.)], columns=['date', 'ticker', 'c']).to_parquet(bf + '2')
    assert spelling_only(sx, bf + '2').tolist() == [True, True, False, False, False], 'spelling only: dropped unless both spellings have bars by the effective date'
    B = lambda *v: pd.Series(list(v))   # GL>GL.PRAC shape: handover, no FIGI -> not emitted; handover with equal FIGIs -> kept
    k = keep_cik(B(True, True), B(False, True), B(False, True), B(False, False), B(True, True))
    assert k.tolist() == [False, True], k
    D_ = lambda x: pd.Timestamp(x).date()   # append-only: a flipped SPAC pair and an old cik row are not added; a new figi row is
    mk = lambda r: pd.DataFrame(r, columns=['old_ticker', 'new_ticker', 'effective_date', 'source']).assign(known_at=k_, composite_figi=None, cik=None, known_basis='x')
    k_ = pd.Timestamp('2026-12-01', tz='America/New_York')
    lv = mk([('AW', 'NW', D_('2026-11-30'), 'cik'), ('Q', 'QQ', D_('2026-12-01'), 'figi')])
    ap = append_only(lv, mk([('A', 'NW', D_('2026-11-30'), 'cik'), ('Z', 'ZZ', D_('2020-01-31'), 'cik'), ('C', 'CC', D_('2026-11-30'), 'cik'), ('F', 'FF', D_('2026-12-20'), 'figi')]))
    assert list(ap.old_ticker) == ['AW', 'C', 'Q', 'F'], ap
    sf = bf + '3'; pd.DataFrame([('2022-10-13', 'NEW', 1.), ('2022-10-12', 'OLD', 1.), ('2022-10-13', 'P1', 1.), ('2022-10-13', 'P2', 1.)], columns=['date', 'ticker', 'c']).to_parquet(sf)
    sd = pd.DataFrame([('F1', 'NEW'), ('F1', 'OLD'), ('F2', 'P1'), ('F2', 'P2'), ('F3', 'Q1'), ('F3', 'Q2'), ('F4', 'ONE')], columns=['composite_figi', 't']).assign(d=pd.Timestamp('2022-10-13'))
    for z in (sd, sd.iloc[::-1]):   # the ticker with the bar is last whatever the input order; both or neither with a bar makes no link
        r_ = same_day(z, sf).sort_values(['composite_figi', 'd', 'k', 't']); assert r_.t.tolist() == ['OLD', 'NEW', 'ONE'], r_
    nb = pd.DataFrame({'composite_figi': ['F'] * 4, 't': ['A', '', 'B', 'NAN'], 'd': pd.to_datetime(['2021-01-01', '2022-01-01', '2023-01-01', '2024-01-01'])})
    assert named(nb).t.tolist() == ['A', 'B', 'NAN'], 'a blank ticker is no ticker, NAN is one'
    print('self-test PASS'); sys.exit(0)
R = os.environ.get('RN_R') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
TE = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith('--') else '/mnt/server4_store/zquantum/qf-data/refdata/rest_pit/ticker_events.parquet'
ET = 'America/New_York'; norm = lambda s: str(s).strip().upper().replace('-', '.')
e = pd.read_parquet(TE, columns=['row_json']); j = pd.json_normalize(e.row_json.map(json.loads))
j = j[(j.type == 'ticker_change') & j.composite_figi.notna() & j.ticker.notna()].copy()
j['t'] = j.ticker.map(norm); j['d'] = pd.to_datetime(j.date)
rows = []; _n = len(j); j = named(j); print('events without a ticker, ignored', _n - len(j))
j = same_day(j, R + 'stock_day_aggs_unadj.parquet')
for f, g in j.sort_values(['d', 'k', 't']).groupby('composite_figi'):
    g = g.drop_duplicates('t', keep='first')
    for a, b in zip(g.itertuples(), list(g.itertuples())[1:]):
        if a.t != b.t: rows.append((a.t, b.t, b.d, 'figi', f, None))
have = {r[0] for r in rows}
_p = pd.read_parquet(R + 'cik_ticker_monthend_pit_v1.parquet', columns=['snap', 'ticker', 'cik', 'composite_figi', 'active', 'vendor_type'])
_pa = _p[_p.active.fillna(False)].drop(columns='active').assign(snap=lambda d: pd.to_datetime(d.snap))   # ACTIVE rows only (67a37679)
_p = _pa[_pa.cik.notna()]
rows += cik_pairs(_p, have, norm, {(r[1], r[2]) for r in rows}, lambda P: bar_strong(P, R + 'stock_day_aggs_unadj.parquet')); print('cik pairs', sum(r[3] == 'cik' for r in rows), 'ambiguous, not linked', len({x[:2] for x in AMBIG}), 'bar-proven', sum((r[0], r[1], r[2].date()) in STRONG for r in rows))
o = pd.DataFrame(rows, columns=['old_ticker', 'new_ticker', 'effective', 'source', 'composite_figi', 'cik'])
o['effective'] = o.effective.dt.date; o['effective_date'] = o.effective   # date (registry schema 'date')
o['known_at'] = pd.to_datetime(o.effective_date).dt.tz_localize(ET).dt.tz_convert('UTC').astype('datetime64[us, UTC]')
o = o.drop_duplicates(['old_ticker', 'new_ticker', 'effective_date']).sort_values(['effective_date', 'old_ticker']).reset_index(drop=True)
o = o[['old_ticker', 'new_ticker', 'effective_date', 'known_at', 'source', 'composite_figi', 'cik']]
o = cik_known_at(o, pd.read_parquet(R + 'cik_ticker_monthend_pit_v1.parquet', columns=['snap', 'ticker', 'cik', 'available_at']))
# 12-11 (quantum-reviewer b9542f1 via quantum-data): a cik row survives only if (a) both FIGIs are known and equal (a rename keeps the
# security), or (b) a FIGI is missing and the old ticker is absent from EVERY month-end snapshot (any cik) within 62 days after the
# effective date. Drops shared-CIK fund links (RSPE>RWK, EFAV>LQDW) and vendor CIK swaps (FSC>FSFR). FOX>TFCF (ticker reused at once by a
# new cik) has the same shape as FSC>FSFR and is dropped too: a missing rename ends a series, a false one stitches two securities.
_last = _p.sort_values('snap').drop_duplicates(['cik', 'ticker'], keep='last').set_index(['cik', 'ticker']).composite_figi
_first = _p.sort_values('snap').drop_duplicates(['cik', 'ticker'], keep='first').set_index(['cik', 'ticker']).composite_figi
_c = o.source.eq('cik')
_fo = pd.Series([_last.get((k, t)) if c else None for k, t, c in zip(o.cik, o.old_ticker, _c)], index=o.index)
_fn = pd.Series([_first.get((k, t)) if c else None for k, t, c in zip(o.cik, o.new_ticker, _c)], index=o.index)
_both = _fo.notna() & _fn.notna()
_snaps = _pa.groupby('ticker').snap.apply(lambda s: s.values)   # listed active under any cik, or none
def _still(t, e):
    v = _snaps.get(t); e = pd.Timestamp(e)
    return v is not None and bool(((v > e.to_datetime64()) & (v <= (e + pd.Timedelta(days=62)).to_datetime64())).any())
_st = pd.Series([_still(t, e) if c else False for t, e, c in zip(o.old_ticker, o.effective_date, _c)], index=o.index)
_ho = pd.Series([(a, b, e) in HANDOVER if c else False for a, b, e, c in zip(o.old_ticker, o.new_ticker, o.effective_date, _c)], index=o.index)
print('handover rows', int(_ho.sum()), 'kept with equal FIGIs', int((_ho & _both & (_fo == _fn)).sum()))
_sb = pd.Series([c and (a, b, e) in STRONG for a, b, e, c in zip(o.old_ticker, o.new_ticker, o.effective_date, _c)], index=o.index)
o = o[keep_cik(_c, _both, _fo == _fn, _st, _ho, _sb)].reset_index(drop=True)
BAD_FIGI = {('A', 'AWD'), ('HONI', 'HON'), ('NWSA', 'NWSAV')}   # FIGI ticker_change rows contradicted by index history + Massive bars (sp500 builder 1ab15e3)
o = o[[(a, b) not in BAD_FIGI for a, b in zip(o.old_ticker, o.new_ticker)]].reset_index(drop=True)
# 12-23 (navigator-2 7551a753, quantum-data 208ec1af): (3) reviewed S&P 500 renames, ticker_renames_reviewed.tsv, one evidence note a row, exact
# date (old ticker's last bar the session before). One replaces any 'cik' row for the same old or new ticker within 62 days: those carry the
# month-end date (WFMI>WFM 05-31 for 05-06) or link a preferred or when-issued line (ACTPA>AGN, FOXVV>FOXA, IRW>TT, UTXW>RTX). figi rows win.
rv = pd.read_csv(os.environ.get('REVIEWED') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ticker_renames_reviewed.tsv'), sep='\t', dtype=str, keep_default_na=False)
rv['effective_date'] = pd.to_datetime(rv.effective_date).dt.date
assert not rv.duplicated(['old_ticker', 'effective_date']).any() and not rv.duplicated(['new_ticker', 'effective_date']).any() and (rv.evidence != '').all()
def near(col): return {(k, d) for k, d in zip(rv[col], pd.to_datetime(rv.effective_date))}
def _hit(row):
    e = pd.Timestamp(row.effective_date)
    return row.source == 'cik' and any((k == row.old_ticker and abs(e - d) <= pd.Timedelta(days=62)) for k, d in near('old_ticker')) or \
        row.source == 'cik' and any((k == row.new_ticker and abs(e - d) <= pd.Timedelta(days=62)) for k, d in near('new_ticker'))
_h = o.apply(_hit, axis=1); print('cik rows replaced by a reviewed row', sorted(zip(o[_h].old_ticker, o[_h].new_ticker, o[_h].effective_date.astype(str)))); o = o[~_h]
fg = set(zip(o[o.source == 'figi'].old_ticker, o[o.source == 'figi'].new_ticker, o[o.source == 'figi'].effective_date))
rv = rv[[k not in fg for k in zip(rv.old_ticker, rv.new_ticker, rv.effective_date)]]
rv = rv.assign(known_at=pd.to_datetime(rv.effective_date).dt.tz_localize(ET).dt.tz_convert('UTC').astype('datetime64[us, UTC]'), source='reviewed',
               composite_figi=rv.composite_figi.replace('', None), cik=rv.cik.replace('', None), known_basis='effective_00ET')
o = pd.concat([o, rv[list(o.columns)]], ignore_index=True).sort_values(['effective_date', 'old_ticker']).reset_index(drop=True)
_sp = spelling_only(o, R + 'stock_day_aggs_unadj.parquet'); _bc = pd.Series([(a, b, str(e)) in BAD_CIK for a, b, e in zip(o.old_ticker, o.new_ticker, o.effective_date)], index=o.index)
print('dropped after pairing: spelling only', int(_sp.sum()), 'refused cik rows', int(_bc.sum())); o = o[~(_sp | _bc)].reset_index(drop=True)
assert not o.duplicated(['old_ticker', 'new_ticker', 'effective_date']).any()
assert (o.old_ticker.str.strip() != '').all() and (o.new_ticker.str.strip() != '').all(), 'blank ticker in a link'
if not os.environ.get('OUT') or os.environ.get('LIVE_FILE'):   # the daily run (qd-rest-pit 07:40 ET) never rewrites a stored row
    o = append_only(pd.read_parquet(os.environ.get('LIVE_FILE') or R + 'ticker_renames_pit_v1.parquet'), o)
out = os.environ.get('OUT') or R + 'ticker_renames_pit_v1.parquet'; o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('renames', len(o), o.source.value_counts().to_dict(), o.effective_date.min(), o.effective_date.max())
