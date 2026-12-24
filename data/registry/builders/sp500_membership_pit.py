#!/usr/bin/env python3
"""sp500_membership_pit_v1: point-in-time S&P 500 membership as events (thread-quantum-navigator-8 50598229/e8978ef5, plan:P20).
Rows: index, ticker, effective_date (key, 'YYYY-MM-DD'), event_time (same date, stamp), visible_at (UTC), member (1.0 in / 0.0 out), basis, name, reason.
 - Anchor: the earliest sp500 snapshot in sp_index_constituents (Wikipedia, asof_date 2026-10-14..).
 - Seed: membership on SEED_DATE reconstructed BACKWARD from the anchor by undoing every sp500 change in sp_index_changes dated
   after SEED_DATE (removed -> back in, added -> out). Seed rows: event_time = SEED_DATE, visible_at = SEED_DATE 00:00 ET, basis seed.
 - Changes after SEED_DATE: one row per added (1.0) / removed (0.0) symbol at its effective date. visible_at = max(S&P DJI press
   release time (sp_dji_index_announcements) when one matches, effective date 00:00 ET) (main ruling 02:23Z via navigator-8
   e74e62a7): a change is never visible before its effective date; basis 'announcement' only where the release came later. Changes after the anchor come from the dated change log too.
Identity is the ticker as of the event. Renames ARE folded (12-07, navigator-8 46f68a4e): a member is carried across a rename by
two rows at the rename date (old 0.0, new 1.0, basis 'rename'), from ticker_renames_pit_v1 FIGI rows plus the MANUAL list below;
a change row naming a ticker the member no longer/not yet holds is resolved through the rename aliases. Tickers are normalised to
the stock_day_aggs convention (BRK.B; '-' and '/' -> '.'; trailing ' |' parse junk stripped). Residual overcount: the source
changes table misses pre-2005 changes, so the 2003 seed holds names that were not yet listed (AIZ, AMP, GOOG, MA ...).
From 2008-09-03 to 2012-03-05 membership comes from dated Wikipedia snapshots (block below); as_known_from 20080904. cik = CIK as of the event; ticker is the symbol as of the event (seed: as of SEED_DATE). Join cik_ticker_monthend_pit_v1
for the ticker at any other date. '.' and '-' normalised to '.'. Usage: sp500_membership_pit.py  (last line 'sp500')."""
import os, sys, pandas as pd, numpy as np
R = os.environ.get('SP5_R') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
SEED_DATE = pd.Timestamp('2003-10-01'); ET = 'America/New_York'   # cik_ticker_map snapshots start 2003-09-30, so seed tickers resolve
norm = lambda s: None if s is None or (isinstance(s, float) and np.isnan(s)) or str(s).strip() in ('', 'nan', 'None') else str(s).strip().rstrip('|').strip().upper().replace('-', '.').replace('/', '.')
cm = pd.read_parquet(R + 'cik_ticker_map.parquet', columns=['cik', 'ticker', 'first_snapshot', 'last_snapshot'])
cm['t'] = cm.ticker.map(norm); cm['f'] = pd.to_datetime(cm.first_snapshot); cm['l'] = pd.to_datetime(cm.last_snapshot)
CM = {t: g for t, g in cm.groupby('t')}
def cik_of(sym, d, newest=False):   # newest: at a rename the new ticker belongs to the company that starts using it (AGN 2015-06-15: Allergan plc, not the old Allergan)
    g = CM.get(sym)
    if g is None: return None
    d = pd.Timestamp(d); cov = g[(g.f <= d + pd.Timedelta(days=31)) & (g.l >= d - pd.Timedelta(days=31))]
    g = cov if len(cov) else g.assign(dist=np.minimum((g.f - d).abs(), (g.l - d).abs())).sort_values('dist')
    if newest and len(cov) > 1: g = g.sort_values('f', ascending=False)
    return g.cik.iloc[0]
NEWEST = cm.sort_values('l').groupby('cik').t.last().to_dict()
ANCHOR_T = set()   # filled below: tickers in the anchor snapshot
def ID(sym, d):   # identity = ticker as of the event (CIK folding measured worse on the SPY check, 12-07)
    return sym
def ticker_on(i, d):
    return i
ch = pd.read_parquet(R + 'sp_index_changes.parquet'); ch = ch[ch.index_code == 'sp500'].copy()
ch['date'] = pd.to_datetime(ch.date).dt.normalize(); ch['add'] = ch.added_symbol.map(norm); ch['rem'] = ch.removed_symbol.map(norm)
cs = pd.read_parquet(R + 'sp_index_constituents.parquet', columns=['index_code', 'asof_date', 'symbol', 'name'])
cs = cs[cs.index_code == 'sp500']; a0 = cs.asof_date.min(); ANCHOR_T.update(cs[cs.asof_date == a0].symbol.map(norm)); anchor = set(ANCHOR_T)
names = dict(zip(cs.symbol.map(norm), cs.name))
# Rename fold (navigator-8 46f68a4e): ticker_renames_pit_v1 FIGI rows + MANUAL rows (each verified 12-07 on Massive day aggs: old
# ticker's last bar the session before, new ticker's first bar on the date) + share-class fixes. The CIK-sourced rename rows are
# not used (noisy: PCLN->PQNT). A member is carried across a rename as two rows at the rename date: old 0.0, new 1.0 (basis rename).
MANUAL = [('PCLN', 'BKNG', '2018-02-27'), ('KORS', 'CPRI', '2019-01-02'), ('LUK', 'JEF', '2018-05-24'), ('HRS', 'LHX', '2019-07-01'),
          ('JEC', 'J', '2019-12-10'), ('RE', 'EG', '2023-07-10'), ('CDAY', 'DAY', '2024-02-01'), ('FLT', 'CPAY', '2024-03-25'),
          ('UA.C', 'UA', '2016-12-07'),
          # verified 12-07 on stock_day_aggs_adj: old ticker's last bar is the session before the new ticker's date
          ('TSO', 'ANDV', '2017-08-01'), ('WLP', 'ANTM', '2014-12-03'), ('WAG', 'WBA', '2014-12-31'), ('MHP', 'MHFI', '2013-05-14'),
          ('MHFI', 'SPGI', '2016-04-28'), ('MYL', 'VTRS', '2020-11-17'), ('CTL', 'LUMN', '2020-09-18'), ('SYMC', 'NLOK', '2019-11-05'),
          ('NLOK', 'GEN', '2022-11-08'), ('AOC', 'AON', '2009-12-01'), ('ERTS', 'EA', '2011-12-20'), ('FD', 'M', '2007-06-01'),
          ('JOYG', 'JOY', '2011-12-06'), ('VIA.B', 'VIAB', '2011-12-01'), ('COG', 'CTRA', '2021-10-04'), ('UTX', 'RTX', '2020-04-03'),
          ('TMK', 'GL', '2019-08-09'), ('PEAK', 'DOC', '2024-03-04'), ('WPO', 'GHC', '2013-11-29'), ('FI', 'FISV', '2025-11-11'),
          ('LB', 'BBWI', '2021-08-03'), ('GCI', 'TGNA', '2015-06-29'), ('DLPH', 'APTV', '2017-12-05'), ('COH', 'TPR', '2017-10-31'),
          ('FO', 'BEAM', '2011-10-04'), ('LTD', 'LB', '2013-12-02'), ('NU', 'ES', '2015-02-19'),
          ('CBS', 'VIAC', '2019-12-05'), ('VIAC', 'PARA', '2022-02-17'), ('PARA', 'PSKY', '2025-08-07'), ('HCP', 'PEAK', '2019-11-05'),
          ('BBT', 'TFC', '2019-12-09'), ('IR', 'TT', '2020-03-02'), ('PX', 'LIN', '2018-10-31'), ('WRK', 'SW', '2024-07-08'),
          ('FOX', 'TFCF', '2019-03-19'), ('FOXA', 'TFCFA', '2019-03-19'),
          ('NWSA', 'FOXA', '2013-07-01'), ('BHGE', 'BKR', '2019-10-18'), ('MWV', 'WRK', '2015-07-02'),
          # 12-23 navigator-2 7551a753: Watson -> Actavis -> Allergan plc. Without these the 2020 AGN removal and the old Allergan's 2015-03-23
          # removal collapsed into one seed member. Vendor bars: WPI last 2013-01-23 / ACT first 01-24; ACT last 2015-06-12 / AGN first 06-15.
          ('WPI', 'ACT', '2013-01-24'), ('ACT', 'AGN', '2015-06-15')]   # Massive REST bars: new ticker's first bar on the date
BAD_FIGI = {('A', 'AWD'), ('HONI', 'HON'), ('NWSA', 'NWSAV')}   # FIGI ticker_change rows contradicted by the index history (Agilent stayed A; Honeywell stayed HON)   # last 3: Massive REST bars (old last / new first)   # UA.C: class C traded as UA.C until 2016-12-07, then as UA (class A became UAA that day)
rn = pd.read_parquet(R + 'ticker_renames_pit_v1.parquet'); rn = rn[rn.source == 'figi'][['old_ticker', 'new_ticker', 'effective_date']]; rn = rn[[(a, b) not in BAD_FIGI for a, b in zip(rn.old_ticker, rn.new_ticker)]]
rn = pd.concat([rn, pd.DataFrame(MANUAL, columns=rn.columns)]); rn['d'] = pd.to_datetime(rn.effective_date)
rn = rn[(rn.d > SEED_DATE)].drop_duplicates(['old_ticker', 'new_ticker', 'd'])
RN = {d: list(zip(g.old_ticker, g.new_ticker)) for d, g in rn.groupby('d')}
ALIAS = {}   # any ticker -> the set of tickers it is renamed to/from (for change rows naming a later or earlier ticker)
for o_, n_ in zip(rn.old_ticker, rn.new_ticker): ALIAS.setdefault(o_, set()).add(n_); ALIAS.setdefault(n_, set()).add(o_)
def resolve(sym, s):
    if sym in s: return sym
    seen, todo = {sym}, [sym]
    while todo:
        for x in ALIAS.get(todo.pop(), ()):
            if x in s: return x
            if x not in seen: seen.add(x); todo.append(x)
    return None
def rename_fwd(s, d):   # simultaneous renames effective d; returns [(old, new)] applied to members
    pr = [(o_, n_) for o_, n_ in RN.get(d, []) if o_ in s]
    for o_, _ in pr: s.discard(o_)
    for _, n_ in pr: s.add(n_)
    return pr
alias_hits = []
NEWOF = {}   # new ticker -> [(effective, old)]
for o_, n_, d_ in zip(rn.old_ticker, rn.new_ticker, rn.d): NEWOF.setdefault(n_, []).append((d_, o_))
import pyarrow.dataset as _pds
_b = _pds.dataset(R + 'stock_day_aggs_adj.parquet').to_table(columns=['date', 'ticker'], filter=_pds.field('ticker').isin(sorted(NEWOF))).to_pandas()
BARS = {t: pd.to_datetime(g.date).sort_values().values for t, g in _b.groupby('ticker')}; del _b
def traded(sym, d):   # a bar within 5 calendar days from d
    import numpy as _np
    a = BARS.get(sym)
    if a is None: return False
    i = _np.searchsorted(a, _np.datetime64(pd.Timestamp(d))); return i < len(a) and a[i] <= _np.datetime64(pd.Timestamp(d) + pd.Timedelta(days=5))
def in_force(sym, d):   # navigator-8 9eebf93d: a changes-table row named by its post-rename ticker is carried under the ticker in force on d
    if traded(sym, d): return sym   # the named ticker traded on the change date: no carry
    seen = set()
    while sym not in seen:
        seen.add(sym); later = sorted(x for x in NEWOF.get(sym, []) if x[0] > d)
        if not later: return sym
        sym = later[0][1]
    return sym
carried = []; LOST, NOTIN = [], []
mem = set(anchor)
days = sorted(set(ch[(ch.date > SEED_DATE) & (ch.date <= a0)].date) | {d for d in RN if d <= a0}, reverse=True)
for d in days:   # undo, newest first: changes of day d, then that day's renames (renames apply before changes going forward)
    for _, r in ch[ch.date == d].iterrows():
        if r['add']:
            x = resolve(r['add'], mem)
            if not x: NOTIN.append((str(d.date()), r['add']))
            if x: mem.discard(x); alias_hits.append((d, r['add'], x)) if x != r['add'] else None
        if r['rem']:
            if r['rem'] in mem: LOST.append((str(d.date()), r['rem']))   # two members under one ticker: a rename is missing, one is lost
            mem.add(r['rem'])
    pr = [(o_, n_) for o_, n_ in RN.get(d, []) if n_ in mem]
    for _, n_ in pr: mem.discard(n_)
    for o_, _ in pr: mem.add(o_)
seed = sorted(mem)
print('LOST members (removed ticker already held)', LOST); print('added ticker never found going back', NOTIN)
an = pd.read_parquet(R + 'sp_dji_index_announcements.parquet')
an = an[an['index'].astype(str).str.contains(r'S&P 500|SP500|S&P500', case=False, regex=True) & an.ticker.notna()].copy()
an['t'] = an.ticker.map(norm); an['act'] = an.action.astype(str).str.lower().str[:3]; an['eff'] = pd.to_datetime(an.effectiveDate, errors='coerce').dt.normalize()
rows = [('sp500', ticker_on(i, SEED_DATE), cik_of(i, SEED_DATE), SEED_DATE, pd.Timestamp(SEED_DATE).tz_localize(ET).tz_convert('UTC'), 1.0, 'seed', None, 'reconstructed backward from the 2026-10-14 snapshot') for i in seed]
nm = 0; st = set(seed); ren_rows = 0
for d in sorted(set(ch[ch.date > SEED_DATE].date) | set(RN)):
    effd = pd.Timestamp(d).tz_localize(ET).tz_convert('UTC')
    for o_, n_ in rename_fwd(st, d):
        rows += [('sp500', o_, cik_of(o_, d), d, effd, 0.0, 'rename', None, f'renamed to {n_}'), ('sp500', n_, cik_of(n_, d, True), d, effd, 1.0, 'rename', None, f'renamed from {o_}')]; ren_rows += 1
    for _, r in ch[ch.date == d].iterrows():
      for sym, m, act, nmcol in ((r['add'], 1.0, 'add', 'added_name'), (r['rem'], 0.0, 'del', 'removed_name')):
        if not sym: continue
        if m == 0.0:
            x = resolve(sym, st)
            if x and x != sym: alias_hits.append((d, sym, x)); sym = x
            st.discard(sym)
        else:
            x = in_force(sym, d)
            if x != sym: carried.append((str(pd.Timestamp(d).date()), sym, x)); sym = x
            st.add(sym)
        c = an[(an.t == sym) & (an.act == act) & (an.announcedAt.dt.tz_convert(ET).dt.tz_localize(None).dt.normalize() <= r.date) & (an.announcedAt.dt.tz_convert(ET).dt.tz_localize(None) >= r.date - pd.Timedelta(days=45))]
        eff = pd.Timestamp(r.date).tz_localize(ET).tz_convert('UTC')   # main 02:23Z: visible at max(S&P DJI release, effective 00:00 ET)
        if len(c) and c.announcedAt.min() > eff: v, b = c.announcedAt.min(), 'announcement'; nm += 1
        else: v, b = eff, 'effective'
        rows.append(('sp500', sym, cik_of(sym, r.date), r.date, v, m, b, r[nmcol], r.reason))
o = pd.DataFrame(rows, columns=['index', 'ticker', 'cik', 'event_time', 'visible_at', 'member', 'basis', 'name', 'reason'])
o['event_time'] = pd.to_datetime(o.event_time).dt.date; o['effective_date'] = pd.to_datetime(o.event_time).dt.strftime('%Y-%m-%d')   # key column (navigator-8 0278c60f: the key must not hold the event_time stamp)
o['visible_at'] = pd.to_datetime(o.visible_at, utc=True).astype('datetime64[us, UTC]')
o = o.drop_duplicates(['index', 'ticker', 'event_time', 'member']).sort_values(['event_time', 'ticker', 'member']).reset_index(drop=True)

# --- Wikipedia window (navigator-8 0d7abeb8/ff1113bb, main 03:08Z): dated constituent snapshots from the revision history of
# "List of S&P 500 companies" (refdata/sp500_wikipedia_revisions_v1.json: revisions with >=490 parsed tickers). Inside the window
# [first ticker revision 2008-09-03, last revision before the 2012-03-05 floor] membership is the snapshot state: seed = the first
# snapshot (visible at its edit time), changes = diffs between consecutive snapshots that persist through the next snapshot
# (a one-revision flip is vandalism/edit war and is dropped), visible when their persistence is decidable: max(edit + 24h, next revision time) (main 03:27Z; the seed snapshot too). A diff
# matched by a changes-table row (same ticker and direction, effective within 30 days and not after the edit) keeps the effective
# date as event_time and is visible at max(announcement if any, effective 00:00 ET). At the window's end the state hands off to the
# changes-table reconstruction with reconcile rows (basis wiki_handoff) visible at that revision's edit time.
import json as _j
WREV = [r for r in _j.load(open(R + 'sp500_wikipedia_revisions_v1.json')) if r['n'] >= 490]
WIN = os.environ.get('SP5_WIKI', '1') == '1' and len(WREV) > 2
wiki_only = []
if WIN:
    # p0hk: wikipedia revisions sometimes write share classes without the dot (BFB, BRKB, VIAB) and carry preferred-share junk (SGPPRB).
    # Map a dotless class ticker to its dotted form when only the dotted form has bars; drop a PR-suffixed token that never has a bar.
    # DuckDB aggregates 50M rows without holding them: the pandas read was OOM-killed at 3Gi in the regen pod (12-23)
    import duckdb
    _c = duckdb.connect(config={'memory_limit': '1GB', 'threads': 1, 'temp_directory': '/tmp/sp5_duck'})
    RNG = {t: (pd.Timestamp(x), pd.Timestamp(y)) for t, x, y in _c.execute("select ticker, min(date), max(date) from read_parquet(?) where ticker is not null group by 1", [R + 'stock_day_aggs_adj.parquet']).fetchall()}; _c.close()
    live = lambda t, d: t in RNG and RNG[t][0] <= d <= RNG[t][1]
    WFIX = {}
    def wnorm(x, d):
        t = norm(x)
        if t is None or live(t, d): return t
        if len(t) >= 3 and '.' not in t and live(t[:-1] + '.' + t[-1], d): WFIX[t] = t[:-1] + '.' + t[-1]; return WFIX[t]
        if re.search(r'PR[A-Z]?$', t) and t not in RNG: WFIX[t] = None; return None
        return t
    import re
    T = [pd.Timestamp(r['ts']) for r in WREV]; SS = [set(y for y in (wnorm(x, pd.Timestamp(r['ts']).tz_localize(None).normalize()) for x in r['t']) if y) for r in WREV]
    print('wikipedia ticker fixes', sorted(WFIX.items(), key=str))
    DEC = [max(T[i] + pd.Timedelta(hours=24), T[i + 1]) if i + 1 < len(T) else T[i] + pd.Timedelta(hours=24) for i in range(len(T))]   # main 03:27Z: visible when persistence is decidable
    t0, t1 = T[0], T[-1]; d0, d1 = t0.tz_convert(ET).normalize().tz_localize(None), t1.tz_convert(ET).normalize().tz_localize(None)
    def state_at(d):
        st_ = set()
        for t_, m_ in zip(o[pd.to_datetime(o.event_time) <= d].ticker, o[pd.to_datetime(o.event_time) <= d].member): (st_.add if m_ == 1 else st_.discard)(t_)
        return st_
    # 12-23 (thread-quantum-library-14 0a2c3566): Wikipedia lags. A wiki-only change that is a listed rename takes the rename date (visible 00:00 ET that
    # day, as every rename row); a wiki-only removal of a ticker that had stopped trading takes the first session without a bar, visible at that
    # session's close (basis wiki+rename / wiki+lastbar). A replacement member added late on Wikipedia stays at its edit: no source dates it.
    _RV = pd.read_csv(os.environ.get('REVIEWED') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ticker_renames_reviewed.tsv'), sep='\t', dtype=str)
    WREN = sorted({(pd.Timestamp(d), a, b) for d, v in RN.items() for a, b in v} | {(pd.Timestamp(d), a, b) for a, b, d in zip(_RV.old_ticker, _RV.new_ticker, _RV.effective_date)})
    _c = duckdb.connect(config={'memory_limit': '1GB', 'threads': 1, 'temp_directory': '/tmp/sp5_duck'})
    _w = _c.execute("select ticker, date as d from read_parquet(?) where date >= ? and date <= ? and ticker in (select unnest(?::varchar[]))", [R + 'stock_day_aggs_adj.parquet', str((d0 - pd.Timedelta(days=30)).date()), str(d1.date()), sorted(set().union(*SS) | {'SPY'})]).df(); _c.close()
    WB = {t: np.sort(pd.to_datetime(g.d).values) for t, g in _w.groupby('ticker')}; WSESS = WB['SPY']
    def wiki_date(t_, m_, di, dec, i):
        for d_, a_, b_ in reversed(WREN):   # only when Wikipedia swaps the pair: the new ticker is listed after the edit, the old one was before it
            if (b_ if m_ == 1.0 else a_) == t_ and b_ in SS[i] and a_ in SS[i - 1] and d0 < d_ <= di and (di - d_).days <= 120: return d_, d_.tz_localize(ET).tz_convert('UTC'), 'wiki+rename'
        if m_ == 0.0 and t_ in WB:
            b = WB[t_]; b = b[b <= np.datetime64(di)]; j = np.searchsorted(WSESS, b[-1], side='right') if len(b) else len(WSESS)
            if j < len(WSESS) and WSESS[j] <= np.datetime64(di):
                n = pd.Timestamp(WSESS[j]); v = (n + pd.Timedelta(hours=16)).tz_localize(ET).tz_convert('UTC')
                if v < dec: return n, v, 'wiki+lastbar'
        return di, dec, 'wiki'
    pre = o[pd.to_datetime(o.event_time) < d0]; post = o[pd.to_datetime(o.event_time) > d1]
    chg = o[o.basis.isin(['effective', 'announcement'])]
    new = []
    s0 = state_at(d0 - pd.Timedelta(days=1))
    for t_ in sorted(s0 - SS[0]): new.append(('sp500', t_, cik_of(t_, d0), d0, DEC[0], 0.0, 'wiki_snapshot', None, f'not in wikipedia rev {WREV[0]["revid"]}'))
    for t_ in sorted(SS[0] - s0): new.append(('sp500', t_, cik_of(t_, d0), d0, DEC[0], 1.0, 'wiki_snapshot', None, f'in wikipedia rev {WREV[0]["revid"]}'))
    cur = set(SS[0])
    for i in range(1, len(WREV) - 1):
        nxt = [j for j in range(i + 1, len(WREV)) if j == i + 1 or T[j] <= T[i] + pd.Timedelta(hours=24)]   # persist: next revision and every revision within 24h
        add = (SS[i] - SS[i - 1]); rem = (SS[i - 1] - SS[i])
        for j in nxt: add &= SS[j]; rem -= SS[j]
        add -= cur; rem &= cur
        for t_, m_ in [(x, 1.0) for x in sorted(add)] + [(x, 0.0) for x in sorted(rem)]:
            ti = T[i]; di = ti.tz_convert(ET).normalize().tz_localize(None)
            mt = chg[(chg.ticker == t_) & (chg.member == m_) & (pd.to_datetime(chg.event_time) <= di) & (pd.to_datetime(chg.event_time) >= di - pd.Timedelta(days=30))]
            if len(mt):
                r_ = mt.iloc[-1]; new.append(('sp500', t_, r_.cik, pd.Timestamp(r_.event_time), r_.visible_at, m_, 'effective+wiki', r_['name'], f'{r_.reason}; wikipedia rev {WREV[i]["revid"]}'))
            else:
                de, ve, be = wiki_date(t_, m_, di, DEC[i], i); new.append(('sp500', t_, cik_of(t_, de, be == 'wiki+rename' and m_ == 1.0), de, ve, m_, be, None, f'wikipedia rev {WREV[i]["revid"]} {WREV[i]["ts"]}')); wiki_only.append((WREV[i]['revid'], WREV[i]['ts'], t_, m_))
            (cur.add if m_ == 1.0 else cur.discard)(t_)
    s1 = state_at(d1)
    for t_ in sorted(cur - s1): new.append(('sp500', t_, cik_of(t_, d1), d1, t1, 0.0, 'wiki_handoff', None, f'handoff to changes table after wikipedia rev {WREV[-1]["revid"]}'))
    for t_ in sorted(s1 - cur): new.append(('sp500', t_, cik_of(t_, d1), d1, t1, 1.0, 'wiki_handoff', None, f'handoff to changes table after wikipedia rev {WREV[-1]["revid"]}'))
    # one net action per (ticker, ET date) inside the window: keep the latest-visible row, drop it if it does not change state
    new.sort(key=lambda x: (pd.Timestamp(x[4]).value, x[1]))
    keep = {}
    for x in new: keep[(x[1], pd.Timestamp(x[3]).date(), x[6] == 'wiki_handoff')] = x
    new = sorted(keep.values(), key=lambda x: (pd.Timestamp(x[4]).value, x[1]))
    stt = set(s0); new2 = []
    for x in new:
        if x[6] == 'wiki_handoff': new2.append(x); continue
        if (x[5] == 1.0) != (x[1] in stt): new2.append(x); (stt.add if x[5] == 1.0 else stt.discard)(x[1])
    new = new2; wiki_only = [w for w in wiki_only if any(x[6].startswith('wiki') and x[1] == w[2] and x[5] == w[3] and str(w[0]) in x[8] for x in new)]
    n_ = pd.DataFrame(new, columns=['index', 'ticker', 'cik', 'event_time', 'visible_at', 'member', 'basis', 'name', 'reason'])
    n_['event_time'] = pd.to_datetime(n_.event_time).dt.date; n_['effective_date'] = pd.to_datetime(n_.event_time).dt.strftime('%Y-%m-%d')
    n_['visible_at'] = pd.to_datetime(n_.visible_at, utc=True).astype('datetime64[us, UTC]')
    o = pd.concat([pre, n_, post], ignore_index=True)
    o = o.drop_duplicates(['index', 'ticker', 'event_time', 'member'], keep='last').sort_values(['event_time', 'ticker', 'member']).reset_index(drop=True)
    print('wiki window', t0, t1, 'revisions', len(WREV), 'snapshot reconcile', sum(1 for x in new if x[6] == 'wiki_snapshot'), 'wiki-only changes', len(wiki_only), 'matched', sum(1 for x in new if x[6] == 'effective+wiki'), 'handoff', sum(1 for x in new if x[6] == 'wiki_handoff'))
    pd.DataFrame(wiki_only, columns=['revid', 'ts', 'ticker', 'member']).to_csv(os.environ.get('WIKI_ONLY', '/dev/null'), sep='\t', index=False)
# Monster Worldwide (MNST, MWW from 2008-11-10): cik_ticker_map gives Morgan Stanley's CIK for MNST before 2012; month-end MWW rows say 0001020416
o.loc[(o.ticker == 'MWW') | ((o.ticker == 'MNST') & (pd.to_datetime(o.event_time) < '2012-01-01')), 'cik'] = '0001020416'
# p0hk (quantum-navigator 12-07): first_tradable for every add row = the first session >= the effective date with a stock_day_aggs_adj bar.
# Consumers buy on first_tradable, never on the add date (spin-offs are added when-issued; Massive has no when-issued bars: PSX added
# 2012-04-23, first regular-way bar 2012-05-01). The build FAILS, before the write, if any add has no bar within SP5_FIRSTBAR_MAX_SESSIONS sessions.
import pyarrow.dataset as _pds2, numpy as _np2
MAXS = int(os.environ.get('SP5_FIRSTBAR_MAX_SESSIONS', '10'))
_isadd = (o.member == 1.0) & (o.basis != 'seed')
_ds = _pds2.dataset(R + 'stock_day_aggs_adj.parquet')
_bt = _ds.to_table(columns=['date', 'ticker'], filter=_pds2.field('ticker').isin(sorted(set(o[_isadd].ticker)))).to_pandas(); _bt['date'] = pd.to_datetime(_bt.date)
_sess = _np2.sort(pd.to_datetime(_ds.to_table(columns=['date'], filter=_pds2.field('ticker') == 'SPY').column('date').to_pandas()).unique())
_bars = {t: _np2.sort(g.date.values) for t, g in _bt.groupby('ticker')}; _bar0 = _bt.date.min()
_ft, _bad, _late = [], [], 0
for _t, _e, _a in zip(o.ticker, pd.to_datetime(o.event_time), _isadd):
    if not _a or _e < _bar0: _ft.append(None); continue
    _i = _np2.searchsorted(_sess, _np2.datetime64(_e))
    if _i >= len(_sess): _ft.append(None); continue   # effective after the last bar session: not yet checkable
    _b = _bars.get(_t, _np2.array([], dtype='datetime64[ns]')); _k = _np2.searchsorted(_b, _sess[_i])
    _f = pd.Timestamp(_b[_k]) if _k < len(_b) else None
    _n = None if _f is None else int(_np2.searchsorted(_sess, _np2.datetime64(_f)) - _i)
    if _f is None or _n > MAXS: _bad.append((_t, str(_e.date()), None if _f is None else str(_f.date()), _n)); _ft.append(None); continue
    _late += _n > 0; _ft.append(_f.date())
o['first_tradable'] = pd.Series(_ft, index=o.index, dtype='object'); o['first_tradable'] = pd.to_datetime(o.first_tradable).dt.date
print('first_tradable: adds', int(_isadd.sum()), 'set', int(o.first_tradable.notna().sum()), 'after the effective session', _late, 'failing (no bar within', MAXS, 'sessions)', len(_bad))
for _x in o[_isadd & o.first_tradable.notna() & (pd.to_datetime(o.first_tradable) > pd.to_datetime(o.event_time))].itertuples(): print('  first_tradable after effective', _x.ticker, _x.event_time, _x.first_tradable)
if _bad:
    for _x in _bad: print('  NO BAR within bound', *_x)
    sys.exit('p0hk: %d added members have no bar within %d sessions of the effective date; file NOT written' % (len(_bad), MAXS))
# quantum-reviewer f9a9b51/708c15be (12-07): first_tradable is a bar fact, so it ships as its own lane, sp500_first_tradable_v1, visible at the
# XNYS session CLOSE of first_tradable ("a bar exists that day" is settled only at the close); the membership rows do not carry it.
import exchange_calendars as _xc
_cal = _xc.get_calendar('XNYS', start='1990-01-02')
ft = o[o.first_tradable.notna()][['index', 'ticker', 'cik', 'event_time', 'effective_date', 'first_tradable']].copy()
ft['visible_at'] = pd.to_datetime([_cal.session_close(pd.Timestamp(x)) for x in ft.first_tradable], utc=True).astype('datetime64[us, UTC]')
assert (ft.visible_at.dt.tz_convert('America/New_York').dt.date == ft.first_tradable).all() and not ft.duplicated(['index', 'ticker', 'effective_date']).any()
fo = R + 'sp500_first_tradable_v1.parquet'; ft.to_parquet(fo + '.part', index=False); os.replace(fo + '.part', fo)
print('sp500_first_tradable_v1 rows', len(ft), 'after the effective session', int((pd.to_datetime(ft.first_tradable) > pd.to_datetime(ft.event_time)).sum()))
o = o.drop(columns=['first_tradable'])
dup = o.duplicated(['index', 'ticker', 'event_time'], keep=False)
out = R + 'sp500_membership_pit_v1.parquet'; o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
last_ids = None
# checks: forward replay to the anchor must reproduce it; SPY holdings cross-check
o['id'] = [ID(t, d) for t, d in zip(o.ticker, o.event_time)]
def asof(d):
    s = set(o[o.basis == 'seed'].id)
    for _, r in o[(o.basis != 'seed') & (pd.to_datetime(o.event_time) <= d)].iterrows():
        (s.add if r.member == 1.0 else s.discard)(r.id)
    return s
fa = asof(a0); print('anchor', a0.date(), len(anchor), 'forward-replay diff', len(fa ^ anchor))
h = pd.read_parquet(R + 'spy_ivv_holdings_history.parquet'); h = h[h.composite_ticker == 'SPY']; h['t'] = h.constituent_ticker.map(norm); h = h[h.t.notna()]
h['id'] = [ID(t, d) for t, d in zip(h.t, h.effective_date)]
mm = []
for d, g in h.groupby('effective_date'):
    hs = set(g.id)
    if len(hs) < 400: continue
    s = asof(pd.Timestamp(d)); mm.append((d, len(hs), len(s), len(s - hs), len(hs - s)))
m = pd.DataFrame(mm, columns=['date', 'spy', 'ours', 'ours_not_spy', 'spy_not_ours']); m['rate'] = (m.ours_not_spy + m.spy_not_ours) / m.spy
print('spy snapshots', len(m), 'mean mismatch', round(m.rate.mean() * 100, 2), '% median', round(m.rate.median() * 100, 2), '% max', round(m.rate.max() * 100, 2), '%')
print(m.sort_values('date').iloc[[0, len(m) // 2, -1]].to_string())
d = h.effective_date.max(); s1 = asof(pd.Timestamp(d)); hs = set(h[h.effective_date == d].id)
print('latest ours-spy', sorted(ticker_on(i, d) for i in s1 - hs)); print('latest spy-ours', sorted(ticker_on(i, d) for i in hs - s1))
print('sp500 rows', len(o), 'seed', len(seed), 'changes', int((o.basis != 'seed').sum()), 'announcement-matched', int((o.basis == 'announcement').sum()), 'same-day dup keys', int(dup.sum()))
print('carried under the ticker in force', carried)
print('renames applied to members', ren_rows, 'change rows resolved through a rename alias', len(alias_hits))
for a in sorted(set((str(pd.Timestamp(d).date()), x, y) for d, x, y in alias_hits)): print('  alias', *a)
raw = pd.concat([ch.added_symbol, ch.removed_symbol, cs.symbol]).dropna().astype(str)
nz = sorted({(r, norm(r)) for r in raw if norm(r) != r.strip().upper().replace('-', '.')})
print('normalised tickers (parse junk / separator):', nz)
DATES = ['2004-01-02', '2008-10-01', '2012-06-01', '2016-03-01', '2020-06-01', '2024-01-02', '2026-12-04']
import pyarrow.dataset as pds
dates = sorted(set(DATES) | {str(pd.Timestamp(x).date()) for x in m.date})
da = pds.dataset(R + 'stock_day_aggs_adj.parquet').to_table(columns=['date', 'ticker'], filter=pds.field('date').isin(dates)).to_pandas()
DA = {d: set(g.ticker) for d, g in da.groupby('date')}
miss = {}
for d in dates:
    if d not in DA: continue
    for t in asof(pd.Timestamp(d)) - DA[d]: miss.setdefault(t, []).append(d)
for d in DATES: print('members', d, len(asof(pd.Timestamp(d))), 'no day-aggs bar' if d not in DA else f'without a day-aggs bar: {len(asof(pd.Timestamp(d)) - DA[d])}')
print('members with no day-aggs bar on a checked date:', {t: (len(v), v[0], v[-1]) for t, v in sorted(miss.items())})
m.to_csv(os.environ.get('SPY_DIFF', '/dev/null'), sep='\t', index=False)
