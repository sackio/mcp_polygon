#!/usr/bin/env python3
"""sp500_membership_pit_v1: point-in-time S&P 500 membership as events (thread-quantum-navigator-8 50598229/e8978ef5, plan:P20).
Rows: index, ticker, effective_date (key, 'YYYY-MM-DD'), event_time (same date, stamp), visible_at (UTC), member (1.0 in / 0.0 out), basis, name, reason.
 - Anchor: the earliest sp500 snapshot in sp_index_constituents (Wikipedia, asof_date 2026-10-14..).
 - Seed: membership on SEED_DATE reconstructed BACKWARD from the anchor by undoing every sp500 change in sp_index_changes dated
   after SEED_DATE (removed -> back in, added -> out). Seed rows: event_time = SEED_DATE, visible_at = SEED_DATE 00:00 ET, basis seed.
 - Changes after SEED_DATE: one row per added (1.0) / removed (0.0) symbol at its effective date. visible_at = max(S&P DJI press
   release time (sp_dji_index_announcements) when one matches, effective date 00:00 ET) (main ruling 02:23Z via navigator-8
   e74e62a7): a change is never visible before its effective date; basis 'announcement' only where the release came later. Changes after the anchor come from the dated change log too.
Identity is the ticker as of the event; a rename between events (FB->META) is NOT folded, so a renamed member can appear
twice (old ticker never removed) until a PIT rename map is applied (SPY cross-check below measures it). cik = CIK as of the event; ticker is the symbol as of the event (seed: as of SEED_DATE). Join cik_ticker_monthend_pit_v1
for the ticker at any other date. '.' and '-' normalised to '.'. Usage: sp500_membership_pit.py  (last line 'sp500')."""
import os, sys, pandas as pd, numpy as np
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
SEED_DATE = pd.Timestamp('2003-10-01'); ET = 'America/New_York'   # cik_ticker_map snapshots start 2003-09-30, so seed tickers resolve
norm = lambda s: None if s is None or (isinstance(s, float) and np.isnan(s)) or str(s).strip() in ('', 'nan', 'None') else str(s).strip().upper().replace('-', '.')
cm = pd.read_parquet(R + 'cik_ticker_map.parquet', columns=['cik', 'ticker', 'first_snapshot', 'last_snapshot'])
cm['t'] = cm.ticker.map(norm); cm['f'] = pd.to_datetime(cm.first_snapshot); cm['l'] = pd.to_datetime(cm.last_snapshot)
CM = {t: g for t, g in cm.groupby('t')}
def cik_of(sym, d):
    g = CM.get(sym)
    if g is None: return None
    d = pd.Timestamp(d); cov = g[(g.f <= d + pd.Timedelta(days=31)) & (g.l >= d - pd.Timedelta(days=31))]
    g = cov if len(cov) else g.assign(dist=np.minimum((g.f - d).abs(), (g.l - d).abs())).sort_values('dist')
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
mem = set(anchor)
for _, r in ch[(ch.date > SEED_DATE) & (ch.date <= a0)].sort_values('date', ascending=False).iterrows():   # undo, newest first
    if r['add']: mem.discard(ID(r['add'], r.date))
    if r['rem']: mem.add(ID(r['rem'], r.date))
seed = sorted(mem)
an = pd.read_parquet(R + 'sp_dji_index_announcements.parquet')
an = an[an['index'].astype(str).str.contains(r'S&P 500|SP500|S&P500', case=False, regex=True) & an.ticker.notna()].copy()
an['t'] = an.ticker.map(norm); an['act'] = an.action.astype(str).str.lower().str[:3]; an['eff'] = pd.to_datetime(an.effectiveDate, errors='coerce').dt.normalize()
rows = [('sp500', ticker_on(i, SEED_DATE), cik_of(i, a0), SEED_DATE, pd.Timestamp(SEED_DATE).tz_localize(ET).tz_convert('UTC'), 1.0, 'seed', None, 'reconstructed backward from the 2026-10-14 snapshot') for i in seed]
nm = 0
for _, r in ch[ch.date > SEED_DATE].iterrows():
    for sym, m, act, nmcol in ((r['add'], 1.0, 'add', 'added_name'), (r['rem'], 0.0, 'del', 'removed_name')):
        if not sym: continue
        c = an[(an.t == sym) & (an.act == act) & (an.announcedAt.dt.tz_convert(ET).dt.tz_localize(None).dt.normalize() <= r.date) & (an.announcedAt.dt.tz_convert(ET).dt.tz_localize(None) >= r.date - pd.Timedelta(days=45))]
        eff = pd.Timestamp(r.date).tz_localize(ET).tz_convert('UTC')   # main 02:23Z: visible at max(S&P DJI release, effective 00:00 ET)
        if len(c) and c.announcedAt.min() > eff: v, b = c.announcedAt.min(), 'announcement'; nm += 1
        else: v, b = eff, 'effective'
        rows.append(('sp500', sym, cik_of(sym, r.date), r.date, v, m, b, r[nmcol], r.reason))
o = pd.DataFrame(rows, columns=['index', 'ticker', 'cik', 'event_time', 'visible_at', 'member', 'basis', 'name', 'reason'])
o['event_time'] = pd.to_datetime(o.event_time).dt.date; o['effective_date'] = pd.to_datetime(o.event_time).dt.strftime('%Y-%m-%d');   # key column (navigator-8 0278c60f: the key must not hold the event_time stamp) o['visible_at'] = pd.to_datetime(o.visible_at, utc=True).astype('datetime64[us, UTC]')
o = o.drop_duplicates(['index', 'ticker', 'event_time', 'member']).sort_values(['event_time', 'ticker', 'member']).reset_index(drop=True)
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
