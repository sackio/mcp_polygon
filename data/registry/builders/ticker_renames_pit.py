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
import os, sys, json, pandas as pd, numpy as np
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
def cik_pairs(act, have, norm):
    """act: ACTIVE month-end rows (snap, ticker, cik) of cik_ticker_monthend_pit_v1. Per (cik, ticker): first and last ACTIVE snap.
    Within a cik, consecutive tickers a -> b with 0 < b.first - a.last <= 62 d (strict: coexisting tickers are no rename) and a not
    already renamed by FIGI -> (old, new, effective = b.first, 'cik', None, cik). Inactive rows never count (12-22 quantum-data 67a37679:
    a delisted ticker keeps inactive rows to today, so cik_ticker_map.last_snapshot hid HEB>AIM, PIP>ALT, UMRX>COGT, GALE>SLS)."""
    a = act.assign(t=act.ticker.map(norm), snap=pd.to_datetime(act.snap))
    cm = a.groupby(['cik', 't']).snap.agg(f='min', l='max').reset_index(); s0 = a.snap.min()
    rows = []
    for c, g in cm.sort_values('f').groupby('cik'):
        g = g.reset_index(drop=True)
        for i in range(len(g) - 1):
            x, y = g.iloc[i], g.iloc[i + 1]
            # strict x.l < y.f (quantum-reviewer 8d2e1e5: coexisting tickers are no rename), except a handover month: x's LAST active
            # snap is y's FIRST (both listed active at that one month-end, x never again: CLI>VRE 2021-12, CCE>CCEP 2018-11), never
            # at the vendor's first snap s0 where every ticker starts
            gap = y.f - x.l
            if x.t != y.t and x.t not in have and (pd.Timedelta(0) < gap or (gap == pd.Timedelta(0) and x.l > s0)) and gap <= pd.Timedelta(days=62):
                rows.append((x.t, y.t, y.f, 'cik', None, c))
                if gap == pd.Timedelta(0): HANDOVER.add((x.t, y.t, y.f.date()))
    return rows
HANDOVER = set()   # (old, new, effective) cik pairs linked by a handover month: kept only with equal FIGIs (keep_cik)
def keep_cik(cik, both, eq, still, ho):
    """quantum-reviewer b9542f1: a cik row survives if both FIGIs are known and equal, or a FIGI is missing and the old ticker is listed
    active nowhere within 62 d after. 57c6903 (12-22): a handover-month row needs equal FIGIs, never the missing-FIGI branch
    (GL>GL.PRAC 2004-03-31: common -> preferred, GL gone only at the next snap)."""
    return ~cik | (both & eq) | (~both & ~still & ~ho)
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
    B = lambda *v: pd.Series(list(v))   # GL>GL.PRAC shape: handover, no FIGI -> not emitted; handover with equal FIGIs -> kept
    k = keep_cik(B(True, True), B(False, True), B(False, True), B(False, False), B(True, True))
    assert k.tolist() == [False, True], k
    D_ = lambda x: pd.Timestamp(x).date()   # append-only: a flipped SPAC pair and an old cik row are not added; a new figi row is
    mk = lambda r: pd.DataFrame(r, columns=['old_ticker', 'new_ticker', 'effective_date', 'source']).assign(known_at=k_, composite_figi=None, cik=None, known_basis='x')
    k_ = pd.Timestamp('2026-12-01', tz='America/New_York')
    lv = mk([('AW', 'NW', D_('2026-11-30'), 'cik'), ('Q', 'QQ', D_('2026-12-01'), 'figi')])
    ap = append_only(lv, mk([('A', 'NW', D_('2026-11-30'), 'cik'), ('Z', 'ZZ', D_('2020-01-31'), 'cik'), ('C', 'CC', D_('2026-11-30'), 'cik'), ('F', 'FF', D_('2026-12-20'), 'figi')]))
    assert list(ap.old_ticker) == ['AW', 'C', 'Q', 'F'], ap
    print('self-test PASS'); sys.exit(0)
R = os.environ.get('RN_R') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
TE = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith('--') else '/mnt/server4_store/zquantum/qf-data/refdata/rest_pit/ticker_events.parquet'
ET = 'America/New_York'; norm = lambda s: str(s).strip().upper().replace('-', '.')
e = pd.read_parquet(TE, columns=['row_json']); j = pd.json_normalize(e.row_json.map(json.loads))
j = j[(j.type == 'ticker_change') & j.composite_figi.notna() & j.ticker.notna()].copy()
j['t'] = j.ticker.map(norm); j['d'] = pd.to_datetime(j.date)
rows = []
for f, g in j.sort_values('d').groupby('composite_figi'):
    g = g.drop_duplicates('t', keep='first')
    for a, b in zip(g.itertuples(), list(g.itertuples())[1:]):
        if a.t != b.t: rows.append((a.t, b.t, b.d, 'figi', f, None))
have = {r[0] for r in rows}
_p = pd.read_parquet(R + 'cik_ticker_monthend_pit_v1.parquet', columns=['snap', 'ticker', 'cik', 'composite_figi', 'active'])
_pa = _p[_p.active.fillna(False)].drop(columns='active').assign(snap=lambda d: pd.to_datetime(d.snap))   # ACTIVE rows only (67a37679)
_p = _pa[_pa.cik.notna()]
rows += cik_pairs(_p, have, norm)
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
o = o[keep_cik(_c, _both, _fo == _fn, _st, _ho)].reset_index(drop=True)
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
assert not o.duplicated(['old_ticker', 'new_ticker', 'effective_date']).any()
if not os.environ.get('OUT') or os.environ.get('LIVE_FILE'):   # the daily run (qd-rest-pit 07:40 ET) never rewrites a stored row
    o = append_only(pd.read_parquet(os.environ.get('LIVE_FILE') or R + 'ticker_renames_pit_v1.parquet'), o)
out = os.environ.get('OUT') or R + 'ticker_renames_pit_v1.parquet'; o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('renames', len(o), o.source.value_counts().to_dict(), o.effective_date.min(), o.effective_date.max())
