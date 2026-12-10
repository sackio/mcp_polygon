#!/usr/bin/env python3
"""options_expiry_calendar_v1: every US listed-option expiry date, as DATA, with its type (quantum-navigator ASSIGN 12-10 a6517b1a
item 2, memo 8adf009b: world facts come from stores; qf-library's third-Friday rule (options/chain.rs third_friday, signal/calendar.rs
opex_dates) is replaced by this store; plan:P20). One row per (expiry, version), market-wide, append-only.
  expiry            the expiration date written in the OPRA contract ticker (O:<root><YYMMDD><C|P><strike>)
  last_trade_date   = expiry, except a SATURDAY expiry (pre-2015 standard monthlies carried the Saturday after the third Friday) ->
                    the session before it
  expiry_type       classified on last_trade_date against the session calendar AS VISIBLE AT known_at (us_equity_rth_sessions_v2
                    versions, newest row per date with known_at <= t):
                      monthly  the month's third Friday, or the last session before it in that week when the Friday is not a session
                      eoq      the last session of Mar/Jun/Sep/Dec that is not the monthly (quarterly end-of-quarter listings)
                      weekly   the last session of its ISO week, not monthly/eoq
                      daily    any other session (Mon-Thu short-dated listings)
                      not_a_session  the date is not a session in that calendar (e.g. an expiry listed before an unscheduled closure
                               is re-versioned to this at the closure notice: 2025-01-09 at 2024-12-30, never before)
                      NULL     last_trade_date beyond the calendar table (2028-12-29); typed when the table covers it
  triple_witching   monthly in Mar/Jun/Sep/Dec;  weekday  0=Mon..6=Sun of `expiry`
  first_seen        first trading day any contract with this expiry printed in the OPRA day aggregates (late, never early: a
                    contract is listed before it first trades);  n_roots_first_seen  roots carrying it that day (information)
  known_at          a version's time: max(first_seen 16:15 America/New_York, the calendar version that set its type)
Two stages. SCAN: OPRA day_aggs_v1 flatfiles (OPRA_DAY_ROOT: server7 mirror /mnt/s7disk/n2/massive/zpolygon/us_options_opra/day_aggs_v1,
same bytes as server5 /mnt/store/zpolygon/...), ticker column only, incremental via <first_seen file>.scan.json; the first-seen table
(options_expiry_first_seen_v1.parquet: expiry, first_seen, n_roots) only ever gains expiries. CLASSIFY: a pure function of that table
and the calendar's version history. Parse noise never sets first_seen: a sighting of an expiry before its trade day or more than MAX_YEARS after it is skipped at scan
time (2099-*, 2026-06-19 'seen' in 2014 and 2026-02-21/03-20 'seen' in 2016, were vendor/parse artifacts that would otherwise date a real expiry 12 years early).
APPEND-ONLY: the existing output must be an exact subset of the new derivation, else REFUSED.
Usage: options_expiry_calendar_v1.py [--through YYYY-MM-DD] [--no-scan]   (last line 'expiry_calendar')."""
import os, sys, json, glob, argparse, pandas as pd, pyarrow.parquet as pq, pyarrow.compute as pc
ap = argparse.ArgumentParser(); ap.add_argument('--through'); ap.add_argument('--no-scan', action='store_true'); a = ap.parse_args()
RD = os.environ.get('EXPIRY_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
SRC = os.environ.get('OPRA_DAY_ROOT') or '/mnt/s7disk/n2/massive/zpolygon/us_options_opra/day_aggs_v1'
CAL = os.environ.get('SESSIONS_V2') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_equity_rth_sessions_v2.parquet'
OUT = os.path.join(RD, 'options_expiry_calendar_v1.parquet')
RAW = os.path.join(RD, 'options_expiry_first_seen_v1.parquet'); SCAN = RAW + '.scan.json'
ET = 'America/New_York'; MAX_YEARS = 7   # longest real listing seen: SPX 2031-12-19 first printed 2025-12-22 (~6y); 2026-02-21/03-20 'seen' 2016 were noise
COLS = ['expiry', 'last_trade_date', 'expiry_type', 'triple_witching', 'weekday', 'first_seen', 'n_roots_first_seen', 'known_at']
V = ['last_trade_date', 'expiry_type', 'triple_witching']
TICK = r'^O:(?P<r>[A-Z0-9]+?)(?P<e>\d{6})(?P<cp>[CP])\d{8}$'

# ---------------- SCAN
raw = pd.read_parquet(RAW) if os.path.exists(RAW) else pd.DataFrame({'expiry': pd.Series(dtype=str), 'first_seen': pd.Series(dtype=str), 'n_roots': pd.Series(dtype='int64')})
scan = json.load(open(SCAN)) if os.path.exists(SCAN) else {'through': None}
if not a.no_scan:
    files = sorted(glob.glob(os.path.join(SRC, '[12][0-9][0-9][0-9]', '[01][0-9]', '????-??-??.parquet')))
    if not files: sys.exit(f'REFUSED: no day files under {SRC}')
    days = [(os.path.basename(f)[:10], f) for f in files]
    days = [(d, f) for d, f in days if (scan['through'] is None or d > scan['through']) and (a.through is None or d <= a.through)]
    seen = set(raw.expiry); add = []
    for d, f in days:
        m = pc.extract_regex(pq.read_table(f, columns=['ticker']).column('ticker'), TICK); ok = pc.is_valid(m); mf = pc.filter(m, ok)
        df = pd.DataFrame({'e': pc.struct_field(mf, 'e').to_numpy(zero_copy_only=False), 'r': pc.struct_field(mf, 'r').to_numpy(zero_copy_only=False)}).drop_duplicates()
        for e, n in df.groupby('e').r.nunique().items():
            x = '20' + e[:2] + '-' + e[2:4] + '-' + e[4:6]
            try: xd = pd.Timestamp(x)
            except ValueError: continue
            if xd < pd.Timestamp(d) or xd > pd.Timestamp(d) + pd.DateOffset(years=MAX_YEARS): continue   # parse noise never sets first_seen
            if x not in seen: seen.add(x); add.append(dict(expiry=x, first_seen=d, n_roots=int(n)))
    if add:
        raw = pd.concat([raw, pd.DataFrame(add)], ignore_index=True).sort_values('expiry').reset_index(drop=True)
        raw.to_parquet(RAW + '.part', index=False); os.replace(RAW + '.part', RAW)
    if days:
        json.dump({'through': days[-1][0], 'src': SRC}, open(SCAN + '.part', 'w')); os.replace(SCAN + '.part', SCAN)
    print('scan: days', len(days), 'new expiries', len(add), 'through', days[-1][0] if days else scan['through'], flush=True)

# ---------------- CLASSIFY (as-of the calendar)
ex = pd.to_datetime(raw.expiry, errors='coerce'); fs = pd.to_datetime(raw.first_seen)
bad = ex.isna() | (ex < fs) | (ex > fs + pd.DateOffset(years=MAX_YEARS))
print('noise dropped', int(bad.sum()), raw[bad].expiry.tolist()[:12])
r = raw[~bad].copy(); r['x'] = ex[~bad]
r['ltd'] = [x - pd.Timedelta(days=1) if x.weekday() == 5 else x for x in r.x]   # Saturday expiry -> Friday (then calendar-adjusted below)
r['k0'] = pd.to_datetime(r.first_seen + ' 16:15').dt.tz_localize(ET).dt.tz_convert('UTC')
cal = pd.read_parquet(CAL, columns=['date', 'session_type', 'known_at']); cal['known_at'] = pd.to_datetime(cal.known_at, utc=True)
CT = sorted(cal.known_at.unique())


def sessions_at(T):
    v = cal[cal.known_at <= T].sort_values('known_at').groupby('date').last()
    s = pd.DatetimeIndex(pd.to_datetime(v.index[v.session_type.isin(['FULL', 'HALF_DAY'])])).sort_values()
    return s, pd.Timestamp(v.index.min()), pd.Timestamp(v.index.max())


def classify(ltd, sess, lo, hi, sset):
    if ltd < lo or ltd > hi: return None, ltd
    if ltd.weekday() == 4 and ltd not in sset:   # Saturday-origin or Friday listing on a holiday Friday: the session before it that week
        i = sess.searchsorted(ltd); p = sess[i - 1] if i > 0 else None
        if p is not None and p.isocalendar()[1] == ltd.isocalendar()[1]: ltd = p
    if ltd not in sset: return 'not_a_session', ltd
    y, mo = ltd.year, ltd.month
    f1 = pd.Timestamp(y, mo, 1); tf = f1 + pd.Timedelta(days=(4 - f1.weekday()) % 7 + 14)
    if tf in sset: monthly = tf
    else:
        i = sess.searchsorted(tf); monthly = sess[i - 1] if i > 0 and sess[i - 1].isocalendar()[1] == tf.isocalendar()[1] else None
    if ltd == monthly: return 'monthly', ltd
    if mo in (3, 6, 9, 12) and ltd == sess[(sess.year == y) & (sess.month == mo)].max(): return 'eoq', ltd
    iso = ltd.isocalendar(); wk = sess[(sess.isocalendar().year.values == iso[0]) & (sess.isocalendar().week.values == iso[1])]
    return ('weekly' if ltd == wk.max() else 'daily'), ltd


views = {T: sessions_at(T) for T in CT}
rows = []
for e in r.itertuples(index=False):
    prev = None
    starts = [max([T for T in CT if T <= e.k0], default=CT[0])] + [T for T in CT if T > e.k0]
    for T in starts:
        sess, lo, hi = views[T]; typ, ltd = classify(e.ltd, sess, lo, hi, set(sess))
        val = (ltd.strftime('%Y-%m-%d'), typ, None if typ is None else bool(typ == 'monthly' and ltd.month in (3, 6, 9, 12)))
        if val != prev:
            rows.append(dict(expiry=e.expiry, last_trade_date=val[0], expiry_type=val[1], triple_witching=val[2], weekday=int(e.x.weekday()),
                             first_seen=e.first_seen, n_roots_first_seen=int(e.n_roots), known_at=max(e.k0, T))); prev = val
new = pd.DataFrame(rows, columns=COLS)
new['known_at'] = pd.to_datetime(new.known_at, utc=True).astype('datetime64[us, UTC]'); new['triple_witching'] = new.triple_witching.astype('boolean')
new = new.sort_values(['expiry', 'known_at']).reset_index(drop=True)
assert not new.duplicated(['expiry', 'known_at']).any()
if os.path.exists(OUT):
    old = pd.read_parquet(OUT)[COLS]; k = ['expiry', 'known_at']
    m = old.merge(new, on=k, how='left', suffixes=('_o', ''), indicator=True)
    if (m._merge != 'both').any(): sys.exit(f'REFUSED: {int((m._merge != "both").sum())} stored rows not in the new derivation')
    for c in [c for c in COLS if c not in k]:
        p, q = m[c + '_o'].astype('object'), m[c].astype('object'); d = ~((p == q) | (p.isna() & q.isna()))
        if d.any(): sys.exit(f'REFUSED: column {c} differs on {int(d.sum())} stored rows')
    add = new.merge(old[k], on=k, how='left', indicator=True); add = add[add._merge == 'left_only'][COLS]
    new = pd.concat([old, add], ignore_index=True).sort_values(['expiry', 'known_at']).reset_index(drop=True); print('append-only: kept', len(old), 'added', len(add))
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
lat = new.groupby('expiry').last()
print('expiry_calendar rows', len(new), 'expiries', len(lat), lat.expiry_type.value_counts(dropna=False).to_dict(), 'range', lat.index.min(), lat.index.max())
