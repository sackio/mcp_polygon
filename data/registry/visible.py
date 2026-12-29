#!/usr/bin/env python3
"""visible: THE as-of visibility rule for every registered dataset. One copy; live readers and the replay
historical-gate both call it (Ben, Slack #quantum-navigator 2026-11-18 10:23, relayed by quantum-navigator / B4).

RULE: a row is visible at sim time t only when  t >= visible_at = max(first_available, close of the row's cadence period).
  - daily data is visible from the next day (00:00 America/New_York), hourly from the next hour, etc.
  - nothing from a period still open at t is ever visible; live applies the same rule as replay.

Registry fields (meta.json / external.json -> catalog.json), all read here and nowhere else:
  avail_col      per-row first-available time (or a list: first non-null wins) (the row was knowable then). Rebuilt *_pit_v1 sets use `available_utc`.
  avail_unit     'ns'|'us'|'ms'|'s' when avail_col is an epoch integer (never guessed).
  asof_cadence   minute | hourly | daily | weekly | monthly | quarterly | static   (the period a row belongs to)
  period_col     column naming the period a row belongs to (e.g. a bar's `date`), or [date_col, time_col] (naive ET);
                 default: the avail_col value itself.
  asof_basis     'period' ONLY for data that is final at its period close (vendor bars): then no avail_col is needed.
                 'git-commit' for files versioned in git (versioning: repo, path): a replay reads the last commit <= t.
  asof_basis     'file' for dated-file families: file_rule {"at": "HH:MM", "bdays": N, "or_mtime": bool} -> visible_file().
  release        {"bdays": N, "at": "HH:MM[:SS]"[, "calendar": "XNYS"]}: publication lag floor = the row's period date + N business
                 days (with calendar: N NYSE sessions, holidays and unscheduled closures skipped) at that ET wall time.
  pit_twin       name of the rebuilt as-of twin. rule() and load(asof=) on the source resolve to the twin ONLY when the
                 twin's entry has drop_in=true; otherwise as-of reads of the source raise NoRule (readers repoint explicitly).
  avail_fallback {"col": c, "from": ISO, "match": {"col": c2, "regex": re}}: where every avail_col is null, use column c,
                 but only on rows with c >= from (naive = ET) and c2 matching re; other rows stay null = hidden.
                 (kalshi/book 15M REST-poll rows, quantum-reviewer 11-22 15:26 ET, probe r15_book_clock @ 94b40f6.)
                 "offset_s": N adds N seconds to the fallback value only (benzinga_*_vintages_v1 12-09: landed_at null on
                 captures before 12-06 -> captured_at + 900 s, the builder's own fill; quantum-reviewer stage-bsf). visible_sql() refuses it.
  period_fallback {"col": c, "at": "HH:MM[:SS]", "basis": label}: where period_col is null, the row is visible at column c's date
                 at that ET wall time instead (no period close, no release on those rows). Dividends (quantum-reviewer@767f11d 12-06):
                 undeclared rows visible at ex_dividend_date 00:00 ET, avail_basis modelled_ex. visible_sql() refuses it.
  avail_offset_s seconds added to avail_col (the writer stamps before the row is readable); avail_floor {"col", "values": {v: iso}} or {"releases": [...]}
                 per-value floor for an in-place rewrite. Both also apply to field_avail columns; visible_sql() refuses them.
  field_avail    {"<column regex>": "<avail col>"}: per-field availability (official open vs close fields, fx 09:25 vs 16:00 marks).
                 avail_col must be the EARLIEST group's column; visible() nulls each later group's fields until its own time.
  latest_per     [key cols]: rows are versions; visible() keeps the newest visible row per key (as of t).
  unsafe_fields  {"fields": [cols], "before": ISO, "col": optional date column, "known_from": optional ISO, "release": optional {bdays, at[, calendar]} (needs col), "note": ...}: columns that carry look-ahead on rows (whose col < before when col is set, else) first available
                 before `before` (9999-12-31 = every row). visible() nulls them on those rows (enforced 2026-11-18), except at t >= known_from
                 (when the served values were first on disk; a rewrite of those fields must move known_from forward), and on a row
                 whose col date D is flagged, from the release instant (N-th session after D at HH:MM ET; quantum-reviewer f7776d4).
  long_format    {"field": col, "value": col}: one row per (key, field) with its own avail_col; visible() filters rows
                 then pivots back to wide (index = every other column except avail_col). visible(..., pivot=False) keeps long.
Naive timestamps and bare dates are America/New_York. Missing cadence, or no availability and no asof_basis=period,
RAISES: a read without a rule must fail loudly, never fall back to the live file.

  from visible import visible_at, visible, rule
  df = visible('sec_fsds_pit', df, '2015-01-02 09:30')         # rows a replay at that time may see
  va = visible_at('stock_day_aggs_unadj', df)                   # per-row pd.Series of UTC timestamps
  python3 visible.py <dataset> <iso time>                       # prints the rule and the ceiling for that time
"""
import json, os, re, sys
import numpy as np
import pandas as pd

REG = os.path.dirname(os.path.abspath(__file__))
ET = 'America/New_York'
CADENCES = ('minute', 'hourly', 'daily', 'weekly', 'monthly', 'quarterly', 'static')
_CAT = {}


class NoRule(ValueError):
    """The dataset has no machine-readable as-of rule: the read is not allowed."""


def rule(name):
    e = _entry(name)
    if e.get('pit_twin'):  # an as-of twin (<name>_pit_v1, quantum-data) carries the rule
        return rule(twin(name))
    r = {k: e.get(k) for k in ('avail_col', 'avail_unit', 'asof_cadence', 'period_col', 'asof_basis', 'release', 'long_format', 'latest_per', 'field_avail', 'avail_fallback', 'avail_offset_s', 'avail_floor', 'period_fallback')}
    r['avail_absent'] = e.get('avail_absent')   # catalog-only (not exported to the registry): see visible_at
    r['capture_floor'] = e.get('capture_floor')   # catalog-only {"col": c, "from": ISO}: a row captured at or after `from` is never visible before c (the door's stamping.captured_col rule)
    r['capture_lag_s'] = e.get('capture_lag_s')   # catalog-only: build_versions floors a snapshot row at capture_at + this (quantum-reviewer 6bd74db rule 6)
    if e.get('unsafe'):
        raise NoRule(f'{name}: marked REPLAY-UNSAFE in the registry: {e.get("pit_note", "")[:200]}')
    if r['asof_cadence'] not in CADENCES:
        raise NoRule(f'{name}: no asof_cadence in the registry (got {r["asof_cadence"]!r}); read refused')
    if r['asof_basis'] == 'file':
        raise NoRule(f'{name}: file-level rule (file_rule): call visible_file(dataset, path) per file, not rows')
    if r['asof_basis'] == 'git-commit':
        raise NoRule(f'{name}: git-versioned (versioning.repo/path): read the last commit with committer date <= t, not rows')
    if not r['avail_col'] and r['asof_basis'] != 'period':
        raise NoRule(f'{name}: no avail_col and not asof_basis=period; read refused')
    return r


def _utc(s, unit=None):
    s = pd.Series(s)
    if pd.api.types.is_integer_dtype(s) or pd.api.types.is_float_dtype(s):
        if not unit: raise NoRule('epoch-integer availability column with no avail_unit')
        return pd.to_datetime(s, unit=unit, utc=True)
    if not pd.api.types.is_datetime64_any_dtype(s): s = pd.to_datetime(s, errors='coerce')
    return (s.dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward') if s.dt.tz is None else s).dt.tz_convert('UTC')


def _lag(a, df, r):
    """avail_offset_s: the writer stamps before the row is readable (measured write lag) -> a + offset. avail_floor
    {"col", "values": {value: iso}}: rows whose col equals a key are not visible before that instant (an in-place rewrite
    with no stamp change). quantum-reviewer 11-27 (regime_atlas_codes_fwdlog_v1)."""
    if r.get('avail_offset_s'):
        a = a + pd.Timedelta(seconds=float(r['avail_offset_s']))
    fl = r.get('avail_floor')
    if fl and fl.get('col') in df.columns:
        k = df[fl['col']].astype(str).str[:10]
        for val, ts in (fl.get('values') or {}).items():
            m = (k == str(val)[:10]).values
            if m.any():
                f = pd.Timestamp(ts); f = f.tz_localize('UTC') if f.tz is None else f.tz_convert('UTC')
                a = a.where(~m, a.where(a > f, f))
    # releases (quantum-navigator 179209fb 12-27): history published on one day (CFTC COT). Rows of from (if given) <= period_col < before, limited to
    # col in / not in the listed values, are not visible before `at`. A column it needs that is absent or null refuses, never guesses.
    day, val = {}, {}   # one parse per column: a calendar has a release per date
    for x in (fl or {}).get('releases') or ():
        p, c = x['period_col'], x.get('col')
        for q in (p, c):
            if q and q not in df.columns: raise NoRule(f'avail_floor.releases needs column {q}')
            if q and q not in day and q not in val and df[q].isna().any(): raise NoRule(f'avail_floor.releases: null in {q}')
        if p not in day:
            d = df[p]
            d = pd.Series(d.dt.strftime('%Y-%m-%d') if pd.api.types.is_datetime64_any_dtype(d) else d.astype(str).str[:10], index=df.index)
            if not d.str.fullmatch(r'\d{4}-\d\d-\d\d').all(): raise NoRule(f'avail_floor.releases: {p} is not an ISO date')
            day[p] = pd.to_datetime(d).to_numpy('datetime64[D]')
        m = (day[p] < pd.Timestamp(x['before']).to_datetime64()) & (day[p] >= pd.Timestamp(x.get('from', '1678-01-01')).to_datetime64())
        if c:
            if c not in val: val[c] = df[c].astype(str)
            m &= (val[c].isin(x['in']) if 'in' in x else ~val[c].isin(x['not_in'])).to_numpy()
        f = pd.Timestamp(x['at']); f = f.tz_localize('UTC') if f.tz is None else f.tz_convert('UTC')
        a = a.where(~m, a.where(a > f, f))
    return a


def period_close(ts_utc, cadence):
    """Close of the cadence period containing each timestamp (UTC in, UTC out). Periods are ET calendar periods."""
    if cadence == 'static': return ts_utc
    # ET is a whole number of hours from UTC, so a minute or hour closes at the same instant in both. Not via the wall clock: 01:00-01:59 ET
    # happens twice on the fall-back day, and those rows got no visible time (quantum-data 12-26: 95 crypto_perp_funding_history_v2 rows)
    if cadence in ('minute', 'hourly'):
        x = ts_utc.dt.tz_convert('UTC')
        return x.dt.floor('min') + pd.Timedelta(minutes=1) if cadence == 'minute' else x.dt.floor('h') + pd.Timedelta(hours=1)
    x = ts_utc.dt.tz_convert(ET).dt.tz_localize(None)   # wall clock ET
    if cadence == 'daily': c = x.dt.normalize() + pd.Timedelta(days=1)
    elif cadence == 'weekly': c = x.dt.normalize() - pd.to_timedelta(x.dt.weekday, unit='D') + pd.Timedelta(days=7)  # Mon-Sun weeks
    elif cadence == 'monthly': c = x.dt.to_period('M').dt.start_time + pd.offsets.MonthBegin(1)
    elif cadence == 'quarterly': c = x.dt.to_period('Q').dt.start_time + pd.offsets.QuarterBegin(1, startingMonth=1)
    else: raise NoRule(f'unknown cadence {cadence!r}')
    return c.dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')


def _at(rel):
    """release.at as a Timedelta: HH:MM or HH:MM:SS (quantum-navigator 11-29: 14:55:59)."""
    x = [int(v) for v in str(rel.get('at', '00:00')).split(':')]
    return pd.Timedelta(hours=x[0], minutes=x[1], seconds=x[2] if len(x) > 2 else 0)


_XNYS = {}


def closures(cal='XNYS'):
    """Weekday market closures of `cal` from xnys_closures.txt (holidays + unscheduled; generated from exchange_calendars,
    committed so no pod needs the library). Only XNYS is known; anything else raises NoRule rather than guess sessions."""
    if cal != 'XNYS': raise NoRule(f'release.calendar {cal!r}: only XNYS is known')
    if 'd' not in _XNYS:
        with open(os.path.join(REG, 'xnys_closures.txt')) as f:
            _XNYS['d'] = sorted(l.strip() for l in f if l.strip() and not l.startswith('#'))
        _XNYS['first'], _XNYS['last'] = _XNYS['d'][0][:4], _XNYS['d'][-1][:4]
    return _XNYS['d']


def _sessions_after(d, rel):
    """The N-th NYSE session strictly after each (naive, midnight) date d: N = release.bdays; N=0 = d itself, or the next session when d is not one. A non-session d counts
    from the session before it, so Sat/Sun -> Mon for N=1, as BDay does. Dates outside the closure list's years -> NaT
    (never visible) instead of a guess."""
    n = int(rel.get('bdays', 0)); cl = np.array(closures(rel['calendar']), dtype='datetime64[D]')
    v = d.to_numpy(dtype='datetime64[D]'); ok = ~pd.isna(d).to_numpy()
    out = np.full(len(v), np.datetime64('NaT'), dtype='datetime64[D]')
    if ok.any(): out[ok] = np.busday_offset(v[ok], n, roll='backward' if n else 'forward', holidays=cl)   # N=0 on a non-session: the next session, never the one before the row's own day
    o = pd.Series(pd.to_datetime(out), index=d.index)
    return o.mask((o.dt.year > int(_XNYS['last'])) | (d.dt.year < int(_XNYS['first'])))


def _sql_sessions_after(d, rel):
    """SQL twin of _sessions_after for DuckDB: the N-th XNYS session after DATE expression d."""
    n = int(rel.get('bdays', 0))
    if n < 1 or n > 3: raise NoRule(f'release.calendar with bdays={n}: SQL form supports 1..3')
    cl = closures(rel['calendar']); lst = '[' + ', '.join(f"DATE '{x}'" for x in cl) + ']'
    ok = lambda x: f"(isodow({x}) <= 5 AND NOT list_contains({lst}, {x}))"
    cur = d
    for _ in range(n):
        cur = 'CASE ' + ' '.join(f"WHEN {ok(f'CAST({cur} + {k} AS DATE)')} THEN CAST({cur} + {k} AS DATE)" for k in range(1, 8)) + ' END'
    return f"(CASE WHEN year({d}) BETWEEN {_XNYS['first']} AND {_XNYS['last']} THEN {cur} END)"


def visible_at(name, df):
    """Per-row UTC time at which each row of `df` (a DataFrame, or one row as a dict/Series) becomes visible."""
    r = rule(name)
    if not isinstance(df, pd.DataFrame): df = pd.DataFrame([dict(df)])
    ac = r['avail_col']
    if isinstance(ac, list):  # first non-null of several columns (a column absent from older parts counts as null)
        a = None
        for c in ac:
            if c in df.columns:
                x = _utc(df[c], r['avail_unit']); a = x if a is None else a.fillna(x)
        if a is None and (r.get('avail_fallback') or {}).get('col') in df.columns: a = pd.Series(pd.NaT, index=df.index, dtype='datetime64[ns, UTC]')   # as the single-column case below
        if a is None: raise NoRule(f'{name}: none of the avail_col columns {ac} present')
    elif ac and ac not in df.columns and (r.get('avail_fallback') or {}).get('col') in df.columns:
        a = pd.Series(pd.NaT, index=df.index, dtype='datetime64[ns, UTC]')   # absent = null: avail_fallback fills it (benzinga vintages 12-10: captures before 12-06 predate landed_at)
    elif ac and ac not in df.columns:   # 12-06 (quantum-data a7beac42): older captures of a lane predate its avail_col
        w = r.get('avail_absent')   # {"date_col": c, "at": "HH:MM"}: the signed rule's release instant, D at HH:MM ET; the store builder
        if not w:                   # then takes max(that, capture_at). No avail_absent = refuse, never guess.
            raise NoRule(f'{name}: avail_col {ac!r} absent from these rows and no avail_absent rule in the catalog')
        d = _utc(df[w['date_col']], None).dt.tz_convert(ET).dt.tz_localize(None).dt.normalize()
        a = (d + _at(w)).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
    else:
        a = _utc(df[ac], r['avail_unit']) if ac else None
    fb = r.get('avail_fallback')
    if fb and a is not None and fb['col'] in df.columns:
        x = _utc(df[fb['col']], r['avail_unit']); m = a.isna() & x.notna()
        if fb.get('from'): m &= x >= _utc(pd.Series([fb['from']]), None).iloc[0]
        if fb.get('match'): m &= df[fb['match']['col']].astype(str).str.contains(fb['match']['regex'], regex=True, na=False)
        if fb.get('offset_s'): x = x + pd.Timedelta(seconds=float(fb['offset_s']))
        a = a.where(~m, x)
    if a is not None: a = _lag(a, df, r)
    pc = r['period_col']
    if isinstance(pc, list):  # [date_col, time_col] (e.g. Benzinga date + time, ET): a missing time counts as 23:59:59 that day
        tm = df[pc[1]].where(df[pc[1]].notna() & (df[pc[1]].astype(str).str.len() >= 5), '23:59:59').astype(str)
        p = _utc(df[pc[0]].astype(str) + ' ' + tm, None)
    else:
        p = _utc(df[pc], None) if pc else a
    if p is None: raise NoRule(f'{name}: asof_basis=period needs a period_col')
    close = period_close(p, r['asof_cadence'])
    parts = [close] + ([a] if a is not None else [])
    if r['release']:  # publication lag: the period's date + N business days (or N NYSE sessions) at HH:MM[:SS] ET (FRED daily: 1 bday, 16:00)
        d = p.dt.tz_convert(ET).dt.tz_localize(None).dt.normalize()
        d = _sessions_after(d, r['release']) if r['release'].get('calendar') else d + pd.offsets.BDay(int(r['release'].get('bdays', 0)))
        parts.append((d + _at(r['release'])).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC'))
    out = pd.concat(parts, axis=1).max(axis=1, skipna=False)
    pf = r.get('period_fallback')
    if pf and isinstance(pc, str) and pf['col'] in df.columns:   # null period: visible at the fallback column's date + at (ET), nothing else
        d = _utc(df[pf['col']], None).dt.tz_convert(ET).dt.tz_localize(None).dt.normalize()
        fb = (d + _at(pf)).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
        m = df[pc].isna().to_numpy()
        if a is not None: fb = pd.concat([fb, a], axis=1).max(axis=1, skipna=False)   # never before the row's own avail_col
        out = out.where(~m, fb)
    cf = r.get('capture_floor')
    if cf:
        if cf['col'] not in df.columns: raise NoRule(f"{name}: capture_floor column {cf['col']!r} absent from these rows")
        c = _utc(df[cf['col']], None); f = pd.Timestamp(cf['from']); f = f.tz_localize('UTC') if f.tz is None else f.tz_convert('UTC')
        out = out.where(~((c >= f) & (c > out)).to_numpy(), c)   # a hidden row (NaT) stays hidden
    return out.rename('visible_at').set_axis(df.index)


def twin(name):
    """The dataset an as-of read of `name` resolves to: itself, or its pit_twin when that twin is a drop-in.
    A non-drop-in twin (changed meaning or shape) raises NoRule: readers must repoint to the twin explicitly."""
    t = _entry(name).get('pit_twin')
    if not t: return name
    try: te = _entry(t)
    except KeyError: te = None
    if te is None: raise NoRule(f'{name}: pit_twin {t} is not in catalog.json yet; read refused')
    if not te.get('drop_in'):
        raise NoRule(f'{name}: superseded by {t}, which is NOT a drop-in (different meaning/shape); read {t} explicitly')
    return t


def read_catalog(p, tries=6):
    """(mtime, datasets) of catalog.json, retried: build_catalog replaces it with os.replace from another host, and over NFS a
    reader can catch ENOENT/ESTALE or a short read across the rename (thread-quantum-lab-12: a load() died 05:26:36Z with
    FileNotFoundError). Gives up after ~3 s and re-raises the last error."""
    import time as _t
    for i in range(tries):
        try:
            m = os.path.getmtime(p)
            with open(p) as f: return m, json.load(f)['datasets']
        except (OSError, ValueError):
            if i == tries - 1: raise
            _t.sleep(0.1 * 2 ** i)


def _entry(name):
    if os.environ.get('REGISTRY_REMOTE'):   # replay book container: no catalog file; entries come from the gate server
        import load
        return load.entry(name.rstrip('/'))
    p = os.path.join(REG, 'catalog.json')
    pin = os.environ.get('REGISTRY_GEN', '').strip()   # thread-alpaca-1 11-30: a pinned run keeps the rules it started with
    if pin and 'd' in _CAT:   # pinned: the catalog is read once per process and never reloaded mid-run
        m = _CAT['m']
    else:
        try: m = os.path.getmtime(p)
        except OSError: m = None
    if _CAT.get('m') != m or m is None:
        m, ds = read_catalog(p)
        d = {e['name'].rstrip('/'): e for e in ds}
        if pin: d = _pin_rules(d, pin)
        _CAT.update(m=m, d=d)
    e = _CAT['d'].get(name.rstrip('/'))
    if e is None: raise KeyError(f'{name} not in catalog.json')
    return e


PIN_KEYS = ('avail_col', 'avail_unit', 'asof_cadence', 'period_col', 'asof_basis', 'release', 'long_format', 'latest_per', 'field_avail',
            'avail_fallback', 'avail_offset_s', 'avail_floor', 'file_rule', 'unsafe_fields', 'event_time_kind', 'derivable_col', 'period_fallback')


def _pin_rules(d, gen):
    """REGISTRY_GEN=<generation>: every dataset in that gen takes its as-of rule (stamping) from gens/<gen>.json, not from the live
    catalog, so a catalog edit after the run started cannot change what the run sees. Datasets the gen does not carry keep the
    catalog entry as read at the first call. A missing or mismatched gen file raises NoRule: a run that asked for a pin never
    silently runs unpinned."""
    f = os.path.join(REG, 'gens', gen + '.json') if len(gen) == 64 else None
    if not f or not os.path.exists(f): raise NoRule(f'REGISTRY_GEN={gen}: gens/<gen>.json not found (full 64-hex generation required)')
    g = json.load(open(f))
    if g.get('generation') != gen: raise NoRule(f'REGISTRY_GEN={gen}: {f} carries generation {g.get("generation")}')
    out = dict(d)
    for x in g['datasets']:
        n = x['name'].rstrip('/'); st = x.get('stamping') or {}
        if n not in out: continue
        e = {k: v for k, v in out[n].items() if k not in PIN_KEYS}; e.update({k: v for k, v in st.items() if k in PIN_KEYS})
        for k in ('conflict', 'unsafe'):   # in stamping from gen 800ff8904b1a on (quantum-navigator 12-10, plan:P20): the gen's
            if st.get(k): e[k] = st[k]      # value wins; an older gen without it keeps the catalog's (both only withhold rows)
        e['_pinned_gen'] = gen; out[n] = e
    return out


CLOSE_COLS = ('superseded_utc', 'retracted_utc')   # columns a versioned read must keep (load() projects them in)


def _open_at(name, out, t):
    """Append-only versioned files (split_factors_pit_v1, quantum-data 2bd09e749; stock_day_aggs_unadj_pit_v1 restamp and
    pit_volume_v1, quantum-navigator 7cc8393b / quantum-reviewer 36cbbb12, 11-29): a row is in force only while
    avail <= t < superseded_utc, superseded_utc stamped by the same rule as availability (unit, offset, cadence close), so a
    replacement stamped at that instant takes over with no gap and no overlap. NULL superseded_utc = current.
    retracted_utc set = the row should never have been served: it is dropped at every t, whatever superseded_utc says
    (a retracted row with superseded_utc NULL would otherwise be served over [available, retracted) -- look-ahead in replay)."""
    ac = rule(name)['avail_col']
    al = [c for c in (ac if isinstance(ac, list) else [ac]) if c in out.columns]
    if not al: return out
    drop = pd.Index([])
    if 'retracted_utc' in out.columns:
        drop = drop.union(out.index[out['retracted_utc'].notna()])
    c = 'superseded_utc'
    if c in out.columns and out[c].notna().any():
        s = out[out[c].notna()]
        sv = visible_at(name, s.drop(columns=al).rename(columns={c: al[0]}))
        drop = drop.union(sv.index[sv.notna() & (sv <= t)])
    if len(drop): out = out.drop(index=drop)
    if c in out.columns and out[c].notna().any(): out = out.assign(**{c: out[c].iloc[:0].reindex(out.index)})   # an ending still ahead of t is not known at t
    return out


def _drop_conflicts(name, out):
    """Catalog `conflict` {"key": [cols], "field": col} (quantum-data 020383a0, 12-03): rows in force at t that share a key but
    disagree on field (split_factors_pit_v1 ALMC 2024-06-25: 1:10000 and 38500:1 both open) are ALL withheld -- neither max
    version nor product is a fact. Returns (rows, {"keys": n, "rows": m, "sample": [...]}) so a reader can flag it; ({} if none)."""
    cf = _entry(name).get('conflict')
    if not isinstance(cf, dict) or not len(out): return out, {}
    k, f = list(cf.get('key') or []), cf.get('field')
    if not k or not f or not all(c in out.columns for c in k + [f]): return out, {}
    n = out.groupby(k, dropna=False)[f].transform('nunique')
    bad = n > 1
    o = cf.get('order', 'version')   # quantum-data 174649ef: rows that AGREE on field are still one fact -- serve one row per key
    keep = out[~bad]                 # (CVLY 2005-04-22 20:21 and 1:1.05 both 1.05: per-row application gave 1.1025)
    keep = (keep.sort_values(o, kind='stable') if o in keep.columns else keep).drop_duplicates(k, keep='last').sort_index()
    if not bad.any(): return keep, {}
    b = out[bad]
    return keep, {'keys': int(b.drop_duplicates(k).shape[0]), 'rows': int(bad.sum()), 'field': f,
                  'sample': b[k].drop_duplicates().head(5).astype(str).values.tolist()}


LIVE_VOLUME_LICENCE = {'id': 'live-volume-1130', 'fields': ('v', 'transactions'), 'until': '2026-12-12', 'skew_s': 600}


def _live_licence(uf, out, t):
    """quantum-navigator licence 11-30 14:37Z (live-volume-1130, via tradedesk): a LIVE read (no replay book, asof within
    skew_s of the wall clock) may see v/transactions on unsafe_fields rows dated before the asof's ET session day. Replays and
    any past asof keep the nulling. INTERIM: retires 2026-12-12, when the 20-60d volume window is entirely post-11-14.
    Returns a boolean Series of rows released, or None when the licence does not apply."""
    L = LIVE_VOLUME_LICENCE
    if os.environ.get('REGISTRY_REPLAY_BOOK') or not set(L['fields']) & set(uf.get('fields', [])) or not uf.get('col') or uf['col'] not in out.columns:
        return None
    now = pd.Timestamp.now(tz='UTC')
    if now >= pd.Timestamp(L['until'], tz=ET) or abs((t - now).total_seconds()) > L['skew_s']:
        return None
    day = t.tz_convert(ET).strftime('%Y-%m-%d')
    return out[uf['col']].astype(str).str[:10] < day


REVISABLE_MARK = {'us_equity_rth_sessions_v1', 'us_equity_session_phases_v1'}   # versioned reads that carry revisable_until (UNSCHED closures, a9g)


def visible(name, df, t, pivot=True, exempt=None):
    """Rows of df visible at sim time t (ISO string or Timestamp; naive = America/New_York). NaT never passes.
    long_format datasets come back pivoted to wide (one column per field) unless pivot=False.
    exempt: callable(rows) -> boolean Series or None: rows whose unsafe_fields a reviewer licence releases (load.unsafe_exempt)."""
    t = pd.Timestamp(t); t = (t.tz_localize(ET) if t.tz is None else t).tz_convert('UTC')
    if not len(df):   # no rows, nothing to leak: a dated-file lane with no file for the window can arrive with no columns (load._read), and the rule would KeyError (alpaca 11-30, regime_atlas_codes_fwdlog_v1 'logged_at')
        out = df.copy(); out.attrs['nulled_by_rule'] = {}; return out
    v = visible_at(name, df)
    out = df[v.notna() & (v <= t)]
    out = _open_at(name, out, t)
    out, nconf = _drop_conflicts(name, out)
    lic = None
    nulled = {}   # column -> values a rule nulled in this call (unsafe_fields, field_avail); returned in out.attrs['nulled_by_rule']
    uf = _entry(name).get('unsafe_fields')
    if isinstance(uf, dict) and any(c in out.columns for c in uf.get('fields', [])):   # look-ahead columns: null, never pass through
        b = str(uf.get('before') or '9999-12-31'); out = out.copy()
        bad = pd.Series(True, index=out.index) if b[:4] >= '2262' else v[out.index] < pd.Timestamp(b, tz='UTC') if pd.Timestamp(b).tz is None else v[out.index] < pd.Timestamp(b)
        if uf.get('col') and uf['col'] in out.columns:   # keyed on the row's own date, not when it was first available (quantum-reviewer 11-27)
            bad = pd.Series(True, index=out.index) if b[:4] >= '2262' else out[uf['col']].astype(str).str[:10] < b[:10]
        ex = exempt(out) if exempt is not None else None
        if ex is not None: bad = bad & ~ex.reindex(out.index, fill_value=False).astype(bool)
        if uf.get('release') and uf.get('col') and uf['col'] in out.columns:   # quantum-reviewer f7776d4: the fields on flagged rows are visible from
            dd = pd.to_datetime(out[uf['col']].astype(str).str[:10], errors='coerce')   # the N-th session after the row's date at HH:MM ET
            rel = uf['release']; dd = _sessions_after(dd, rel) if rel.get('calendar') else dd + pd.offsets.BDay(int(rel.get('bdays', 0)))
            ra = (dd + _at(rel)).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
            bad = bad & ~(ra.notna() & (ra <= t))
        bad_before_lv = bad; lv = _live_licence(uf, out, t)   # INTERIM[until the 20-60d volume window is all post-11-14, ~2026-12-12]: QN 14:37Z 11-30 licence live-volume-1130
        if lv is not None and lv.any(): bad = bad & ~lv; lic = LIVE_VOLUME_LICENCE['id']
        kf = uf.get('known_from')   # the instant the served values of these fields were first on disk (observed): from then on they are knowable, not look-ahead
        if kf and t >= (pd.Timestamp(kf).tz_localize('UTC') if pd.Timestamp(kf).tz is None else pd.Timestamp(kf)): bad = bad & False
        for c in uf['fields']:
            if c in out.columns:
                bc = bad if lv is None or c in LIVE_VOLUME_LICENCE['fields'] else bad_before_lv
                k = int((bc & out[c].notna()).sum())
                if k: nulled[c] = nulled.get(c, 0) + k
                out[c] = out[c].mask(bc)
    fa = rule(name).get('field_avail')
    if fa:   # per-field availability: a row is visible from its earliest group (avail_col); later groups stay null until their own time
        out = out.copy(); r = rule(name)
        for rx, col in fa.items():
            if col not in out.columns:   # cannot tell when this group became known: hide it rather than leak it
                for c in [c for c in out.columns if re.match(rx, c)]: out[c] = pd.NA
                continue
            g = _lag(_utc(out[col], r['avail_unit']), out, r); g = pd.concat([g, period_close(g, r['asof_cadence'])], axis=1).max(axis=1, skipna=False)
            hide = ~(g.notna() & (g <= t))
            for c in [c for c in out.columns if re.match(rx, c) and c != col]:
                k = int((hide & out[c].notna()).sum())
                if k: nulled[c] = nulled.get(c, 0) + k
                out[c] = out[c].mask(hide)
    lp = rule(name).get('latest_per')
    if lp and all(c in out.columns for c in lp):   # versioned rows (e.g. a period re-reported by a later filing): newest visible version per key
        out = out.assign(_v=v[out.index]).sort_values('_v', kind='stable').drop_duplicates(lp, keep='last').drop(columns='_v').sort_index()
        if name in REVISABLE_MARK:   # a later version exists but is not yet known at t: the row is revisable until then (a9g, 12-08)
            later = df.assign(_v=v)[lambda x: x._v > t].groupby(lp, dropna=False)._v.min().rename('revisable_until').reset_index()
            out = out.reset_index().merge(later, on=lp, how='left').set_index('index').rename_axis(out.index.name)
    lf = rule(name).get('long_format')
    out.attrs['nulled_by_rule'] = nulled
    if nconf: out.attrs['conflicts'] = nconf
    if lic: out.attrs['licence'] = lic
    if not (pivot and lf): return out
    ac = rule(name)['avail_col']; ac = ac if isinstance(ac, list) else [ac]
    idx = [c for c in out.columns if c not in (lf['field'], lf['value'], *ac)]
    w = out.groupby(idx + [lf['field']], dropna=False, sort=False)[lf['value']].last().unstack(lf['field'])
    w.columns.name = None
    w = w.reset_index(); w.attrs['nulled_by_rule'] = nulled
    if lic: w.attrs['licence'] = lic
    return w


def adjusted_asof(unadj_rows, t, splits=None):
    """Split-adjusted prices AS A BOOK AT t SAW THEM (the one shared copy; quantum-navigator / quantum-data 11-18).
    unadj_rows: rows of stock_day_aggs_unadj(_pit_v1) with date, ticker and any of o, h, l, c, v. Returns a copy with
    adj_factor plus <col>_adj, where price_adj = price / prod(price_divisor) over splits with date < ex_date <= t that are
    visible at t in split_factors_pit_v1 (volume_adj = v * factor); ex_date <= t compares New York dates. A split not yet visible at t is not applied,
    so the series is unadjusted across it, which is what a live book saw then. Use this instead of stock_day_aggs_adj
    for as-of reads: that file is adjusted with splits known today."""
    t = pd.Timestamp(t); t = (t.tz_localize(ET) if t.tz is None else t).tz_convert('UTC')
    d = unadj_rows.copy()
    if splits is None:
        from load import load
        tk = sorted(d.ticker.dropna().unique().tolist())
        splits = load('split_factors_pit_v1', asof=t, filters=[('ticker', 'in', tk)] if len(tk) <= 5000 else None) if tk else []   # zero rows: nothing to adjust (pyarrow rejects 'in' [])
    else:
        splits = visible('split_factors_pit_v1', splits, t)
    dd = pd.to_datetime(d['date'].astype(str).str[:10])
    f = pd.Series(1.0, index=d.index)
    if len(splits):
        sp = splits.assign(ex=pd.to_datetime(splits.ex_date.astype(str).str[:10])).sort_values('ex')
        sp = sp[sp.ex <= pd.Timestamp(t.tz_convert(ET).date())]   # announced but not yet effective at t: the tape still trades pre-split (SITM 3:1 ex 2026-12-07, thread-tradedesk-10 12-29)
        rows = d.groupby('ticker', sort=False).indices   # one pass over the frame (was one d.ticker == tk scan per split ticker)
        ddv = dd.to_numpy(); fv = f.to_numpy(copy=True)
        for tk, g in sp.groupby('ticker'):
            ix = rows.get(tk)
            if ix is None: continue
            ex = g.ex.to_numpy(); suf = np.append(g.price_divisor.to_numpy()[::-1].cumprod()[::-1], 1.0)   # suf[i] = prod of divisors i..end; suf[-1] = 1
            fv[ix] = suf[ex.searchsorted(ddv[ix], side='right')]                      # first split with ex_date > row date
        f = pd.Series(fv, index=d.index)
    d['adj_factor'] = f
    for c in ('o', 'h', 'l', 'c'):
        if c in d: d[c + '_adj'] = d[c] / f
    if 'v' in d: d['v_adj'] = d['v'] * f
    return d


def visible_file(name, path):
    """UTC time a dated FILE of a file-level dataset (asof_basis=file) becomes visible: the date in its path
    (basename YYYY-MM-DD / YYYYMMDD, else a YYYY/MM/DD directory chain) + file_rule bdays, at file_rule HH:MM ET.
    With or_mtime: the earlier of that and the file's mtime. No date in the path -> NoRule."""
    import re
    try: rule(name)
    except NoRule as x:
        if 'file-level' not in str(x): raise
    fr = _CAT['d'][name.rstrip('/')].get('file_rule') or {}
    m = re.search(r'(\d{4})-?(\d{2})-?(\d{2})(?!\d)', os.path.basename(path)) or re.search(r'(\d{4})/(\d{2})/(\d{2})', path)
    if not m: raise NoRule(f'{name}: no date in file path {path}')
    d = pd.Timestamp(f'{m.group(1)}-{m.group(2)}-{m.group(3)}')
    if fr.get('bdays'): d = d + pd.offsets.BDay(int(fr['bdays']))
    hh, mm = map(int, str(fr.get('at', '00:00')).split(':'))
    v = (d + pd.Timedelta(hours=hh, minutes=mm)).tz_localize(ET).tz_convert('UTC')
    if fr.get('or_mtime') and os.path.exists(path):
        v = min(v, pd.Timestamp(os.path.getmtime(path), unit='s', tz='UTC'))
    if fr.get('max_mtime_from') and d >= pd.Timestamp(fr['max_mtime_from']) and os.path.exists(path):  # live parity: not before it landed
        v = max(v, pd.Timestamp(os.path.getmtime(path), unit='s', tz='UTC'))
    return v


# ---- SQL form (DuckDB) of the same rule, for readers that query parquet with SQL (alpaca-1 historical-gate, 11-18) ----
_UNIT = {'ns': 1e9, 'us': 1e6, 'ms': 1e3, 's': 1.0}


_SCHEMA = {}


def _pairs(e):
    """True when the entry's columns are (name, type) pairs; external.json may carry a prose string instead."""
    c = e.get('columns')
    return isinstance(c, list) and bool(c) and all(isinstance(x, (list, tuple)) and len(x) == 2 for x in c)


def _coltype(name, col):
    """Arrow type string of col: from the catalog, else (external entries without a column list, e.g. a directory of
    per-year files) from the first parquet file at the entry's path, so an int64 epoch column is not cast as a timestamp."""
    e = _CAT['d'].get(name.rstrip('/'), {})
    if _pairs(e): return dict(e['columns']).get(col, '')
    p = e.get('path')
    if isinstance(p, str) and p.endswith('/*.parquet') and '*' not in p[:-10]: p = p[:-10]   # same folder load.path() reads
    if p not in _SCHEMA:
        _SCHEMA[p] = {}
        try:
            import glob, pyarrow.parquet as pq
            f = p if isinstance(p, str) and p.endswith('.parquet') else next(iter(sorted(glob.glob(os.path.join(p, '**', '*.parquet'), recursive=True))), None)
            if f: _SCHEMA[p] = {x.name: str(x.type) for x in pq.read_schema(f)}
        except Exception:
            pass
    return _SCHEMA[p].get(col, '')


def _sql_ts(name, col, unit):
    """SQL expression turning a column into TIMESTAMPTZ with this module's conventions (naive = ET, ints need avail_unit)."""
    t = _coltype(name, col); q = '"%s"' % col.replace('"', '""')
    if t.startswith(('int', 'uint', 'double', 'float')):
        if not unit: raise NoRule(f'{name}: epoch column {col} with no avail_unit')
        return f"to_timestamp({q} / {_UNIT[unit]})"
    if 'tz=' in t: return f"CAST({q} AS TIMESTAMPTZ)"
    return f"timezone('{ET}', CAST({q} AS TIMESTAMP))"   # naive timestamp / date / string: wall clock ET


def _sql_close(p, cadence):
    if cadence == 'static': return p
    if cadence in ('minute', 'hourly'):   # as period_close: in UTC, so the repeated 01:00 ET hour is not ambiguous
        u, i = ('minute', '1 MINUTE') if cadence == 'minute' else ('hour', '1 HOUR')
        return f"timezone('UTC', date_trunc('{u}', timezone('UTC', {p})) + INTERVAL {i})"
    loc = f"timezone('{ET}', {p})"   # TIMESTAMPTZ -> ET wall clock
    step = {'daily': ("'day'", '1 DAY'),
            'weekly': ("'week'", '7 DAY'), 'monthly': ("'month'", '1 MONTH'), 'quarterly': ("'quarter'", '3 MONTH')}[cadence]
    return f"timezone('{ET}', date_trunc({step[0]}, {loc}) + INTERVAL {step[1]})"


def visible_sql(name, t=None):
    """DuckDB SQL for the rule. Returns {'visible_at': <TIMESTAMPTZ expr>, 'where': <predicate or None>}.
    Use:  SELECT <select> FROM read_parquet(path) WHERE <where> [QUALIFY <qualify> when not None]   (t: ISO string or Timestamp; naive = ET).
    where also closes superseded_utc / retracted_utc rows as _open_at does; qualify withholds catalog `conflict` keys (12-03)."""
    r = rule(name); n = twin(name)
    if r.get('period_fallback'): raise NoRule(f'{name}: period_fallback is applied by visible(), not visible_sql()')
    if r.get('avail_offset_s') or r.get('avail_floor'):   # not expressed in SQL yet: refuse rather than read rows before they were readable
        raise NoRule(f'{name}: avail_offset_s / avail_floor are applied by visible(), not visible_sql()')
    if r.get('capture_floor'): raise NoRule(f'{name}: capture_floor is applied by visible(), not visible_sql()')
    if (r.get('avail_fallback') or {}).get('offset_s'):   # SQL would read the null avail_col as hidden: refuse, never drop rows silently
        raise NoRule(f'{name}: avail_fallback.offset_s is applied by visible(), not visible_sql()')
    ac = r['avail_col']; parts = []
    a = None
    if ac:
        cols = ac if isinstance(ac, list) else [ac]
        have = [c for c in cols if not _pairs(_CAT['d'].get(n.rstrip('/'), {})) or _coltype(n, c)]
        a = 'coalesce(' + ', '.join(_sql_ts(n, c, r['avail_unit']) for c in have) + ')' if len(have) > 1 else _sql_ts(n, have[0], r['avail_unit'])
    pc = r['period_col']
    if isinstance(pc, list):
        p = (f"timezone('{ET}', strptime(CAST(\"{pc[0]}\" AS VARCHAR) || ' ' || coalesce(CASE WHEN length(CAST(\"{pc[1]}\" AS VARCHAR)) >= 5 "
             f"THEN CAST(\"{pc[1]}\" AS VARCHAR) END, '23:59:59'), '%Y-%m-%d %H:%M:%S'))")
    else:
        p = _sql_ts(n, pc, None) if pc else a
    if p is None: raise NoRule(f'{name}: asof_basis=period needs a period_col')
    parts.append(_sql_close(p, r['asof_cadence']))
    if a is not None: parts.append(a)
    if r['release']:
        k = int(r['release'].get('bdays', 0)); secs = int(_at(r['release']).total_seconds())
        d = f"CAST(timezone('{ET}', {p}) AS DATE)"; wd = f"(isodow({d}) - 1)"
        if r['release'].get('calendar'):
            rel = _sql_sessions_after(d, r['release'])
        else:
            base = f"({d} - CAST(CASE WHEN {wd} > 4 THEN {wd} - 4 ELSE 0 END AS INTEGER))"
            rel = f"({base} + CAST({k} + 2 * ((least({wd}, 4) + {k}) // 5) AS INTEGER))"
        parts.append(f"timezone('{ET}', CAST({rel} AS TIMESTAMP) + INTERVAL {secs} SECOND)")
    va = 'greatest(' + ', '.join(parts) + ')' if len(parts) > 1 else parts[0]
    va = f"CASE WHEN ({parts[0]}) IS NULL{' OR (' + a + ') IS NULL' if a is not None else ''} THEN NULL ELSE {va} END"   # NULL never passes (as visible_at's NaT)
    w = None; q = None
    _e = _CAT['d'].get(n.rstrip('/'), {}); cols = {x[0] for x in _e['columns']} if _pairs(_e) else set()
    if t is not None:
        T = pd.Timestamp(t); T = (T.tz_localize(ET) if T.tz is None else T).tz_convert('UTC'); TT = f"TIMESTAMPTZ '{T.isoformat()}'"
        w = f"({va}) IS NOT NULL AND ({va}) <= {TT}"
        if 'retracted_utc' in cols:   # as _open_at: a retracted row is never served
            w += ' AND "retracted_utc" IS NULL'
        if 'superseded_utc' in cols and ac:   # as _open_at: in force while avail <= t < superseded, superseded stamped by the same rule
            s = _sql_ts(n, 'superseded_utc', r['avail_unit']); sc = _sql_close(s, r['asof_cadence'])
            w += f' AND ("superseded_utc" IS NULL OR greatest({sc}, {s}) > {TT})'
        cf = _CAT['d'].get(n.rstrip('/'), {}).get('conflict')
        if isinstance(cf, dict) and cf.get('key') and cf.get('field'):   # as _drop_conflicts: withhold keys whose in-force rows disagree
            pk = ', '.join('"%s"' % c for c in cf['key']); fq = '"%s"' % cf['field']
            oq = '"%s"' % cf.get('order', 'version')   # one row per agreeing key, newest by `order` (as _drop_conflicts)
            q = (f"min({fq}) OVER (PARTITION BY {pk}) IS NOT DISTINCT FROM max({fq}) OVER (PARTITION BY {pk})"
                 f" AND row_number() OVER (PARTITION BY {pk} ORDER BY {oq} DESC) = 1")
    sel = '* REPLACE (nullif("superseded_utc", "superseded_utc") AS "superseded_utc")' if t is not None and ac and 'superseded_utc' in cols else '*'   # as _open_at: every ending left is after t, so not known at t
    return {'visible_at': va, 'where': w, 'qualify': q, 'select': sel}   # SELECT <select> FROM read_parquet(p) WHERE <where> [QUALIFY <qualify>]


if __name__ == '__main__':
    n, t = sys.argv[1], (sys.argv[2] if len(sys.argv) > 2 else None)
    r = rule(n); print(json.dumps(r))
    if t:
        T = pd.Timestamp(t); T = T.tz_localize(ET) if T.tz is None else T
        print('a row is visible at', T.isoformat(), 'iff max(first_available, close of its', r['asof_cadence'], 'period) <=', T.tz_convert('UTC').isoformat())
