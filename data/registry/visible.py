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
  release        {"bdays": N, "at": "HH:MM"}: publication lag floor = the row's period date + N business days at HH:MM ET.
  pit_twin       name of the rebuilt as-of twin: rule() and load(asof=) on the source resolve to the twin.
Naive timestamps and bare dates are America/New_York. Missing cadence, or no availability and no asof_basis=period,
RAISES: a read without a rule must fail loudly, never fall back to the live file.

  from visible import visible_at, visible, rule
  df = visible('sec_fsds_pit', df, '2015-01-02 09:30')         # rows a replay at that time may see
  va = visible_at('stock_day_aggs_unadj', df)                   # per-row pd.Series of UTC timestamps
  python3 visible.py <dataset> <iso time>                       # prints the rule and the ceiling for that time
"""
import json, os, sys
import pandas as pd

REG = os.path.dirname(os.path.abspath(__file__))
ET = 'America/New_York'
CADENCES = ('minute', 'hourly', 'daily', 'weekly', 'monthly', 'quarterly', 'static')
_CAT = {}


class NoRule(ValueError):
    """The dataset has no machine-readable as-of rule: the read is not allowed."""


def rule(name):
    p = os.path.join(REG, 'catalog.json'); m = os.path.getmtime(p)
    if _CAT.get('m') != m:
        _CAT.update(m=m, d={e['name'].rstrip('/'): e for e in json.load(open(p))['datasets']})
    e = _CAT['d'].get(name.rstrip('/'))
    if e is None: raise KeyError(f'{name} not in catalog.json')
    if e.get('pit_twin'):  # an as-of twin (<name>_pit_v1, quantum-data) carries the rule: readers of the source resolve there
        return rule(e['pit_twin'])
    r = {k: e.get(k) for k in ('avail_col', 'avail_unit', 'asof_cadence', 'period_col', 'asof_basis', 'release')}
    if e.get('unsafe'):
        raise NoRule(f'{name}: marked REPLAY-UNSAFE in the registry: {e.get("pit_note", "")[:200]}')
    if r['asof_cadence'] not in CADENCES:
        raise NoRule(f'{name}: no asof_cadence in the registry (got {r["asof_cadence"]!r}); read refused')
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


def period_close(ts_utc, cadence):
    """Close of the cadence period containing each timestamp (UTC in, UTC out). Periods are ET calendar periods."""
    if cadence == 'static': return ts_utc
    x = ts_utc.dt.tz_convert(ET).dt.tz_localize(None)   # wall clock ET
    if cadence == 'minute': c = x.dt.floor('min') + pd.Timedelta(minutes=1)
    elif cadence == 'hourly': c = x.dt.floor('h') + pd.Timedelta(hours=1)
    elif cadence == 'daily': c = x.dt.normalize() + pd.Timedelta(days=1)
    elif cadence == 'weekly': c = x.dt.normalize() - pd.to_timedelta(x.dt.weekday, unit='D') + pd.Timedelta(days=7)  # Mon-Sun weeks
    elif cadence == 'monthly': c = x.dt.to_period('M').dt.start_time + pd.offsets.MonthBegin(1)
    elif cadence == 'quarterly': c = x.dt.to_period('Q').dt.start_time + pd.offsets.QuarterBegin(1, startingMonth=1)
    else: raise NoRule(f'unknown cadence {cadence!r}')
    return c.dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')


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
        if a is None: raise NoRule(f'{name}: none of the avail_col columns {ac} present')
    else:
        a = _utc(df[ac], r['avail_unit']) if ac else None
    pc = r['period_col']
    if isinstance(pc, list):  # [date_col, time_col] (e.g. Benzinga date + time, ET): a missing time counts as 23:59:59 that day
        tm = df[pc[1]].where(df[pc[1]].notna() & (df[pc[1]].astype(str).str.len() >= 5), '23:59:59').astype(str)
        p = _utc(df[pc[0]].astype(str) + ' ' + tm, None)
    else:
        p = _utc(df[pc], None) if pc else a
    if p is None: raise NoRule(f'{name}: asof_basis=period needs a period_col')
    close = period_close(p, r['asof_cadence'])
    parts = [close] + ([a] if a is not None else [])
    if r['release']:  # publication lag: the period's date + N business days at HH:MM ET (e.g. FRED daily series: 1 bday, 16:00)
        d = p.dt.tz_convert(ET).dt.tz_localize(None).dt.normalize() + pd.offsets.BDay(int(r['release'].get('bdays', 0)))
        hh, mm = map(int, str(r['release'].get('at', '00:00')).split(':'))
        parts.append((d + pd.Timedelta(hours=hh, minutes=mm)).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC'))
    out = pd.concat(parts, axis=1).max(axis=1, skipna=False)
    return out.rename('visible_at').set_axis(df.index)


def visible(name, df, t):
    """Rows of df visible at sim time t (ISO string or Timestamp; naive = America/New_York). NaT never passes."""
    t = pd.Timestamp(t); t = (t.tz_localize(ET) if t.tz is None else t).tz_convert('UTC')
    v = visible_at(name, df)
    return df[v.notna() & (v <= t)]


if __name__ == '__main__':
    n, t = sys.argv[1], (sys.argv[2] if len(sys.argv) > 2 else None)
    r = rule(n); print(json.dumps(r))
    if t:
        T = pd.Timestamp(t); T = T.tz_localize(ET) if T.tz is None else T
        print('a row is visible at', T.isoformat(), 'iff max(first_available, close of its', r['asof_cadence'], 'period) <=', T.tz_convert('UTC').isoformat())
