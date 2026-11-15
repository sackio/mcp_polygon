#!/usr/bin/env python3
"""alfred_baa_aaa_vintages: Moody's Baa/Aaa daily yields (FRED DBAA, DAAA) as published, from ALFRED (quantum-navigator 2026-11-15:
Symphony v1.1.1 Q must use the vintage published by entry time; massive owns this lane, refreshed daily before 08:00 ET).

Writes
  refdata/alfred_baa_aaa_vintages.parquet   every ALFRED vintage row: series, date, value, realtime_start, realtime_end (full rebuild)
  refdata/alfred_baa_aaa_asof/asof=YYYY-MM-DD.parquet   the series exactly as FRED served it at fetch time on that ET date:
      date, baa_pct, aaa_pct, baa_minus_aaa, baa_vintage, aaa_vintage, fetched_at (UTC). Written once per ET date; a later
      run the same day replaces it only before 08:00 ET (the lane's contract is "as known by 08:00 ET").
ALFRED vintages are DATES (no time of day) and start 2014-04-02; for an as-of date T before the first capture use the
vintage table: rows with realtime_start < T (strict: a vintage dated T may have been posted after your entry time).
FRED caps a request at 2000 vintage dates, so the realtime range is fetched in chunks. FRED_API_KEY from mind/.env, never printed."""
import json, os, re, time, urllib.request, urllib.error, datetime as dt
from zoneinfo import ZoneInfo
import pandas as pd
D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; ET = ZoneInfo('America/New_York')
fk = re.search(r'^FRED_API_KEY=(.*)$', open('/mnt/nas/data/code/mind/.env').read(), re.M).group(1).strip().strip('"\'')
B = 'https://api.stlouisfed.org/fred/'

def get(path):
    for i in range(5):
        try: return json.load(urllib.request.urlopen(B + path + '&file_type=json&api_key=' + fk, timeout=180))
        except urllib.error.HTTPError as e:
            if e.code == 400: raise SystemExit('FAIL 400 ' + path.split('&')[0] + ' ' + e.read().decode()[:200])
            time.sleep(5 * (i + 1))
        except Exception: time.sleep(5 * (i + 1))
    raise SystemExit('FAIL ' + path.split('&')[0])

def vintages(s):
    vd = get(f'series/vintagedates?series_id={s}&limit=10000')['vintage_dates']
    rows = []
    for i in range(0, len(vd), 1500):
        a = vd[i]; b = vd[min(i + 1499, len(vd) - 1)]
        if i + 1500 >= len(vd): b = '9999-12-31'
        off = 0
        while True:
            r = get(f'series/observations?series_id={s}&realtime_start={a}&realtime_end={b}&limit=100000&offset={off}')
            ob = r['observations']; rows += ob; off += len(ob)
            if off >= r['count'] or not ob: break
    d = pd.DataFrame(rows); d = d[d.value != '.'].copy(); d['value'] = d.value.astype(float); d['series'] = s
    # chunk boundaries split one real vintage interval into pieces: merge identical (date, value) runs that touch
    d = d.sort_values(['date', 'realtime_start'])
    d['rs'] = pd.to_datetime(d.realtime_start); d['re'] = pd.to_datetime(d.realtime_end.replace('9999-12-31', '2262-01-01'))
    key = (d.date != d.date.shift()) | (d.value != d.value.shift()) | (d.rs > d.re.shift() + pd.Timedelta(days=1))
    d['g'] = key.cumsum()
    d = d.groupby('g').agg(series=('series', 'first'), date=('date', 'first'), value=('value', 'first'), realtime_start=('rs', 'min'), realtime_end=('re', 'max')).reset_index(drop=True)
    return d, vd

out = []; vds = {}
for s in ('DBAA', 'DAAA'):
    d, vd = vintages(s); out.append(d); vds[s] = vd[-1]
    print(s, len(d), 'rows', d.date.min(), d.date.max(), 'vintages', len(vd), vd[0], vd[-1], flush=True)
v = pd.concat(out, ignore_index=True); v['date'] = pd.to_datetime(v.date)
v['realtime_end'] = v.realtime_end.where(v.realtime_end < pd.Timestamp('2261-01-01'))
v.to_parquet(D + 'alfred_baa_aaa_vintages.parquet.part', index=False); os.replace(D + 'alfred_baa_aaa_vintages.parquet.part', D + 'alfred_baa_aaa_vintages.parquet')

now = dt.datetime.now(ET); od = D + 'alfred_baa_aaa_asof/'; os.makedirs(od, exist_ok=True); o = od + f'asof={now.date().isoformat()}.parquet'
if os.path.exists(o) and now.hour >= 8:
    print('asof', o, 'exists and it is past 08:00 ET: kept'); raise SystemExit(0)
cur = v[v.realtime_end.isna()].pivot(index='date', columns='series', values='value').rename(columns={'DBAA': 'baa_pct', 'DAAA': 'aaa_pct'})
a = cur.reset_index().dropna(subset=['baa_pct', 'aaa_pct']); a['baa_minus_aaa'] = a.baa_pct - a.aaa_pct
a['baa_vintage'] = pd.Timestamp(vds['DBAA']); a['aaa_vintage'] = pd.Timestamp(vds['DAAA']); a['fetched_at'] = pd.Timestamp.now(tz='UTC')
a.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
print('asof', o, len(a), 'rows, newest date', a.date.max().date(), 'baa_minus_aaa', round(a.baa_minus_aaa.iloc[-1], 4))
