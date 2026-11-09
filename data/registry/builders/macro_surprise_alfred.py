"""macro_surprise_alfred: free point-in-time macro "surprise" proxy from ALFRED first-release vintages (quantum-navigator 11-09,
Ben #quantum-navigator 18:03: free sources only). No street consensus exists for free, so the expectation is a naive PIT forecast:
mean of the previous 12 FIRST-PRINT values of the same transform, using only releases strictly before this one.
Per series and reference period: first_print = the transform computed entirely inside the first-release vintage (e.g. CPI m/m % =
first-release level(m) / level(m-1) as known on that same vintage date). surprise = first_print - fcst_mean12; surprise_z =
surprise / std of the previous 36 surprises (min 12). available_at = release date (ALFRED realtime_start) at the agency's usual
release time ET (REL below; INFERRED from release schedules, not per-row). Revisions are NOT used: every number is what was knowable then.
Source: apis gateway fred-economic-data allVintages=true (header secret from apis/jobs-api/.env.secret, never printed).
Output refdata/macro_surprise_alfred_v1.parquet. Usage: macro_surprise_alfred.py"""
import re, json, urllib.request, numpy as np, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
K = re.search(r'=\s*(\S+)', open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1)
# series: (transform, release time ET)  pct = m/m %, diff = level change, level = the level itself
S = {'CPIAUCSL': ('pct', '08:30'), 'CPILFESL': ('pct', '08:30'), 'PAYEMS': ('diff', '08:30'), 'UNRATE': ('level', '08:30'),
     'ICSA': ('level', '08:30'), 'RSAFS': ('pct', '08:30'), 'INDPRO': ('pct', '09:15'), 'PPIFIS': ('pct', '08:30'),
     'HOUST': ('level', '08:30'), 'PCEPILFE': ('pct', '08:30'), 'DGORDER': ('pct', '08:30')}
def pull(s):
    b = {'seriesIds': s, 'allVintages': True, 'maxItems': 1000000}
    r = json.loads(urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:8091/fred-economic-data/run', json.dumps(b).encode(),
        {'Content-Type': 'application/json', 'X-RapidAPI-Proxy-Secret': K}), timeout=600).read())
    x = pd.DataFrame(r['items'] if isinstance(r, dict) and 'items' in r else r)
    x = x[x.value.notna()]
    return x.assign(date=pd.to_datetime(x.date), rs=pd.to_datetime(x.realtimeStart), re=pd.to_datetime(x.realtimeEnd.replace('9999-12-31', '2262-01-01')))
out = []
for s, (tf, tm) in S.items():
    x = pull(s); first = x.sort_values('rs').groupby('date').head(1).sort_values('date')
    rows = []
    for _, f in first.iterrows():
        v = f.value
        if tf != 'level':   # previous period's level as known on the SAME vintage date
            p = x[(x.date < f.date) & (x.rs <= f.rs) & (x.re > f.rs)].sort_values('date').tail(1)
            if p.empty: continue
            v = (f.value / p.value.iloc[0] - 1) * 100 if tf == 'pct' else f.value - p.value.iloc[0]
        rows.append((f.date, f.rs, v))
    d = pd.DataFrame(rows, columns=['ref_date', 'release_date', 'first_print']).sort_values('release_date').reset_index(drop=True)
    d['fcst_mean12'] = d.first_print.shift(1).rolling(12, min_periods=12).mean()
    d['surprise'] = d.first_print - d.fcst_mean12
    d['surprise_z'] = d.surprise / d.surprise.shift(1).rolling(36, min_periods=12).std()
    d['available_at'] = pd.to_datetime(d.release_date.dt.strftime('%Y-%m-%d') + ' ' + tm).dt.tz_localize('America/New_York')
    d.insert(0, 'transform', tf); d.insert(0, 'series', s); out.append(d)
    print(s, len(d), d.release_date.min().date(), d.release_date.max().date(), flush=True)
o = pd.concat(out, ignore_index=True)
o.to_parquet(R + 'macro_surprise_alfred_v1.parquet.part', index=False)
import os; os.replace(R + 'macro_surprise_alfred_v1.parquet.part', R + 'macro_surprise_alfred_v1.parquet')
print('rows', len(o))
