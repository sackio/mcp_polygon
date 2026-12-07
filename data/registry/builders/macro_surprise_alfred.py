"""macro_surprise_alfred: free point-in-time macro "surprise" proxy from ALFRED first-release vintages (quantum-navigator 11-09,
Ben #quantum-navigator 18:03: free sources only). No street consensus exists for free, so the expectation is a naive PIT forecast:
mean of the previous 12 FIRST-PRINT values of the same transform, using only releases strictly before this one.
Per series and reference period: first_print = the transform computed entirely inside the first-release vintage (e.g. CPI m/m % =
first-release level(m) / level(m-1) as known on that same vintage date). surprise = first_print - fcst_mean12; surprise_z =
surprise / std of the previous 36 surprises (min 12). available_at = release date (ALFRED realtime_start) at the agency's usual
release time ET (S below, cited in SRC), moved per row to the Benzinga headline time where that came >10 min later (gate()). Revisions are NOT used: every number is what was knowable then.
Source: apis gateway fred-economic-data allVintages=true (header secret from apis/jobs-api/.env.secret, never printed).
Output refdata/macro_surprise_alfred_v1.parquet. Usage: macro_surprise_alfred.py"""
import re, json, urllib.request, numpy as np, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
K = re.search(r'=\s*(\S+)', open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1)
# series: (transform, release time ET)  pct = m/m %, diff = level change, level = the level itself
S = {'CPIAUCSL': ('pct', '08:30'), 'CPILFESL': ('pct', '08:30'), 'PAYEMS': ('diff', '08:30'), 'UNRATE': ('level', '08:30'),
     'ICSA': ('level', '08:30'), 'RSAFS': ('pct', '08:30'), 'INDPRO': ('pct', '09:15'), 'PPIFIS': ('pct', '08:30'),
     'HOUST': ('level', '08:30'), 'PCEPILFE': ('pct', '08:30'), 'DGORDER': ('pct', '08:30')}
# Per-row gate (quantum-reviewer@0190e6d): schedule = release date at REL time ET (cited per series below). Where a Benzinga
# "econ #s" headline for the series exists on the release date (econ_numbers_benzinga_v1): headline <= schedule + 10 min -> the
# schedule; headline later than that -> the headline time (the schedule was wrong that day: delayed or post-shutdown releases);
# no headline -> the schedule, gate_basis 'schedule (modelled)'.
SRC = {'CPIAUCSL': 'BLS CPI release 08:30 ET', 'CPILFESL': 'BLS CPI release 08:30 ET', 'PAYEMS': 'BLS Employment Situation 08:30 ET',
       'UNRATE': 'BLS Employment Situation 08:30 ET', 'ICSA': 'DOL Unemployment Insurance Weekly Claims 08:30 ET',
       'RSAFS': 'Census Advance Monthly Retail Trade 08:30 ET', 'INDPRO': 'Fed G.17 Industrial Production 09:15 ET',
       'PPIFIS': 'BLS PPI release 08:30 ET', 'HOUST': 'Census New Residential Construction 08:30 ET',
       'PCEPILFE': 'BEA Personal Income and Outlays 08:30 ET', 'DGORDER': 'Census Advance Durable Goods 08:30 ET'}
HL = {'CPIAUCSL': r'\bcpi\b|consumer price', 'CPILFESL': r'core (?:cpi|consumer price)|cpi.*(?:core|ex[- ]food)', 'PAYEMS': r'non.?farm payroll',
      'UNRATE': r'(?<!u6 )(?<!u-6 )unemployment rate', 'ICSA': r'initial (?:jobless )?claims|^jobless claims',
      'RSAFS': r'^(?:usa |us |u\.s\. )?(?:advance )?retail sales', 'INDPRO': r'industrial production', 'PPIFIS': r'\bppi\b|producer price',
      'HOUST': r'housing starts', 'PCEPILFE': r'core pce|pce.*core|core personal consumption', 'DGORDER': r'durable goods'}
ECON = R + 'econ_numbers_benzinga_v1/econ_numbers_benzinga_v1.parquet'


def gate(o):
    z = pd.read_parquet(ECON, columns=['published_at', 'metric', 'country', 'rumor'])
    z = z[(z.country.isna() | (z.country == 'US')) & z.metric.notna() & ~z.rumor]
    z['d'] = z.published_at.dt.tz_convert('America/New_York').dt.strftime('%Y-%m-%d'); mt = z.metric.str.lower()
    sched = o.available_at.dt.tz_convert('UTC'); rd = o.release_date.dt.strftime('%Y-%m-%d')
    hl = pd.Series(pd.NaT, index=o.index, dtype='datetime64[ns, UTC]')
    for s, rx in HL.items():
        first = z[mt.str.contains(rx)].sort_values('published_at').groupby('d').published_at.first()
        i = o.series == s; hl[i] = rd[i].map(first)
    late = hl.notna() & (hl > sched + pd.Timedelta(minutes=10))
    o['schedule_at'] = o.available_at
    o['headline_at'] = hl
    o['available_at'] = sched.where(~late, hl).dt.tz_convert('America/New_York')
    o['gate_basis'] = np.where(late, 'headline (schedule +10 min passed)', np.where(hl.notna(), 'schedule (headline within 10 min)', 'schedule (modelled)'))
    o['schedule_source'] = o.series.map(SRC)
    return o


def pull(s):
    b = {'seriesIds': s, 'allVintages': True, 'maxItems': 1000000}
    r = json.loads(urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:8091/fred-economic-data/run', json.dumps(b).encode(),
        {'Content-Type': 'application/json', 'X-RapidAPI-Proxy-Secret': K}), timeout=600).read())
    x = pd.DataFrame(r['items'] if isinstance(r, dict) and 'items' in r else r)
    x = x[x.value.notna()]
    return x.assign(date=pd.to_datetime(x.date), rs=pd.to_datetime(x.realtimeStart), re=pd.to_datetime(x.realtimeEnd.replace('9999-12-31', '2262-01-01')))
import sys, os
if '--regate' in sys.argv:   # re-gate the existing file without pulling FRED
    o = pd.read_parquet(R + 'macro_surprise_alfred_v1.parquet')
    o['available_at'] = o.get('schedule_at', o.available_at)
    o = gate(o.drop(columns=[c for c in ('headline_at', 'gate_basis', 'schedule_source', 'schedule_at') if c in o]))
    o.to_parquet(R + 'macro_surprise_alfred_v1.parquet.part', index=False); os.replace(R + 'macro_surprise_alfred_v1.parquet.part', R + 'macro_surprise_alfred_v1.parquet')
    print('regated', len(o), o.gate_basis.value_counts().to_dict()); sys.exit(0)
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
o = gate(pd.concat(out, ignore_index=True))
o.to_parquet(R + 'macro_surprise_alfred_v1.parquet.part', index=False)
import os; os.replace(R + 'macro_surprise_alfred_v1.parquet.part', R + 'macro_surprise_alfred_v1.parquet')
print('rows', len(o))
