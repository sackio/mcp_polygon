"""macro_surprise_alfred: free point-in-time macro "surprise" proxy from ALFRED first-release vintages (quantum-navigator 11-09,
Ben #quantum-navigator 18:03: free sources only). No street consensus exists for free, so the expectation is a naive PIT forecast:
mean of the previous 12 FIRST-PRINT values of the same transform, using only releases strictly before this one.
Per series and reference period: first_print = the transform computed entirely inside the first-release vintage (e.g. CPI m/m % =
first-release level(m) / level(m-1) as known on that same vintage date). surprise = first_print - fcst_mean12; surprise_z =
surprise / std of the previous 36 surprises (min 12). available_at = release date (ALFRED realtime_start) at the agency's usual
release time ET (S below, cited in SRC), moved per row to the Benzinga headline time where that came >10 min later (gate()). Revisions are NOT used: every number is what was knowable then.
Rows are ordered by (release_date, ref_date), a full order: ordered by release_date alone, rows released together (old first vintages, the
post-shutdown releases) changed places from run to run, and with them fcst_mean12, surprise and surprise_z (12-07..12-24: 8,262 versions
of 4,440 rows, no first print changed). plan:P20
avail_basis / computed_at (label()): history = held at our first capture, 2026-12-07T00:30:25Z, served at available_at (its inputs, the first
prints, were public then); live = computed by the daily run, served from computed_at. A value that changes later is a new row version, live.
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


OUT = R + 'macro_surprise_alfred_v1.parquet'
SNAP = R + '_snapshots/macro_surprise_alfred_v1/'
HISTORY_AT = pd.Timestamp('2026-12-07T00:30:25Z')


def first_held(k):
    """One time, when the file has no labels yet: when each row was first in a capture (capture log), HISTORY_AT for the first one."""
    c = pd.read_csv(SNAP + '_captures.tsv', sep='\t'); seen = {}
    for at, f in zip(pd.to_datetime(c.capture_at, utc=True), c.file):
        for t in pd.read_parquet(SNAP + f, columns=k).itertuples(index=False, name=None): seen.setdefault(t, at)
    o = pd.DataFrame(list(seen), columns=k); o['computed_at'] = pd.DatetimeIndex(list(seen.values()))
    if o.computed_at.min() != HISTORY_AT: raise SystemExit(f'REFUSED: first capture {o.computed_at.min()} is not {HISTORY_AT}')
    return o.assign(avail_basis=np.where(o.computed_at == HISTORY_AT, 'history', 'live'))


def label(o, old, now):
    """computed_at = when this row's values were first computed, carried while they are unchanged; else now, live."""
    k = ['series', 'transform', 'ref_date']; o = o.reset_index(drop=True)
    if 'computed_at' not in old:   # labels start here: by key alone, the values are restated once in the fixed order
        m = o[k].merge(first_held(k), on=k, how='left', validate='1:1'); same = m.computed_at.notna()
    else:
        v = [c for c in o.columns if c not in k]
        m = o[k].merge(old, on=k, how='left', validate='1:1'); same = m.computed_at.notna()
        for c in v: same &= (o[c] == m[c]) | (o[c].isna() & m[c].isna())
        gone = len(old) - int(m.computed_at.notna().sum())
        if gone: raise SystemExit(f'REFUSED: {gone} rows of the last file are missing from this pull; the file is left as it was')
    return o.assign(avail_basis=m.avail_basis.where(same, 'live'), computed_at=pd.DatetimeIndex(m.computed_at.where(same, now)).as_unit('ns'))


def write(o, old):
    o = label(o, old, pd.Timestamp.now(tz='UTC').floor('s'))
    o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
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
    if 'computed_at' not in o: raise SystemExit('REFUSED: run the full pull once first, it writes the labels')
    o = write(gate(o.drop(columns=[c for c in ('headline_at', 'gate_basis', 'schedule_source', 'schedule_at', 'avail_basis', 'computed_at') if c in o])), o)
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
    d = pd.DataFrame(rows, columns=['ref_date', 'release_date', 'first_print']).sort_values(['release_date', 'ref_date']).reset_index(drop=True)
    d['fcst_mean12'] = d.first_print.shift(1).rolling(12, min_periods=12).mean()
    d['surprise'] = d.first_print - d.fcst_mean12
    d['surprise_z'] = d.surprise / d.surprise.shift(1).rolling(36, min_periods=12).std()
    d['available_at'] = pd.to_datetime(d.release_date.dt.strftime('%Y-%m-%d') + ' ' + tm).dt.tz_localize('America/New_York')
    d.insert(0, 'transform', tf); d.insert(0, 'series', s); out.append(d)
    print(s, len(d), d.release_date.min().date(), d.release_date.max().date(), flush=True)
o = write(gate(pd.concat(out, ignore_index=True)), pd.read_parquet(OUT))
print('rows', len(o), o.avail_basis.value_counts().to_dict())
