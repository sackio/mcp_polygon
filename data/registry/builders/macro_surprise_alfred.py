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
first_print = the figure as published (quantum-navigator 4e568d55, plan:P20): the agencies announce m/m % and the unemployment rate to one
decimal, payrolls and housing starts in thousands, claims in units; ALFRED's unrounded value is first_print_alfred. The forecast and surprise
terms use the published figures too, so live and history compare like with like.
print_source: benzinga = the headline number we captured live, before FRED has posted it (with_benzinga()); alfred = ALFRED holds it. When
ALFRED posts, its rounded value replaces the headline's as a new version. Industrial production is never taken from a headline.
--benzinga: no FRED pull; the last file's ALFRED rows plus the headline numbers that landed since. Seconds, for the minutes after a release.
Source: apis gateway fred-economic-data allVintages=true (header secret from apis/jobs-api/.env.secret, never printed).
Output refdata/macro_surprise_alfred_v1.parquet. Usage: macro_surprise_alfred.py [--benzinga]"""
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
DP = {s: 0 if s in ('ICSA', 'PAYEMS', 'HOUST') else 1 for s in S}   # decimals of the published figure, in this table's units
# series: (series_id in econ_numbers_benzinga_v1, its units per unit here)
BZ = {'CPIAUCSL': ('US.CPI_MOM', 1), 'CPILFESL': ('US.CORE_CPI_MOM', 1), 'PPIFIS': ('US.PPI_MOM', 1), 'RSAFS': ('US.RETAIL_SALES_MOM', 1),
      'ICSA': ('US.INITIAL_CLAIMS', 1), 'HOUST': ('US.HOUSING_STARTS', 1000), 'PCEPILFE': ('US.CORE_PCE_MOM', 1),
      'DGORDER': ('US.DURABLE_GOODS_MOM', 1), 'UNRATE': ('US.UNEMPLOYMENT', 1), 'PAYEMS': ('US.NFP', 1000)}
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


def published(s, v):
    """v rounded half away from zero to the published decimals; the epsilon keeps 0.05 stored as 0.04999999999 a tie."""
    k = 10 ** DP[s]; r = np.sign(v) * np.floor(np.abs(v) * k + 0.5 + 1e-9) / k
    return r + 0.0   # -0.0 -> 0.0


def with_benzinga(d, s, econ, held):
    """d (one series, ALFRED rows) plus at most one new row: the next reference period, from a headline we captured live. Taken only if the
    headline came within an hour of the release time, names the expected month (claims: the week ended 3 to 8 days before) and every such headline
    that day gives one number; otherwise nothing is added and the row comes with ALFRED. A headline row the last file already holds (held)
    stays as it was written until ALFRED has that period, whatever headlines come after it."""
    if s not in BZ or d.empty: return d
    held = held[~held.ref_date.isin(d.ref_date)]
    if len(held): d = pd.concat([d, held], ignore_index=True)
    sid, unit = BZ[s]; last = d.ref_date.max(); ref = last + (pd.Timedelta(days=7) if s == 'ICSA' else pd.DateOffset(months=1))
    z = econ[(econ.series_id == sid) & (econ.source == 'firstseen') & econ.actual.notna() & ~econ.revision.astype(bool) & ~econ.rumor.astype(bool)]
    et = z.published_at.dt.tz_convert('America/New_York').dt.tz_localize(None); day = et.dt.normalize(); late = et - (day + pd.Timedelta(S[s][1] + ':00'))
    z = z.assign(day=day)[(late >= pd.Timedelta(0)) & (late <= pd.Timedelta(hours=1)) & (day > d.release_date.max())]
    if s == 'ICSA': z = z[(z.day - ref).dt.days.between(3, 8)]
    else: z = z[(z.period.fillna('').str.strip().str[:3].str.lower() == ref.strftime('%b').lower()) & (z.day > ref) & (z.day < ref + pd.DateOffset(months=4))]
    if z.empty: return d
    z = z[z.day == z.day.min()]
    if z.actual.nunique() != 1: print('benzinga', s, ref.date(), 'headlines disagree', sorted(z.actual.unique()), 'waiting for ALFRED', flush=True); return d
    return pd.concat([d, pd.DataFrame({'ref_date': [ref], 'release_date': [z.day.iloc[0]], 'first_print_alfred': [np.nan],
                                       'first_print': [published(s, z.actual.iloc[0] / unit)], 'print_source': ['benzinga']})], ignore_index=True)


def finish(d, s):
    """forecast, surprise and the schedule time of one series, from its published figures."""
    d = d.sort_values(['release_date', 'ref_date']).reset_index(drop=True)
    d['fcst_mean12'] = d.first_print.shift(1).rolling(12, min_periods=12).mean()
    d['surprise'] = d.first_print - d.fcst_mean12
    d['surprise_z'] = d.surprise / d.surprise.shift(1).rolling(36, min_periods=12).std()
    d['available_at'] = pd.to_datetime(d.release_date.dt.strftime('%Y-%m-%d') + ' ' + S[s][1]).dt.tz_localize('America/New_York')
    d.insert(0, 'transform', S[s][0]); d.insert(0, 'series', s)
    return d


def econ_rows():
    return pd.read_parquet(ECON, columns=['published_at', 'series_id', 'source', 'actual', 'period', 'revision', 'rumor'])


OUT = R + 'macro_surprise_alfred_v1.parquet'


def label(o, old, now):
    """computed_at = when this row's values were first computed, carried while they are unchanged; else now, live."""
    k = ['series', 'transform', 'ref_date']; o = o.reset_index(drop=True)
    if 'first_print_alfred' not in old:   # published figures start here: labels carried by key, the values are restated once
        m = o[k].merge(old[k + ['avail_basis', 'computed_at']], on=k, how='left', validate='1:1'); same = m.computed_at.notna()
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
C = ['ref_date', 'release_date', 'first_print_alfred', 'first_print', 'print_source']
if '--regate' in sys.argv: sys.exit('--regate is gone: --benzinga re-gates too, without pulling FRED')
old = pd.read_parquet(OUT); econ = econ_rows(); out = []
if 'computed_at' not in old: sys.exit(f'REFUSED: {OUT} has no computed_at, so it is not the last file written (first captured with it 2026-12-27T02:37:30Z)')
if '--benzinga' in sys.argv and 'first_print_alfred' not in old: sys.exit('REFUSED: run the full pull once first, it writes the published figures')
for s, (tf, tm) in S.items():
    held = old[(old.series == s) & (old.print_source == 'benzinga')][C] if 'print_source' in old else old.iloc[:0].reindex(columns=C)
    if '--benzinga' in sys.argv: d = old[(old.series == s) & (old.print_source == 'alfred')][C].reset_index(drop=True)
    else:
        x = pull(s); first = x.sort_values('rs').groupby('date').head(1).sort_values('date'); rows = []
        for _, f in first.iterrows():
            v = f.value
            if tf != 'level':   # previous period's level as known on the SAME vintage date
                p = x[(x.date < f.date) & (x.rs <= f.rs) & (x.re > f.rs)].sort_values('date').tail(1)
                if p.empty: continue
                v = (f.value / p.value.iloc[0] - 1) * 100 if tf == 'pct' else f.value - p.value.iloc[0]
            rows.append((f.date, f.rs, v))
        d = pd.DataFrame(rows, columns=C[:3]); d['first_print'] = published(s, d.first_print_alfred); d['print_source'] = 'alfred'
    d = finish(with_benzinga(d, s, econ, held), s); out.append(d)
    print(s, len(d), d.release_date.min().date(), d.release_date.max().date(), d.print_source.iloc[-1], flush=True)
o = write(gate(pd.concat(out, ignore_index=True)), old)
print('rows', len(o), o.avail_basis.value_counts().to_dict(), o.print_source.value_counts().to_dict())
