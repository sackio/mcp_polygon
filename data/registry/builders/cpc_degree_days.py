"""NOAA CPC weighted degree days (ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted) -> two refdata parquets.

cpc_degree_days_daily.parquet: REALIZED daily HDD/CDD, 1981+, by census division (1-9), CONUS and state, for weights
  Population (HDD+CDD), UtilityGas and Electricity (HDD only). normal_9120 = mean of the same series on the same month-day over
  1991-2020, derived here, not CPC's official normal. available_at: rows first seen within 7 days of their date carry the
  capture time (basis='captured'); older rows carry an estimate of date+3d 08:00Z (basis='est'), because CPC keeps no
  vintages. The file was modified 2026-10-26 08:07Z holding data through 10-23. Values are first-seen and never overwritten.
cpc_degree_day_forecasts.parquet: FORECAST vintages, NDFD-based daily HDD/CDD for days 0-6, issued daily since 2014.
  issued_at = 00Z of the issue date; available_at = issue date 15:00Z, measured from archive directory mtimes (15:00 every
  day sampled in 2018, 2024 and 2026). lead_days = target_date - issue date. Surprise = realized - forecast, joined on
  (kind, weight, region, target_date).
Usage: cpc_degree_days.py [realized|forecast|all] (default all). Incremental: a forecast issue date is fetched once.
"""
import os, sys, re, io, time, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT_D, OUT_F = R + 'cpc_degree_days_daily.parquet', R + 'cpc_degree_day_forecasts.parquet'
B = 'https://ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted/'
FILES = ['Population.Heating', 'Population.Cooling', 'UtilityGas.Heating', 'Electricity.Heating',
         'StatesCONUS.Heating', 'StatesCONUS.Cooling']
DIV = {'1': 'New England', '2': 'Middle Atlantic', '3': 'East North Central', '4': 'West North Central', '5': 'South Atlantic',
       '6': 'East South Central', '7': 'West South Central', '8': 'Mountain', '9': 'Pacific', 'CONUS': 'CONUS'}
S = requests.Session()
NOW = pd.Timestamp.now(tz='UTC').floor('s')


def get(url):
    for _ in range(3):
        try:
            r = S.get(url, timeout=60)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.text
        except requests.RequestException:
            pass
        time.sleep(5)
    return None


def parse(txt, f):
    lines = [l for l in txt.splitlines() if l.strip()]
    h = next(i for i, l in enumerate(lines) if l.startswith('Region|'))
    w = re.search(r'Weights:\s*(.+)', txt).group(1).strip().replace(' ', '')
    cols = lines[h].rstrip('|').split('|')
    d = pd.read_csv(io.StringIO('\n'.join(l.rstrip('|') for l in lines[h + 1:])), sep='|', header=None, names=cols,
                    dtype={'Region': str})
    d = d.drop(columns=[c for c in cols if not c.isdigit() and c != 'Region']).melt('Region', var_name='date')
    d['date'] = pd.to_datetime(d.date, format='%Y%m%d')
    d['kind'] = 'HDD' if f.endswith('Heating') else 'CDD'
    d['weight'] = w
    d['geo'] = 'state' if f.startswith('States') else 'census_division'
    d.loc[d.Region == 'CONUS', 'geo'] = 'conus'
    d['region_name'] = d.Region.map(DIV).fillna(d.Region)
    return d.rename(columns={'Region': 'region'}).dropna(subset=['value'])


def save(d, p, key):
    x = pd.concat([pd.read_parquet(p), d], ignore_index=True) if os.path.exists(p) else d
    x = x.drop_duplicates(key, keep='first').sort_values(key).reset_index(drop=True)
    x.to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
    return x


def normals(x):
    h = x[x.date.dt.year.between(1991, 2020)]
    md = h.date.dt.strftime('%m-%d')
    n = h.groupby(['kind', 'weight', 'region', md])['value'].mean().round(2).rename('normal_9120').reset_index()
    return n.rename(columns={'date': 'md'})


def realized():
    yrs = range(1981, NOW.year + 1)
    have = pd.read_parquet(OUT_D, columns=['date']).date.dt.year.max() if os.path.exists(OUT_D) else None
    if have:
        yrs = range(have - 1, NOW.year + 1)  # last two years cover year-end and late fills
    jobs = [(y, f) for y in yrs for f in FILES]
    with ThreadPoolExecutor(6) as ex:
        txt = list(ex.map(lambda j: get(f'{B}daily_data/{j[0]}/{j[1]}.txt'), jobs))
    d = pd.concat([parse(t, f) for t, (y, f) in zip(txt, jobs) if t], ignore_index=True)
    d['captured_at'] = NOW
    fresh = (NOW.tz_localize(None) - d.date) <= pd.Timedelta(days=7)
    d['available_at'] = (d.date + pd.Timedelta(days=3, hours=8)).dt.tz_localize('UTC')
    d.loc[fresh, 'available_at'] = NOW
    d['available_at_basis'] = fresh.map({True: 'captured', False: 'est'})
    key = ['kind', 'weight', 'region', 'date']
    x = save(d.drop(columns=[c for c in ['normal_9120'] if c in d]), OUT_D, key)
    n = normals(x)
    x = x.drop(columns='normal_9120', errors='ignore').assign(md=x.date.dt.strftime('%m-%d')).merge(
        n, on=['kind', 'weight', 'region', 'md'], how='left').drop(columns='md')
    x.to_parquet(OUT_D + '.part', index=False); os.replace(OUT_D + '.part', OUT_D)
    print('cpc_degree_days_daily', len(x), 'new', len(d), x.date.min().date(), x.date.max().date(),
          'regions', x.region.nunique(), flush=True)
    return n


def forecast(n):
    have = set()
    if os.path.exists(OUT_F):  # an issue date counts as done only when all 6 files landed
        h = pd.read_parquet(OUT_F, columns=['issue_date', 'kind', 'weight', 'geo'])
        h = h.assign(f=h.kind + h.weight + (h.geo == 'state').astype(str)).groupby('issue_date').f.nunique()
        have = set(h[h == len(FILES)].index.strftime('%Y%m%d'))
    days = [d for d in pd.date_range('2014-01-01', NOW.tz_localize(None).normalize()) if d.strftime('%Y%m%d') not in have]
    jobs = [(d, f) for d in days for f in FILES]
    with ThreadPoolExecutor(3) as ex:
        txt = list(ex.map(lambda j: get(f'{B}daily_forecasts_7day/{j[0]:%Y/%m/%d}/{j[1]}.txt'), jobs))
    parts = []
    for t, (day, f) in zip(txt, jobs):
        if not t or 'Region|' not in t:
            continue
        p = parse(t, f)
        m = re.search(r'Issued (\d{4})UTC (\d{8})', t)
        p['issue_date'] = pd.to_datetime(m.group(2)) if m else day
        parts.append(p)
    if not parts:
        print('cpc_degree_day_forecasts no new issues', flush=True); return
    d = pd.concat(parts, ignore_index=True).rename(columns={'date': 'target_date'})
    d['issued_at'] = d.issue_date.dt.tz_localize('UTC')
    d['available_at'] = d.issued_at + pd.Timedelta(hours=15)
    d['lead_days'] = (d.target_date - d.issue_date).dt.days
    d['captured_at'] = NOW
    d = d.assign(md=d.target_date.dt.strftime('%m-%d')).merge(n, on=['kind', 'weight', 'region', 'md'], how='left').drop(columns='md')
    x = save(d, OUT_F, ['kind', 'weight', 'region', 'issue_date', 'target_date'])
    print('cpc_degree_day_forecasts', len(x), 'new', len(d), 'issues', x.issue_date.nunique(), x.issue_date.min().date(),
          x.issue_date.max().date(), 'missing_days', len(days) - d.issue_date.nunique(), flush=True)


if __name__ == '__main__':
    m = sys.argv[1] if len(sys.argv) > 1 else 'all'
    n = realized() if m in ('realized', 'all') else normals(pd.read_parquet(OUT_D))
    if m in ('forecast', 'all'):
        forecast(n)
