"""NHC official tropical-cyclone forecasts AS ISSUED (ATCF a-decks, tech=OFCL) -> refdata/nhc_atcf_forecasts.parquet.
Source: ftp.nhc.noaa.gov/atcf/archive/<year>/a{al,ep,cp}NNYYYY.dat.gz for past seasons, atcf/aid_public/ for the current one.
One row per storm + init_time + tau: forecast position, max wind, MSLP, type, and 34/50/64-kt wind radii by quadrant (nm).
storm_id matches nhc_*_vintages.stormId (e.g. AL032015). available_at = init_time + 3h, which is NHC's advisory release for
the 00/06/12/18Z synoptic cycle; this is inferred from NHC convention, not measured per advisory. Intermediate (non-synoptic)
advisories carry the cycle's init_time. HURDAT2 is the post-season reanalysis; this file is what was forecast at the time.
Usage: nhc_atcf_forecasts.py [first_year] (default 2010). Past seasons are fetched once; the current season is refetched.
"""
import os, sys, io, gzip, re, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'nhc_atcf_forecasts.parquet'
B = 'https://ftp.nhc.noaa.gov/atcf/'
S = requests.Session()
NOW = pd.Timestamp.now(tz='UTC').floor('s')
COLS = ['basin', 'cy', 'init', 'technum', 'tech', 'tau', 'lat', 'lon', 'vmax_kt', 'mslp_mb', 'type', 'rad', 'windcode',
        'r_ne', 'r_se', 'r_sw', 'r_nw']


def get(url, binary=False):
    for _ in range(3):
        try:
            r = S.get(url, timeout=120)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content if binary else r.text
        except requests.RequestException:
            pass
    return None


def ll(s):
    s = s.str.strip()
    v = pd.to_numeric(s.str[:-1], errors='coerce') / 10
    return v.where(~s.str[-1].isin(['S', 'W']), -v)


def parse(raw):
    rows = [l.split(',') for l in gzip.decompress(raw).decode('latin-1').splitlines() if ', OFCL,' in l]
    if not rows:
        return None
    d = pd.DataFrame([[x.strip() for x in r[:17]] + [''] * (17 - len(r[:17])) for r in rows], columns=COLS)
    for c in ['tau', 'vmax_kt', 'mslp_mb', 'rad', 'r_ne', 'r_se', 'r_sw', 'r_nw']:
        d[c] = pd.to_numeric(d[c], errors='coerce')
    d['lat'], d['lon'] = ll(d.lat), ll(d.lon)
    d['init_time'] = pd.to_datetime(d.init, format='%Y%m%d%H', utc=True)
    d['storm_id'] = d.basin + d.cy.str.zfill(2) + d.init.str[:4]
    base = d.drop_duplicates(['storm_id', 'init_time', 'tau'])[['storm_id', 'basin', 'init_time', 'tau', 'lat', 'lon',
                                                               'vmax_kt', 'mslp_mb', 'type']]
    r = d[d.rad.isin([34, 50, 64])].drop_duplicates(['storm_id', 'init_time', 'tau', 'rad'])
    r = r.pivot_table(index=['storm_id', 'init_time', 'tau'], columns='rad', values=['r_ne', 'r_se', 'r_sw', 'r_nw'])
    r.columns = [f'{q}{int(k)}' for q, k in r.columns]
    return base.merge(r.reset_index(), on=['storm_id', 'init_time', 'tau'], how='left')


def files(year):
    url = f'{B}archive/{year}/' if year < NOW.year else f'{B}aid_public/'
    idx = get(url) or ''
    names = sorted(set(re.findall(rf'a(?:al|ep|cp)\d\d{year}\.dat\.gz', idx)))
    return [url + n for n in names]


first = int(sys.argv[1]) if len(sys.argv) > 1 else 2010
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
done = set(old.init_time.dt.year.unique()) - {NOW.year} if old is not None else set()
urls = [u for y in range(first, NOW.year + 1) if y not in done for u in files(y)]
with ThreadPoolExecutor(4) as ex:
    parts = [p for p in ex.map(lambda u: (lambda b: parse(b) if b else None)(get(u, True)), urls) if p is not None]
d = pd.concat(parts, ignore_index=True)
d['valid_time'] = d.init_time + pd.to_timedelta(d.tau, unit='h')
d['available_at'] = d.init_time + pd.Timedelta(hours=3)
d['captured_at'] = NOW
key = ['storm_id', 'init_time', 'tau']
x = pd.concat([old, d], ignore_index=True) if old is not None else d
x = x.drop_duplicates(key, keep='first').sort_values(key).reset_index(drop=True)
x.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('nhc_atcf_forecasts', len(x), 'new', len(d), 'files', len(urls), 'storms', x.storm_id.nunique(),
      x.init_time.min(), x.init_time.max(), flush=True)
