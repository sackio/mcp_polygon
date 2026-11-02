#!/usr/bin/env python3
"""spy_total_return_v1 (thread-tradedesk-13, commodities: equity leg of the 1993-2004 levered-beta replay). Spliced at 1999-11-01:
  1993-01..1999-10  MONTHLY, month-end: Ken French Mkt-RF + RF (CRSP value-weighted US market total return, NOT the S&P 500, NOT SPY),
                    chained into a level and scaled so the chain's 1999-11 month-end equals SPY's AV adjusted close on 1999-11-30.
  1999-11-01..      DAILY: Alpha Vantage TIME_SERIES_DAILY_ADJUSTED SPY adjusted_close (split + dividend adjusted; AV's history starts here).
Columns: date, close_tr, freq (M|D), source. AV key: ALPHAVANTAGE_API_KEY in this repo's .env, never printed.
-> refdata/spy_total_return_v1.parquet.  usage: spy_total_return.py
"""
import io, os, sys, zipfile, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; OUT = ROOT + 'data/refdata/spy_total_return_v1.parquet'
FF = 'https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_CSV.zip'
SPLICE = pd.Timestamp('1999-11-01')


def av():
    k = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.startswith('ALPHAVANTAGE_API_KEY=')][0]
    r = requests.get('https://www.alphavantage.co/query', timeout=120, params=dict(function='TIME_SERIES_DAILY_ADJUSTED', symbol='SPY',
                     outputsize='full', datatype='csv', apikey=k))
    d = pd.read_csv(io.StringIO(r.text))
    if 'adjusted_close' not in d: raise RuntimeError('alphavantage: ' + r.text[:200])
    d = d.rename(columns={'timestamp': 'date', 'adjusted_close': 'close_tr'}); d['date'] = pd.to_datetime(d.date)
    return d[['date', 'close_tr']].sort_values('date').assign(freq='D', source='Alpha Vantage TIME_SERIES_DAILY_ADJUSTED SPY adjusted_close')


def french(anchor):
    t = zipfile.ZipFile(io.BytesIO(requests.get(FF, timeout=120).content)).read('F-F_Research_Data_Factors.csv').decode('latin-1')
    rows = []
    for l in t.splitlines():  # the monthly block comes first; the annual block has 4-digit years and is skipped
        p = [x.strip() for x in l.split(',')]
        if len(p) == 5 and len(p[0]) == 6 and p[0].isdigit(): rows.append((p[0], float(p[1]) + float(p[4])))
    m = pd.DataFrame(rows, columns=['ym', 'r']).drop_duplicates('ym')
    m['date'] = pd.to_datetime(m.ym, format='%Y%m') + pd.offsets.MonthEnd(0)
    m = m[(m.date >= '1992-12-31') & (m.date <= '1999-11-30')].reset_index(drop=True)
    lvl = (1 + m.r / 100).cumprod(); m['close_tr'] = lvl / lvl.iloc[-1] * anchor  # 1999-11 chain level == SPY adj close 1999-11-30
    return m[m.date < SPLICE][['date', 'close_tr']].assign(freq='M', source='Ken French Mkt-RF+RF (CRSP VW total return), scaled to SPY')


if __name__ == '__main__':
    a = av()
    nov = a[(a.date >= '1999-11-01') & (a.date <= '1999-11-30')].close_tr.iloc[-1]
    d = pd.concat([french(nov), a[a.date >= SPLICE]]).sort_values('date').reset_index(drop=True)
    d.to_parquet(OUT, index=False)
    print('rows', len(d), d.groupby('freq').date.agg(['min', 'max', 'count']).to_string())
