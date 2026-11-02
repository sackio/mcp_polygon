#!/usr/bin/env python3
"""gold_usd_spot_v1 (thread-tradedesk-13, commodities: splice before GLD 2004-11). One table, two sources, spliced at 2011-06-01:
  1960-01..2011-05  World Bank CMO 'Pink Sheet' monthly gold, $/troy oz = MONTHLY AVERAGE of the daily London PM fix (99.5% fine).
                    One row per month, dated the month's last calendar day. NOT a month-end print.
  2011-06..         Alpha Vantage GOLD_SILVER_HISTORY symbol=GOLD interval=daily return_full_data (spot, fixing time undocumented).
Columns: date, price_usd, freq (M|D), source, fixing. AV key: ALPHAVANTAGE_API_KEY in this repo's .env, never printed.
-> refdata/gold_usd_spot_v1.parquet.  usage: gold_usd_spot.py
"""
import io, os, sys, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; OUT = ROOT + 'data/refdata/gold_usd_spot_v1.parquet'
WB = 'https://thedocs.worldbank.org/en/doc/18675f1d1639c7a34d463f59263ba0a2-0050012025/related/CMO-Historical-Data-Monthly.xlsx'
SPLICE = pd.Timestamp('2011-06-01')


def worldbank():
    r = requests.get(WB, timeout=120, headers={'User-Agent': 'Mozilla/5.0'}); r.raise_for_status()
    x = pd.read_excel(io.BytesIO(r.content), 'Monthly Prices', header=None)
    col = [j for j, v in enumerate(x.iloc[4].tolist()) if str(v).strip() == 'Gold'][0]
    d = x.iloc[6:, [0, col]].dropna(); d.columns = ['m', 'price_usd']
    d = d[d.m.astype(str).str.match(r'^\d{4}M\d{2}$')]
    d['date'] = pd.to_datetime(d.m.str.replace('M', '-') + '-01') + pd.offsets.MonthEnd(0)
    d['price_usd'] = pd.to_numeric(d.price_usd, errors='coerce')
    d = d.dropna(subset=['price_usd'])[lambda z: z.date < SPLICE]
    return d.assign(freq='M', source='World Bank CMO Pink Sheet',
                    fixing='monthly average of daily London PM fix (15:00 London)')[['date', 'price_usd', 'freq', 'source', 'fixing']]


def alphavantage():
    k = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.startswith('ALPHAVANTAGE_API_KEY=')][0]
    r = requests.get('https://www.alphavantage.co/query', timeout=120, params=dict(function='GOLD_SILVER_HISTORY', symbol='GOLD',
                     interval='daily', return_full_data='true', datatype='csv', apikey=k))
    d = pd.read_csv(io.StringIO(r.text))
    if 'price' not in d: raise RuntimeError('alphavantage: ' + r.text[:200])
    d = d.rename(columns={'price': 'price_usd'}); d['date'] = pd.to_datetime(d.date)
    return d[d.date >= SPLICE].assign(freq='D', source='Alpha Vantage GOLD_SILVER_HISTORY',
                                      fixing='daily spot, fixing time undocumented')[['date', 'price_usd', 'freq', 'source', 'fixing']]


if __name__ == '__main__':
    d = pd.concat([worldbank(), alphavantage()]).sort_values('date').reset_index(drop=True)
    d.to_parquet(OUT, index=False)
    print('rows', len(d), d.groupby('freq').date.agg(['min', 'max', 'count']).to_string())
