"""stock_splits_calendar_v1: Massive /v3/reference/splits with execution_date in [today-10 cal days, today+21 cal days]
(covers today-5 sessions .. today+10 sessions). Columns ticker, execution_date, split_from, split_to, adjustment_type,
fetched_at (UTC). Overwritten whole each run; weekdays 06:30 ET via cron. For thread-tradedesk-15's live entry guard."""
import os, re, datetime as dt, requests, pandas as pd

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_splits_calendar_v1.parquet'
K = re.search(r'^POLYGON_API_KEY=(\S+)', open('/mnt/nas/data/code/forks/mcp_polygon/.env').read(), re.M).group(1).strip('"\'')
t = dt.date.today()
url, p, rows = 'https://api.massive.com/v3/reference/splits', {'execution_date.gte': str(t - dt.timedelta(days=10)),
                'execution_date.lte': str(t + dt.timedelta(days=21)), 'limit': 1000, 'apiKey': K}, []
while url:
    r = requests.get(url, params=p, timeout=60); r.raise_for_status(); j = r.json()
    rows += j.get('results', []); url = j.get('next_url'); p = {'apiKey': K}
d = pd.DataFrame(rows)
if 'adjustment_type' not in d:  # older payloads: infer from the ratio (stock_dividend not distinguishable then)
    d['adjustment_type'] = None
inf = (d.split_to > d.split_from).map({True: 'forward_split', False: 'reverse_split'})
d['adjustment_type'] = d['adjustment_type'].fillna(inf)
d = d[['ticker', 'execution_date', 'split_from', 'split_to', 'adjustment_type']].drop_duplicates()
d['fetched_at'] = pd.Timestamp.now(tz='UTC')
assert len(d) > 0, 'empty splits window'
d.sort_values(['execution_date', 'ticker']).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('splits_calendar', len(d), d.execution_date.min(), d.execution_date.max(), d.adjustment_type.value_counts().to_dict())
