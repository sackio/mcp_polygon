#!/usr/bin/env python3
"""crypto_fng: alternative.me Crypto Fear & Greed index -> refdata/crypto_fng_alternative_me.parquet (date 'YYYY-MM-DD', value, value_classification).
The file had no writer and froze at 2026-10-10 (tradedesk.macro 11-28). Append-only: dates after the newest stored date are added;
stored rows are never rewritten (a vendor change to a stored date is printed as RESTATED, not applied). Value for D is published at
D 00:00 UTC; the catalog as-of rule (period, daily) makes it visible at D+1 00:00 ET. Public API, no key. Usage: crypto_fng.py"""
import json, os, urllib.request
import pandas as pd
P = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/crypto_fng_alternative_me.parquet'
j = json.load(urllib.request.urlopen(urllib.request.Request('https://api.alternative.me/fng/?limit=0&format=json', headers={'User-Agent': 'refdata-fetch'}), timeout=60))
if (j.get('metadata') or {}).get('error'): raise SystemExit('alternative.me error: %s' % j['metadata']['error'])
n = pd.DataFrame([{'date': pd.Timestamp(int(r['timestamp']), unit='s', tz='UTC').strftime('%Y-%m-%d'), 'value': int(r['value']),
                   'value_classification': r['value_classification']} for r in j['data']]).drop_duplicates('date').sort_values('date')
o = pd.read_parquet(P)
both = o.merge(n, on='date', suffixes=('', '_new'))
rs = both[(both.value != both.value_new) | (both.value_classification != both.value_classification_new)]
if len(rs): print('RESTATED (not applied)', len(rs), rs.date.tolist()[:10])
add = n[n.date > o.date.max()]
if add.empty: print('crypto_fng: nothing new; newest', o.date.max()); raise SystemExit(0)
d = pd.concat([o, add[o.columns]], ignore_index=True)
d['value'] = d['value'].astype('int64')
d.to_parquet(P + '.part', index=False); os.replace(P + '.part', P)
print('crypto_fng: +%d rows %s..%s, total %d' % (len(add), add.date.min(), add.date.max(), len(d)))
