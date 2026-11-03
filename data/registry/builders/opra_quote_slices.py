#!/usr/bin/env python3
"""Cut OPRA NBBO quote windows via REST /v3/quotes/{opt_ticker} for a desk-supplied manifest.
Usage: opra_quote_slices.py MANIFEST.parquet NAME  -> /mnt/overflow/massive/opra_quotes_slices/NAME.parquet
Manifest columns: opt_ticker, date (YYYY-MM-DD), start_et, end_et (HH:MM, America/New_York); any extra columns are carried onto every row.
Output: manifest columns + sip_timestamp (int64 ns UTC), bid_price, bid_size, bid_exchange, ask_price, ask_size, ask_exchange, sequence_number.
Every window gets one SEED row (is_seed=True): the last quote before start_et on the same day, i.e. the NBBO standing at window open
(an illiquid leg can go the whole window without a quote change; measured 360/1556 reaction-day 15:45 windows in altdata_l1r10_flies).
Windows with neither a seed nor any in-window quote are listed in NAME.empty.parquet so a gap is visible, not silent."""
import sys,os,time,json,urllib.request,urllib.parse,pandas as pd
from concurrent.futures import ThreadPoolExecutor
R='/mnt/nas/data/code/forks/mcp_polygon'
KEY=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'/.env') if l.startswith(('MASSIVE_API_KEY=','POLYGON_API_KEY='))][0]
OUT='/mnt/overflow/massive/opra_quotes_slices/'
COLS=['is_seed','sip_timestamp','bid_price','bid_size','bid_exchange','ask_price','ask_size','ask_exchange','sequence_number']
def get(url):
    for i in range(5):
        try:
            with urllib.request.urlopen(url,timeout=60) as r:return json.load(r)
        except Exception as e:
            if i==4:raise
            time.sleep(2**i)
def one(row):
    tz='America/New_York'
    a=pd.Timestamp(f"{row['date']} {row['start_et']}",tz=tz).tz_convert('UTC');b=pd.Timestamp(f"{row['date']} {row['end_et']}",tz=tz).tz_convert('UTC')
    q={'timestamp.gte':a.strftime('%Y-%m-%dT%H:%M:%SZ'),'timestamp.lte':b.strftime('%Y-%m-%dT%H:%M:%SZ'),'order':'asc','sort':'timestamp','limit':50000}
    base=f"https://api.massive.com/v3/quotes/{urllib.parse.quote(row['opt_ticker'])}?"
    day0=pd.Timestamp(f"{row['date']} 04:00",tz=tz).tz_convert('UTC')
    sd=get(base+urllib.parse.urlencode({'timestamp.gte':day0.strftime('%Y-%m-%dT%H:%M:%SZ'),'timestamp.lt':q['timestamp.gte'],'order':'desc','sort':'timestamp','limit':1})+'&apiKey='+KEY).get('results') or []
    res=[dict(x,is_seed=True) for x in sd]
    url=base+urllib.parse.urlencode(q)
    while url:
        d=get(url+('&' if '?' in url else '?')+'apiKey='+KEY);res+=[dict(x,is_seed=False) for x in d.get('results') or []];url=d.get('next_url')
    return res
man=pd.read_parquet(sys.argv[1]);name=sys.argv[2];rows=man.to_dict('records')
with ThreadPoolExecutor(8) as ex:got=list(ex.map(one,rows))
parts=[];empty=[]
for r,res in zip(rows,got):
    if not res:empty.append(r);continue
    d=pd.DataFrame(res).reindex(columns=COLS)
    for k,v in r.items():d[k]=v
    parts.append(d)
os.makedirs(OUT,exist_ok=True)
out=pd.concat(parts,ignore_index=True)[list(man.columns)+COLS]
out.to_parquet(OUT+name+'.parquet.tmp',index=False);os.replace(OUT+name+'.parquet.tmp',OUT+name+'.parquet')
pd.DataFrame(empty,columns=man.columns).to_parquet(OUT+name+'.empty.parquet',index=False)
print('windows',len(rows),'with_any',len(parts),'empty',len(empty),'no_inwindow',int(sum(1 for g in got if g and all(x['is_seed'] for x in g))),'rows',len(out))
