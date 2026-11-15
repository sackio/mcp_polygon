"""Hourly UTC OHLCV for X:BTC-USD X:ETH-USD X:SOL-USD X:LTC-USD X:XRP-USD from the raw minute lane (/mnt/store/zpolygon/global_crypto/minute_aggs_v1) -> refdata/crypto_usd_1h.parquet.
Cols: ticker, hour (UTC, hour START), open (first minute's open), high, low, close (last minute's close), volume, transactions, n_minutes (minutes with a trade, 1..60). Hours with no trade are ABSENT (no forward fill). Hour stamp = bar start; a bar is complete at hour+1h.
Vendor minute bars are sparse (only minutes with trades); no bad-print filtering is applied here. Incremental: re-reads the last 3 UTC days, replaces them; first run = whole lane (2013-11+). Env FULL=1 forces a full rebuild.
Complete UTC days only (today excluded)."""
import os,sys,glob,datetime as dt,pandas as pd,pyarrow.dataset as ds
from concurrent.futures import ProcessPoolExecutor
B='/mnt/store/zpolygon/global_crypto/minute_aggs_v1/'
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/crypto_usd_1h.parquet'
T=['X:BTC-USD','X:ETH-USD','X:SOL-USD','X:LTC-USD','X:XRP-USD']
def day(d):
    f=f'{B}{d:%Y}/{d:%m}/{d:%Y-%m-%d}.parquet'
    if not os.path.exists(f):return None
    t=ds.dataset(f).to_table(filter=ds.field('ticker').isin(T)).to_pandas()
    if t.empty:return None
    t['ts']=pd.to_datetime(t.window_start,unit='ns',utc=True);t=t.sort_values(['ticker','ts'])
    t['hour']=t.ts.dt.floor('h')
    g=t.groupby(['ticker','hour'])
    r=g.agg(open=('open','first'),high=('high','max'),low=('low','min'),close=('close','last'),volume=('volume','sum'),transactions=('transactions','sum'),n_minutes=('ts','size')).reset_index()
    return r
if __name__=='__main__':
    today=dt.datetime.now(dt.timezone.utc).date()
    old=None if os.environ.get('FULL') or not os.path.exists(O) else pd.read_parquet(O)
    start=dt.date(2013,11,1) if old is None else (old.hour.max().date()-dt.timedelta(days=3))
    days=[start+dt.timedelta(n) for n in range((today-start).days)]
    with ProcessPoolExecutor(3) as ex:rs=[r for r in ex.map(day,days,chunksize=8) if r is not None]
    new=pd.concat(rs,ignore_index=True)
    if old is not None:old=old[old.hour<pd.Timestamp(start,tz='UTC')];new=pd.concat([old,new],ignore_index=True)
    new=new.sort_values(['ticker','hour']).reset_index(drop=True)
    new.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
    for t,g in new.groupby('ticker'):
        full=pd.date_range(g.hour.min(),g.hour.max(),freq='h');print(t,g.hour.min(),g.hour.max(),len(g),'missing hours',len(full)-len(g),flush=True)
    # LEGACY CUT (quantum-data 11-15, navigator 02:16): refdata/crypto_btcusd_1h_from_minutes.parquet was a one-off build
    # (2026-10-09, no builder), so it froze at 2026-10-08 23:00 and books topping up from it got 0 days. Same bars as
    # X:BTC-USD here (first rows identical); written from this file every run, legacy column names ts/minutes.
    L=os.path.join(os.path.dirname(O),'crypto_btcusd_1h_from_minutes.parquet')
    b=new[new.ticker=='X:BTC-USD'].drop(columns='ticker').rename(columns={'hour':'ts','n_minutes':'minutes'}).reset_index(drop=True)
    b.to_parquet(L+'.tmp',index=False);os.replace(L+'.tmp',L);print('legacy',L,len(b),'last',b.ts.max(),flush=True)
