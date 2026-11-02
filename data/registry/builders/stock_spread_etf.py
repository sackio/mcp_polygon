"""Per-ticker daily quoted half-spread (bps) for a FIXED ETF list (tradedesk international universe.txt, 50 tickers) -> refdata/stock_spread_etf_daily_v1.parquet (shards in refdata/_shards_stock_spread_etf/).
Same method and columns as stock_spread_daily (see its docstring): NBBO-style best bid/ask updates, regular hours 09:30-16:00 ET, med and time-weighted half-spread bps; available_at = date+1 04:00 ET (INFERRED). Universe is the FIXED list (not top-1000), so no look-ahead selection but also no membership filter: a ticker simply has no rows before it traded.
Usage: stock_spread_etf.py UNIVERSE_FILE [START END] | merge. Resumable, one process, run at nice 19."""
import os,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';SH=R+'_shards_stock_spread_etf/';Q='/mnt/store/zpolygon/us_stocks_sip/quotes_v1/';CH=100
def days():
    return sorted(int(os.path.basename(p)[:10].replace('-','')) for m in glob.glob(Q+'*/*') for p in glob.glob(m+'/*.parquet'))
def one(day,da,uni):
    f=Q+f'{day:%Y}/{day:%m}/{day:%Y-%m-%d}.parquet'
    d0=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 09:30',tz='America/New_York').value);d1=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 16:00',tz='America/New_York').value)
    out=[]
    for i in range(0,len(uni),CH):
        T=uni[i:i+CH]
        t=pq.read_table(f,columns=['ticker','ask_price','bid_price','sip_timestamp'],filters=[('ticker','in',T)])
        if not t.num_rows:continue
        ts=t['sip_timestamp'].to_numpy();m=(ts>=d0)&(ts<d1)
        tk=t['ticker'].to_numpy(zero_copy_only=False)[m];a=t['ask_price'].to_numpy()[m];b=t['bid_price'].to_numpy()[m];ts=ts[m]
        df=pd.DataFrame({'ticker':tk,'a':a,'b':b,'ts':ts}).sort_values(['ticker','ts'],kind='stable')
        df['nx']=df.groupby('ticker').ts.shift(-1).fillna(d1).clip(upper=d1)
        df['w']=(df.nx-df.ts).clip(lower=0).astype(float)
        ok=(df.b>0)&(df.a>df.b);df['ok']=ok;df['h']=np.where(ok,(df.a-df.b)/(df.a+df.b)*1e4,np.nan)
        df['hw']=df.h*df.w;df['wv']=np.where(ok,df.w,0.0)
        g=df.groupby('ticker')
        r=pd.DataFrame({'n_quotes':g.size(),'n_valid':g.ok.sum(),'med_half_spread_bps':g.h.median(),'sw':g.hw.sum(),'wv':g.wv.sum()})
        r['tw_half_spread_bps']=r.sw/r.wv.replace(0,np.nan);out.append(r.drop(columns=['sw','wv']))
    if not out:return None
    r=pd.concat(out).reset_index();r['date']=pd.Timestamp(day.strftime('%Y-%m-%d'))
    return r
def main():
    os.makedirs(SH,exist_ok=True)
    if sys.argv[1:]==['merge']:
        d=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH+'*.parquet'))],ignore_index=True)
        d['available_at']=(d.date+pd.Timedelta(days=1,hours=4)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
        d.to_parquet(R+'stock_spread_etf_daily_v1.parquet.tmp',index=False);os.replace(R+'stock_spread_etf_daily_v1.parquet.tmp',R+'stock_spread_etf_daily_v1.parquet');print('merged',len(d),d.ticker.nunique(),d.date.min(),d.date.max());return
    uni=[l.strip() for l in open(sys.argv[1]) if l.strip()]
    da=pd.read_parquet(R+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v']);da=da[da.ticker.isin(uni)].copy()
    da['dv']=da.c*da.v;da['date']=pd.to_datetime(da.date)
    ds=[pd.Timestamp(str(x)) for x in days()]
    if len(sys.argv)>3:ds=[x for x in ds if pd.Timestamp(sys.argv[2])<=x<=pd.Timestamp(sys.argv[3])]
    for day in ds:
        p=SH+day.strftime('%Y-%m-%d')+'.parquet'
        if os.path.exists(p):continue
        try:r=one(day,da,uni)
        except OSError as e:
            print('SKIP_UNREADABLE',day.date(),str(e)[:80],flush=True);open('/tmp/spa/ss_etf_skipped.txt','a').write(str(day.date())+'\n');continue
        if r is None:continue
        dvd=da[da.date==day].set_index('ticker').dv;r['dollar_volume']=r.ticker.map(dvd)
        r.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);print(day.date(),len(r),flush=True)
main()
